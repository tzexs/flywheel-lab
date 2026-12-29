"""Search requests (with the rank_v2 experiment) and clicks.

How a request is generated:
1. Each visitor has 1+ search *intents* (destination + query) and a heavy-tailed
   number of requests. Each request repeats one of the visitor's intents.
2. Each intent has 10 candidate activities with hidden graded relevance (0..3).
3. A ranker orders the candidates by `relevance + noise`. Variant B of rank_v2
   uses a slightly less noisy ranker, so it has a small true NDCG lift.
4. Repeating an intent returns the same ranking. That is why requests from the
   same visitor are strongly correlated (P1): many requests, few independent units.
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pyarrow as pa

from generator.common import (
    US_PER_DAY,
    US_PER_MINUTE,
    US_PER_SECOND,
    day_to_us,
    group_offsets,
    list_array,
    make_ids,
    rng_for,
    ts_array,
    weighted_choice,
)
from generator.config import GeneratorConfig
from generator.visitors import VisitorState

RESULTS_PER_PAGE = 10
RELEVANCE_PROBS = [0.40, 0.30, 0.20, 0.10]  # P(label = 0, 1, 2, 3) for a candidate
QUERY_TEMPLATES = [
    "things to do in {d}",
    "{d} tours",
    "{d} skip the line tickets",
    "{d} food tour",
    "day trips from {d}",
    "{d} museums",
]


@dataclass
class ClickState:
    """What the bookings step needs about each click."""

    request_idx: np.ndarray  # index into the (time-sorted) requests
    visitor_idx: np.ndarray
    activity_idx: np.ndarray  # index into the activities table
    relevance: np.ndarray
    ts_us: np.ndarray


def _sample_candidates(
    rng: np.random.Generator, destination: np.ndarray, activities: pa.Table
) -> np.ndarray:
    """For each intent, 10 distinct activity indices from its destination."""
    act_dest = np.array(activities.column("destination").to_pylist(), dtype=object)
    out = np.empty((len(destination), RESULTS_PER_PAGE), dtype=np.int64)
    for dest in np.unique(destination):
        rows = np.flatnonzero(destination == dest)
        pool = np.flatnonzero(act_dest == dest)
        # Random permutation per row, keep the first 10: sampling without replacement.
        picks = np.argsort(rng.random((len(rows), len(pool))), axis=1)[:, :RESULTS_PER_PAGE]
        out[rows] = pool[picks]
    return out


def make_search_and_clicks(
    cfg: GeneratorConfig, visitors: VisitorState, activities: pa.Table
) -> tuple[pa.Table, pa.Table, ClickState]:
    rng = rng_for(cfg.seed, "search")
    n_visitors = len(visitors.visitor_ids)
    sc = cfg.search
    window_end = day_to_us(cfg.start_date) + cfg.days * US_PER_DAY

    # --- volumes: heavy-tailed requests per visitor, a few intents each ----------------
    n_requests = 1 + np.floor(
        rng.pareto(sc.requests_pareto_shape, n_visitors) * sc.requests_pareto_scale
    )
    n_requests = np.minimum(n_requests, sc.max_requests_per_visitor).astype(np.int64)
    n_intents = np.minimum(1 + rng.poisson(sc.intents_per_visitor_mean, n_visitors), n_requests)

    # --- intents ------------------------------------------------------------------------
    intent_visitor = np.repeat(np.arange(n_visitors), n_intents)
    intent_offset = group_offsets(n_intents)
    is_first_intent = np.arange(len(intent_visitor)) == intent_offset[intent_visitor]
    intent_dest = weighted_choice(rng, cfg.destinations, len(intent_visitor))
    intent_dest[is_first_intent] = visitors.preferred_destination[intent_visitor[is_first_intent]]
    template = rng.integers(0, len(QUERY_TEMPLATES), len(intent_visitor))
    intent_query = np.array(
        [QUERY_TEMPLATES[t].format(d=d) for t, d in zip(template, intent_dest, strict=True)],
        dtype=object,
    )

    candidates = _sample_candidates(rng, intent_dest, activities)
    relevance = rng.choice(4, size=candidates.shape, p=RELEVANCE_PROBS).astype(np.int8)
    # Same noise draw for both rankers: B is "the same ranker, with less noise".
    noise = rng.standard_normal(candidates.shape)
    exp = cfg.experiment
    order_control = np.argsort(-(relevance + exp.ranker_noise_control * noise), axis=1)
    order_treatment = np.argsort(-(relevance + exp.ranker_noise_treatment * noise), axis=1)

    # --- requests -----------------------------------------------------------------------
    req_visitor = np.repeat(np.arange(n_visitors), n_requests)
    req_intent = intent_offset[req_visitor] + np.floor(
        rng.random(len(req_visitor)) * n_intents[req_visitor]
    ).astype(np.int64)
    req_session = visitors.session_offset[req_visitor] + np.floor(
        rng.random(len(req_visitor)) * visitors.sessions_per_visitor[req_visitor]
    ).astype(np.int64)
    req_ts = visitors.session_start_us[req_session] + rng.integers(
        0, 30 * US_PER_MINUTE, len(req_visitor)
    )
    req_ts = np.minimum(req_ts, window_end - 1)

    # Sort by time so request ids follow time order.
    by_time = np.argsort(req_ts, kind="stable")
    req_visitor, req_intent, req_session, req_ts = (
        a[by_time] for a in (req_visitor, req_intent, req_session, req_ts)
    )
    n_req = len(req_ts)

    # --- experiment assignment (P1) -----------------------------------------------------
    is_variant_b = rng.random(n_visitors) < 0.5  # assignment is a property of the visitor
    exp_start = day_to_us(exp.start_date)
    exp_end = day_to_us(exp.end_date) + US_PER_DAY
    in_experiment = (req_ts >= exp_start) & (req_ts < exp_end)
    use_treatment = in_experiment & is_variant_b[req_visitor]
    variant = np.where(is_variant_b[req_visitor], "B", "A").astype(object)

    order = np.where(use_treatment[:, None], order_treatment[req_intent], order_control[req_intent])
    ranked_idx = np.take_along_axis(candidates[req_intent], order, axis=1)
    ranked_labels = np.take_along_axis(relevance[req_intent], order, axis=1)

    activity_ids = np.array(activities.column("activity_id").to_pylist(), dtype=object)
    request_ids = make_ids("r_", n_req, width=8)
    search_requests = pa.table(
        {
            "request_id": request_ids,
            "visitor_id": visitors.visitor_ids[req_visitor],
            "session_id": visitors.session_ids[req_session],
            "ts": ts_array(req_ts),
            "destination": intent_dest[req_intent],
            "query": intent_query[req_intent],
            "experiment_id": pa.array(
                np.where(in_experiment, exp.experiment_id, None), type=pa.string()
            ),
            "variant": pa.array(np.where(in_experiment, variant, None), type=pa.string()),
            "ranked_activity_ids": list_array(activity_ids[ranked_idx], pa.string()),
            # Hidden ground truth: real logs would not have this. It lets us compute NDCG.
            "relevance_labels": list_array(ranked_labels, pa.int8()),
        }
    )

    # --- clicks: position-biased examination x relevance-driven attractiveness ---------
    crng = rng_for(cfg.seed, "clicks")
    positions = np.arange(RESULTS_PER_PAGE)
    examined = crng.random((n_req, RESULTS_PER_PAGE)) < cfg.clicks.position_decay**positions
    click_prob = np.array(cfg.clicks.click_prob_by_relevance)[ranked_labels]
    clicked = examined & (crng.random((n_req, RESULTS_PER_PAGE)) < click_prob)
    click_req, click_pos = np.nonzero(clicked)  # row-major: grouped by request, by position
    click_ts = (
        req_ts[click_req]
        + (5 + 10 * click_pos) * US_PER_SECOND
        + crng.integers(0, 5 * US_PER_SECOND, len(click_req))
    )
    click_ts = np.minimum(click_ts, window_end - 1)
    clicks = pa.table(
        {
            "request_id": request_ids[click_req],
            "activity_id": activity_ids[ranked_idx[click_req, click_pos]],
            "position": (click_pos + 1).astype(np.int16),  # 1-based
            "ts": ts_array(click_ts),
        }
    )

    state = ClickState(
        request_idx=click_req,
        visitor_idx=req_visitor[click_req],
        activity_idx=ranked_idx[click_req, click_pos],
        relevance=ranked_labels[click_req, click_pos],
        ts_us=click_ts,
    )
    return search_requests, clicks, state
