"""Visitors and their sessions."""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pyarrow as pa

from generator.common import (
    US_PER_DAY,
    day_to_us,
    group_offsets,
    make_ids,
    rng_for,
    ts_array,
    weighted_choice,
)
from generator.config import GeneratorConfig

PAID_CHANNELS = {"google_ads": "gads", "meta_ads": "meta"}
# Channel mix of *returning* sessions (the first session uses the acquisition channel).
RETURN_SESSION_CHANNELS = {
    "direct": 0.35,
    "organic": 0.30,
    "email": 0.15,
    "google_ads": 0.12,
    "meta_ads": 0.08,
}


@dataclass
class VisitorState:
    """Arrays the later steps need. Sessions are sorted by visitor, then time."""

    visitor_ids: np.ndarray
    first_seen_us: np.ndarray
    preferred_destination: np.ndarray  # hidden: drives which destination a visitor searches
    session_ids: np.ndarray
    session_visitor_idx: np.ndarray
    session_start_us: np.ndarray
    sessions_per_visitor: np.ndarray
    session_offset: np.ndarray  # index of each visitor's first session


def _campaign_for_channel(
    rng: np.random.Generator, channel: np.ndarray, campaign_ids: np.ndarray
) -> np.ndarray:
    """Random campaign of the matching platform for paid channels, None otherwise."""
    out = np.full(len(channel), None, dtype=object)
    for ch, prefix in PAID_CHANNELS.items():
        pool = np.array([c for c in campaign_ids if c.startswith(prefix)], dtype=object)
        mask = channel == ch
        out[mask] = pool[rng.integers(0, len(pool), mask.sum())]
    return out


def make_visitors_and_sessions(
    cfg: GeneratorConfig, campaigns: pa.Table
) -> tuple[pa.Table, pa.Table, VisitorState]:
    rng = rng_for(cfg.seed, "visitors")
    n = cfg.volumes.visitors
    campaign_ids = np.array(campaigns.column("campaign_id").to_pylist(), dtype=object)
    window_start = day_to_us(cfg.start_date)
    window_end = window_start + cfg.days * US_PER_DAY  # exclusive

    # --- visitors -------------------------------------------------------------------
    first_seen = window_start + rng.integers(0, cfg.days * US_PER_DAY, n)
    first_seen.sort()  # visitor ids follow arrival order, which reads naturally
    acquisition_channel = weighted_choice(rng, cfg.acquisition_channels, n)
    visitor_campaign = _campaign_for_channel(rng, acquisition_channel, campaign_ids)
    visitor_ids = make_ids("v_", n)

    visitors = pa.table(
        {
            "visitor_id": visitor_ids,
            "first_seen_at": ts_array(first_seen),
            "country": weighted_choice(rng, cfg.countries, n),
            "device": weighted_choice(rng, cfg.devices, n),
            "acquisition_channel": acquisition_channel,
            "campaign_id": pa.array(visitor_campaign, type=pa.string()),
        }
    )

    # --- sessions -------------------------------------------------------------------
    # Extra sessions per visitor ~ geometric with the configured mean.
    p = 1.0 / (1.0 + cfg.sessions.mean_return_sessions)
    n_sessions = rng.geometric(p, n)  # >= 1, mean 1 + mean_return_sessions
    visitor_idx = np.repeat(np.arange(n), n_sessions)
    offsets = group_offsets(n_sessions)
    position = np.arange(len(visitor_idx)) - offsets[visitor_idx]  # 0 = first session

    # Gap before each session: 0 for the first one, exponential days otherwise.
    gaps = rng.exponential(cfg.sessions.mean_days_between * US_PER_DAY, len(visitor_idx))
    gaps[position == 0] = 0
    cum = np.cumsum(gaps)
    since_first = cum - cum[offsets[visitor_idx]]  # cumulative gap within the visitor
    start = first_seen[visitor_idx] + since_first.astype(np.int64)

    # Drop sessions after the window. Every visitor keeps their first session.
    keep = start < window_end
    visitor_idx, start, position = visitor_idx[keep], start[keep], position[keep]
    sessions_per_visitor = np.bincount(visitor_idx, minlength=n)

    channel = acquisition_channel[visitor_idx].copy()
    returning = position > 0
    channel[returning] = weighted_choice(rng, RETURN_SESSION_CHANNELS, int(returning.sum()))
    session_campaign = visitor_campaign[visitor_idx].copy()
    session_campaign[returning] = _campaign_for_channel(rng, channel[returning], campaign_ids)

    session_ids = make_ids("s_", len(visitor_idx))
    sessions = pa.table(
        {
            "session_id": session_ids,
            "visitor_id": visitor_ids[visitor_idx],
            "started_at": ts_array(start),
            "channel": channel,
            "campaign_id": pa.array(session_campaign, type=pa.string()),
        }
    )

    state = VisitorState(
        visitor_ids=visitor_ids,
        first_seen_us=first_seen,
        preferred_destination=weighted_choice(rng, cfg.destinations, n),
        session_ids=session_ids,
        session_visitor_idx=visitor_idx,
        session_start_us=start,
        sessions_per_visitor=sessions_per_visitor,
        session_offset=group_offsets(sessions_per_visitor),
    )
    return visitors, sessions, state
