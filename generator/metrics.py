"""Ranking metrics computed on the generator's hidden ground truth.

The same definition is re-implemented in dbt (phase 2); keep them in sync.
"""

from __future__ import annotations

import numpy as np


def ndcg_at_k(relevance_labels: np.ndarray, k: int = 10) -> np.ndarray:
    """NDCG@k per row of a (n_requests, n_positions) matrix of graded labels.

    Uses exponential gain (2^rel - 1) and log2(position + 1) discount, with
    1-based positions. A request whose labels are all zero has no ideal ranking
    to compare against; we define its NDCG as 0.
    """
    labels = np.asarray(relevance_labels, dtype=float)[:, :k]
    discounts = 1.0 / np.log2(np.arange(2, labels.shape[1] + 2))
    dcg = ((2.0**labels - 1.0) * discounts).sum(axis=1)
    ideal = -np.sort(-labels, axis=1)
    idcg = ((2.0**ideal - 1.0) * discounts).sum(axis=1)
    return np.divide(dcg, idcg, out=np.zeros_like(dcg), where=idcg > 0)
