"""Small helpers shared by the generator modules.

Conventions used across the generator:
- Timestamps are int64 microseconds since the Unix epoch (UTC) while generating,
  and become `timestamp[us, tz=UTC]` columns only when building Arrow tables.
- Tables are built column by column from NumPy arrays (vectorized, no Python
  loops over rows), which keeps a 90-day run in seconds.
"""

from __future__ import annotations

import zlib
from datetime import UTC, date, datetime

import numpy as np
import pyarrow as pa

US_PER_SECOND = 1_000_000
US_PER_MINUTE = 60 * US_PER_SECOND
US_PER_HOUR = 60 * US_PER_MINUTE
US_PER_DAY = 24 * US_PER_HOUR

TIMESTAMP_TYPE = pa.timestamp("us", tz="UTC")


def rng_for(seed: int, stream: str) -> np.random.Generator:
    """Independent, named random stream.

    Each module draws from its own stream, so changing how (say) CRM emails are
    generated does not change the visitors or the experiment results.
    """
    return np.random.default_rng([seed, zlib.crc32(stream.encode())])


def day_to_us(day: date) -> int:
    """Midnight UTC of `day`, as microseconds since the epoch."""
    return int(datetime(day.year, day.month, day.day, tzinfo=UTC).timestamp()) * US_PER_SECOND


def us_to_day_index(ts_us: np.ndarray, start: date) -> np.ndarray:
    """Day offset (0 = start date) of each timestamp."""
    return (ts_us - day_to_us(start)) // US_PER_DAY


def weighted_choice(rng: np.random.Generator, weights: dict[str, float], size: int) -> np.ndarray:
    """Draw `size` keys from a {key: probability} mapping."""
    keys = np.array(list(weights.keys()), dtype=object)
    probs = np.array(list(weights.values()), dtype=float)
    return keys[rng.choice(len(keys), size=size, p=probs / probs.sum())]


def make_ids(prefix: str, n: int, width: int = 7) -> np.ndarray:
    """Readable string ids: make_ids('v_', 3) -> ['v_0000000', 'v_0000001', 'v_0000002']."""
    return np.array([f"{prefix}{i:0{width}d}" for i in range(n)], dtype=object)


def group_offsets(counts: np.ndarray) -> np.ndarray:
    """Start offset of each group in a flat array, given the size of each group."""
    return np.concatenate([[0], np.cumsum(counts)[:-1]]).astype(np.int64)


def ts_array(ts_us: np.ndarray, mask: np.ndarray | None = None) -> pa.Array:
    """Arrow UTC timestamp array; `mask` marks nulls (True = null)."""
    return pa.array(ts_us.astype(np.int64), type=pa.int64(), mask=mask).cast(TIMESTAMP_TYPE)


def list_array(matrix: np.ndarray, value_type: pa.DataType) -> pa.Array:
    """Arrow list<value_type> array from a 2-D NumPy matrix (one list per row)."""
    n_rows, width = matrix.shape
    offsets = pa.array(np.arange(0, (n_rows + 1) * width, width, dtype=np.int32))
    values = pa.array(matrix.reshape(-1), type=value_type)
    return pa.ListArray.from_arrays(offsets, values)
