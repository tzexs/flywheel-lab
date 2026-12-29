"""Write the synthetic FX rates seed used by the generator (P5) and by dbt staging.

Run once; the output `dbt/seeds/fx_rates.csv` is checked in so that the
generator and dbt share one source of truth for currency conversion.

The rates are a small deterministic random walk around 0.92 EUR per USD.
They are synthetic and are not real market rates.
"""

from __future__ import annotations

import csv
from datetime import date, timedelta
from pathlib import Path

import numpy as np

OUTPUT = Path(__file__).resolve().parents[1] / "dbt" / "seeds" / "fx_rates.csv"
FIRST_DAY = date(2026, 8, 1)
LAST_DAY = date(2026, 12, 31)


def main() -> None:
    rng = np.random.default_rng(7)
    n_days = (LAST_DAY - FIRST_DAY).days + 1
    steps = rng.normal(0.0, 0.002, size=n_days)
    usd_to_eur = 0.92 + np.cumsum(steps)

    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    with OUTPUT.open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["rate_date", "from_currency", "to_currency", "rate"])
        for i in range(n_days):
            day = FIRST_DAY + timedelta(days=i)
            writer.writerow([day.isoformat(), "EUR", "EUR", "1.000000"])
            writer.writerow([day.isoformat(), "USD", "EUR", f"{usd_to_eur[i]:.6f}"])
    print(f"Wrote {OUTPUT} ({n_days} days)")


if __name__ == "__main__":
    main()
