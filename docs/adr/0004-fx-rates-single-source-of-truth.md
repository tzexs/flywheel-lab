# 0004 — FX rates as one checked-in seed (P5)

**Status:** accepted (phase 1)

## Context
P5 plants a week where ~40% of bookings are recorded in USD while the columns
are still named `gmv_eur` / `net_revenue_eur` (a realistic upstream bug). dbt
staging must convert them back to EUR. If the generator and dbt used different
rates, the "fixed" numbers would not match the truth and tests would be flaky.

## Decision
- `dbt/seeds/fx_rates.csv` (columns `rate_date, from_currency, to_currency, rate`)
  is the single source of truth. The generator reads it to write USD amounts;
  dbt will load it as a seed to convert them.
- The file is produced once by `scripts/generate_fx_seed.py` (a deterministic
  random walk around 0.92 EUR per USD, 2026-08-01..2026-12-31) and checked in.
  The rates are synthetic, not market data.
- A test checks that every USD booking, converted with the seed, equals the
  activity's EUR price times an integer number of participants.

## Alternatives considered
- *Hardcoded constant rate*: simpler, but daily rates make the staging join
  (by booking date) a real piece of logic worth unit-testing in dbt.
- *Fetching real rates (ECB)*: needs network access and breaks reproducibility.

## Consequences
- Extending the generated window beyond 2026-12-31 requires regenerating the seed.
