# 0003 — Landing zone layout and how late data (P4) is represented

**Status:** accepted (phase 1; sensors and the demo are phase 3)

## Context
Ingestion (phase 2) and Airflow sensors (phase 3) need a predictable landing
zone. P4 needs product events for one date to land *after* the scheduled run,
but a normal `make ingest` should still load a complete dataset.

## Decision
- Daily sources are written to `data/landing/<source>/date=YYYY-MM-DD/part-0.parquet`
  (Hive-style partition folder, one file per day). The partition date is the UTC
  date of the source's event timestamp.
- **Every day gets a file, even an empty one**, so "the file for day D exists"
  is a reliable signal.
- Snapshots (`activities`) go to `data/landing/activities/snapshot.parquet`.
  Campaigns and ad spend go to `data/mock_ads_api/` because they are served by
  the mock Ads API, not dropped as files.
- **Lateness is metadata, not a missing file.** The generator writes every file
  and also `data/landing/_arrivals.json`: for each source and date, the
  timestamp when the file "lands" upstream. Normal files land at 01:00 UTC on
  D+1, the daily run starts at 03:00, and product events for 2026-11-20 land at
  11:00. Phase 3's `make demo-late-data` will use this to hide the file until
  its arrival time.

## Alternatives considered
- *Not writing the late file at all*: then a normal full run has a hole, and
  every consumer must special-case it.
- *Writing to a separate "late" folder*: works, but bakes one demo scenario into
  the folder layout. The manifest keeps the data complete and the scenario explicit.

## Consequences
- The arrival manifest is a simulation device; in production, arrival is simply
  the file's creation time in object storage.
