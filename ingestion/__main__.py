"""Ingestion CLI.

    uv run python -m ingestion                         # all sources, resume from state
    uv run python -m ingestion --source ads
    uv run python -m ingestion --source product --start 2026-11-20 --end 2026-11-20
    python -m ingestion --source product_bookings --start 2026-11-20 --batch-id <airflow run_id>

Without --start, each connector resumes after its last loaded date (state in
data/state/<connector>.json) and loads up to --end (default: the generator's
last day). With --start, exactly [start, end] is (re)loaded, which is what
Airflow does for a data interval or a backfill.
"""

from __future__ import annotations

import argparse
import time
import uuid
from datetime import date

from generator.config import load_config
from ingestion.registry import select


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--source", default="all", help="all | ads | product | crm | <connector name>"
    )
    parser.add_argument("--start", type=date.fromisoformat)
    parser.add_argument("--end", type=date.fromisoformat)
    parser.add_argument(
        "--batch-id", help="lineage id written to _batch_id (Airflow passes its run_id)"
    )
    args = parser.parse_args()

    world = load_config()  # the generated date window
    start = args.start or world.start_date
    end = args.end or args.start or world.end_date  # --start alone loads that single day
    batch_id = args.batch_id or uuid.uuid4().hex

    started = time.perf_counter()
    print(f"Ingesting {args.source!r} into Delta bronze (batch {batch_id[:8]}) ...")
    for connector in select(args.source):
        result = connector.run(start, end, use_state=args.start is None, batch_id=batch_id)
        print(f"  {result}")
    print(f"Done in {time.perf_counter() - started:.1f}s")


if __name__ == "__main__":
    main()
