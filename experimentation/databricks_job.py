"""Entry point of the Databricks job task `analyse_rank_v2` (databricks.yml).

The bundle syncs this repo to the workspace; this file puts the synced root on sys.path
and runs the same analysis as `make experiment`, reading flywheel.marts.* and writing
flywheel.experiments.fct_experiment_results (experimentation/run.py, ON_DATABRICKS).
"""

import sys
from pathlib import Path

root = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root))

from experimentation.run import main  # noqa: E402

sys.argv = [sys.argv[0], "--no-report"]
main()
