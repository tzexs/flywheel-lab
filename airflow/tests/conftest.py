"""Make the flywheel plugin importable on the host (Airflow adds airflow/plugins itself)."""

import sys
from pathlib import Path

PLUGINS = Path(__file__).resolve().parents[1] / "plugins"
if str(PLUGINS) not in sys.path:
    sys.path.insert(0, str(PLUGINS))
