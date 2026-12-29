"""Create (or replace) the Unity Catalog metric views from metric_views/*.yml.

    uv run python -m semantic.databricks.deploy      # or: make dbx-metric-views

For each file:
    CREATE OR REPLACE VIEW flywheel.semantic.<file> WITH METRICS LANGUAGE YAML AS $$...$$
then a smoke query  SELECT MEASURE(<first measure>) FROM <view>  to prove it answers.
"""

from __future__ import annotations

from dbx import client, config
from semantic.databricks.backend import load_views


def ddl(view) -> str:
    body = view.text.replace("${catalog}", config.CATALOG)
    return f"CREATE OR REPLACE VIEW {view.full_name}\nWITH METRICS\nLANGUAGE YAML\nAS $$\n{body}$$"


def main() -> None:
    views = load_views()
    print(f"Deploying {len(views)} metric views to {config.CATALOG}.semantic ...")
    for view in views.values():
        client.sql(ddl(view))
        probe = view.measures[0]
        value = client.sql(f"SELECT MEASURE({probe}) AS value FROM {view.full_name}").rows[0]
        print(
            f"  {view.full_name:<40} {len(view.measures)} measures  "
            f"(all-time {probe} = {value['value']})"
        )
    print("Done. Try: make dbx-metric M=roas START=2026-11-01 END=2026-11-30 DIM=platform")


if __name__ == "__main__":
    main()
