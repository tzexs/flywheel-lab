"""Write the small dbt manifest Airflow reads: airflow/include/manifest/manifest_simplified.json.

    uv run python scripts/simplify_manifest.py   # after `make dbt` (reads dbt/target/manifest.json)

dbt's full manifest is ~1 MB and changes on every parse (timestamps, compiled
paths). Airflow only needs the shape of the graph, so this keeps, per model, seed,
test and source, the fields two readers use:

- Cosmos (LoadMode.DBT_MANIFEST) renders tasks from: resource_type, package_name,
  original_file_path, depends_on.nodes, tags, config, fqn.
- DbtDagExtended adds cross-DAG sensors from: name, source_name, tags, depends_on.

The output is sorted and has no timestamps, so it only changes when the graph
changes, and is checked in. CI fails if it is stale (see airflow/tests).
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
FULL_MANIFEST = REPO_ROOT / "dbt" / "target" / "manifest.json"
SIMPLIFIED = REPO_ROOT / "airflow" / "include" / "manifest" / "manifest_simplified.json"

KEPT_RESOURCE_TYPES = {"model", "seed", "test"}
KEPT_CONFIG_KEYS = ("materialized", "enabled", "tags", "severity")


def simplify_node(node: dict) -> dict:
    return {
        "name": node["name"],
        "resource_type": node["resource_type"],
        "package_name": node["package_name"],
        "original_file_path": node["original_file_path"],
        "fqn": node["fqn"],
        "tags": sorted(node.get("tags", [])),
        "config": {k: node["config"][k] for k in KEPT_CONFIG_KEYS if k in node["config"]},
        "depends_on": {"nodes": sorted(node.get("depends_on", {}).get("nodes", []))},
    }


def simplify_source(source: dict) -> dict:
    return {
        "name": source["name"],
        "source_name": source["source_name"],
        "resource_type": "source",
        "package_name": source["package_name"],
        "original_file_path": source["original_file_path"],
        "fqn": source["fqn"],
        "tags": sorted(source.get("tags", [])),
        "config": {},
    }


def simplify(manifest: dict) -> dict:
    nodes = {
        uid: simplify_node(node)
        for uid, node in manifest["nodes"].items()
        if node["resource_type"] in KEPT_RESOURCE_TYPES
    }
    sources = {uid: simplify_source(src) for uid, src in manifest["sources"].items()}
    return {
        "metadata": {"project_name": manifest["metadata"]["project_name"]},
        "nodes": dict(sorted(nodes.items())),
        "sources": dict(sorted(sources.items())),
    }


def render(manifest: dict) -> str:
    return json.dumps(simplify(manifest), indent=2, sort_keys=True) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--check", action="store_true", help="fail if the checked-in file is stale")
    args = parser.parse_args()
    if not FULL_MANIFEST.exists():
        raise SystemExit("dbt/target/manifest.json not found: run `make dbt` first.")
    text = render(json.loads(FULL_MANIFEST.read_text()))
    if args.check:
        if not SIMPLIFIED.exists() or SIMPLIFIED.read_text() != text:
            raise SystemExit(f"{SIMPLIFIED.relative_to(REPO_ROOT)} is stale: run `make manifest`.")
        print("Simplified manifest is up to date.")
        return
    SIMPLIFIED.parent.mkdir(parents=True, exist_ok=True)
    SIMPLIFIED.write_text(text)
    nodes = json.loads(text)["nodes"]
    counts = {t: sum(n["resource_type"] == t for n in nodes.values()) for t in KEPT_RESOURCE_TYPES}
    print(f"Wrote {SIMPLIFIED.relative_to(REPO_ROOT)} ({counts}, {len(text) // 1024} KB)")


if __name__ == "__main__":
    main()
