"""Draft missing dbt column descriptions with an LLM, into a file humans review.

    uv run python scripts/draft_column_docs.py             # draft with the LLM
    uv run python scripts/draft_column_docs.py --dry-run   # only list what is missing

How it works:
1. Find undocumented columns: columns a model really produces (from the DuckDB
   warehouse) that are missing from its YAML or have an empty description.
   Needs `make dbt` first (for dbt/target/manifest.json and the warehouse).
2. For each model with gaps, send its SQL, its YAML entry and the column list to
   the model named in FLYWHEEL_LLM_MODEL, asking for structured JSON.
3. Write the drafts to dbt/column_docs_review.yml with status "needs_review".

It never edits model YAML. A person reads the drafts, fixes them, and copies
them over (see docs/adr/0009). Descriptions are documentation people trust;
an LLM is a fast first draft, not the author.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

import duckdb
import yaml
from pydantic import BaseModel, Field

REPO_ROOT = Path(__file__).resolve().parents[1]
DBT_DIR = REPO_ROOT / "dbt"
MANIFEST = DBT_DIR / "target" / "manifest.json"
REVIEW_FILE = DBT_DIR / "column_docs_review.yml"
DEFAULT_MODEL = "claude-opus-5-5"

SYSTEM_PROMPT = """\
You write column descriptions for a dbt project's YAML docs, for analysts who
query these tables. Base every description only on the SQL and YAML you are
given: say what the column contains, its unit or currency, and how it is
derived when that is not obvious from the name. One or two plain sentences per
column. If the SQL does not make the meaning clear, say what is unclear
instead of guessing; a reviewer will resolve it. All data in this project is
synthetic."""


class ColumnDraft(BaseModel):
    column: str
    description: str = Field(description="One or two sentences, plain English.")
    confidence: str = Field(description="high, medium or low: how clearly the SQL defines it.")


class ModelDrafts(BaseModel):
    columns: list[ColumnDraft]


def warehouse_path() -> Path:
    data_dir = Path(os.environ.get("FLYWHEEL_DATA_DIR", REPO_ROOT / "data"))
    return data_dir / "warehouse.duckdb"


def actual_columns(con: duckdb.DuckDBPyConnection, schema: str, table: str) -> list[str]:
    rows = con.execute(
        "select column_name from information_schema.columns "
        "where table_schema = ? and table_name = ? order by ordinal_position",
        [schema, table],
    ).fetchall()
    return [r[0] for r in rows]


def find_missing_columns(manifest: dict, con: duckdb.DuckDBPyConnection) -> dict[str, dict]:
    """{model_name: {"node": manifest node, "missing": [column, ...]}} for models with gaps."""
    gaps: dict[str, dict] = {}
    for node in manifest["nodes"].values():
        if node["resource_type"] != "model":
            continue
        documented = {
            name for name, col in node["columns"].items() if (col.get("description") or "").strip()
        }
        produced = actual_columns(con, node["schema"], node["alias"])
        missing = [c for c in produced if c not in documented]
        if missing:
            gaps[node["name"]] = {"node": node, "missing": missing}
    return gaps


def model_yaml_entry(node: dict) -> str:
    """The model's own block from its properties YAML (or a note that it has none)."""
    patch_path = node.get("patch_path")
    if not patch_path:
        return "(no YAML entry yet)"
    path = DBT_DIR / patch_path.split("://", 1)[-1]
    for model in yaml.safe_load(path.read_text()).get("models", []):
        if model["name"] == node["name"]:
            return yaml.safe_dump(model, sort_keys=False)
    return "(no YAML entry yet)"


def draft_for_model(
    client, model_id: str, node: dict, missing: list[str]
) -> tuple[ModelDrafts | None, str]:
    """Ask the LLM for drafts. Returns (drafts, note); drafts is None if the model declined."""
    sql = (DBT_DIR / node["original_file_path"]).read_text()
    prompt = (
        f"dbt model: {node['name']}\n\n"
        f"<model_sql>\n{sql}\n</model_sql>\n\n"
        f"<model_yaml>\n{model_yaml_entry(node)}\n</model_yaml>\n\n"
        f"Write descriptions for exactly these columns: {', '.join(missing)}"
    )
    response = client.beta.messages.parse(
        model=model_id,
        max_tokens=16000,
        system=SYSTEM_PROMPT,
        messages=[{"role": "user", "content": prompt}],
        output_format=ModelDrafts,
        # If the model declines a request, the API retries on a fallback model.
        betas=["server-side-fallback-2026-07-01"],
        fallbacks="default",
    )
    if response.stop_reason == "refusal":
        return None, "declined by the model; write these by hand"
    return response.parsed_output, f"drafted by {response.model}"


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--dry-run", action="store_true", help="only list undocumented columns")
    args = parser.parse_args()

    if not MANIFEST.exists() or not warehouse_path().exists():
        raise SystemExit("Run `make dbt` first (needs dbt/target/manifest.json and the warehouse).")
    manifest = json.loads(MANIFEST.read_text())
    with duckdb.connect(str(warehouse_path()), read_only=True) as con:
        gaps = find_missing_columns(manifest, con)

    if not gaps:
        print("Every model column has a description. Nothing to draft.")
        return
    total = sum(len(g["missing"]) for g in gaps.values())
    print(f"{total} undocumented columns in {len(gaps)} models:")
    for name, gap in sorted(gaps.items()):
        print(f"  {name}: {', '.join(gap['missing'])}")
    if args.dry_run:
        return

    import anthropic

    client = anthropic.Anthropic()  # API key, auth token or `ant auth login` profile
    model_id = os.environ.get("FLYWHEEL_LLM_MODEL", DEFAULT_MODEL)
    review: dict = {"status": "needs_review", "llm_model": model_id, "models": []}
    for name, gap in sorted(gaps.items()):
        print(f"Drafting {name} ...")
        try:
            drafts, note = draft_for_model(client, model_id, gap["node"], gap["missing"])
        except anthropic.AuthenticationError:
            raise SystemExit(
                "No valid Anthropic credentials. Set ANTHROPIC_API_KEY or use --dry-run."
            ) from None
        except anthropic.APIStatusError as exc:
            note, drafts = f"API error {exc.status_code}; write these by hand", None
        except anthropic.APIConnectionError:
            note, drafts = "network error; write these by hand", None
        columns = (
            [d.model_dump() for d in drafts.columns]
            if drafts
            else [{"column": c} for c in gap["missing"]]
        )
        review["models"].append({"name": name, "note": note, "columns": columns})

    REVIEW_FILE.write_text(
        "# LLM drafts of missing column descriptions. NOT applied to any model.\n"
        "# Review each one, fix it, copy it into the model's YAML, then delete this file.\n"
        + yaml.safe_dump(review, sort_keys=False, width=100)
    )
    print(f"Wrote {REVIEW_FILE.relative_to(REPO_ROOT)}; review it before copying anything.")


if __name__ == "__main__":
    main()
