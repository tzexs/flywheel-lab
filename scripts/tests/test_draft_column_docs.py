"""draft_column_docs: gap detection and the LLM call shape, without calling any API."""

from __future__ import annotations

from types import SimpleNamespace

import duckdb

from scripts.draft_column_docs import (
    ColumnDraft,
    ModelDrafts,
    draft_for_model,
    find_missing_columns,
)


def _node(name: str, documented: dict[str, str]) -> dict:
    return {
        "resource_type": "model",
        "name": name,
        "schema": "marts",
        "alias": name,
        "columns": {c: {"description": d} for c, d in documented.items()},
        "original_file_path": "models/marts/conversion/fct_bookings.sql",
        "patch_path": None,
    }


def test_finds_columns_missing_or_with_empty_description():
    con = duckdb.connect()
    con.execute("create schema marts")
    con.execute("create table marts.fct_x (a int, b int, c int)")
    manifest = {"nodes": {"model.fct_x": _node("fct_x", {"a": "Documented.", "b": "  "})}}
    gaps = find_missing_columns(manifest, con)
    assert gaps["fct_x"]["missing"] == ["b", "c"]


def test_fully_documented_models_are_skipped():
    con = duckdb.connect()
    con.execute("create schema marts")
    con.execute("create table marts.fct_y (a int)")
    manifest = {"nodes": {"model.fct_y": _node("fct_y", {"a": "Documented."})}}
    assert find_missing_columns(manifest, con) == {}


class FakeMessages:
    def __init__(self, stop_reason: str):
        self.stop_reason = stop_reason
        self.kwargs: dict = {}

    def parse(self, **kwargs):
        self.kwargs = kwargs
        drafts = ModelDrafts(
            columns=[ColumnDraft(column="c", description="A column.", confidence="high")]
        )
        return SimpleNamespace(
            stop_reason=self.stop_reason, parsed_output=drafts, model=kwargs["model"]
        )


def test_draft_sends_sql_and_column_list_and_parses_output():
    messages = FakeMessages("end_turn")
    client = SimpleNamespace(beta=SimpleNamespace(messages=messages))
    drafts, note = draft_for_model(client, "claude-opus-5-5", _node("fct_bookings", {}), ["c"])
    assert drafts.columns[0].column == "c"
    assert "fct_bookings" in note or "claude-opus-5-5" in note
    prompt = messages.kwargs["messages"][0]["content"]
    assert "<model_sql>" in prompt and "exactly these columns: c" in prompt
    assert messages.kwargs["output_format"] is ModelDrafts


def test_refusal_returns_no_drafts():
    client = SimpleNamespace(beta=SimpleNamespace(messages=FakeMessages("refusal")))
    drafts, note = draft_for_model(client, "claude-opus-5-5", _node("fct_bookings", {}), ["c"])
    assert drafts is None and "by hand" in note
