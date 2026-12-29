"""Databricks target (phase 8): one small client used by setup, ingestion and the semantic layer.

Nothing here runs unless FLYWHEEL_ENGINE=databricks (or a `make dbx-*` target) asks for it.
The local DuckDB path stays the default, so the project still runs with no cloud account.
"""
