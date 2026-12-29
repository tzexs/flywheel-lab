"""Semantic layer on Databricks (phase 8): Unity Catalog metric views + the same query contract.

metric_views/*.yml   the metric views (one per conformed grain), deployed by deploy.py
backend.py           MetricQuery -> SELECT ... MEASURE(metric) FROM <view> -> QueryResult
parity.py            runs every benchmark query on DuckDB and on Databricks, compares numbers
"""
