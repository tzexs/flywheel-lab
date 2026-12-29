-- Session setup for `make warehouse-ui` and `make sql`. Paths are relative to the repo root.
--
-- The session itself is in memory. It attaches:
--   warehouse : data/warehouse.duckdb (the dbt warehouse), READ_ONLY
--   bronze    : views over the bronze Delta tables. They are not part of the dbt
--               warehouse, and this way they show up next to it as bronze.<table>.
-- Nothing is ever written to warehouse.duckdb, so dbt's file is never locked for writing.

-- Same session setting as the dbt profile: show timestamps in UTC, not local time.
SET TimeZone = 'UTC';

ATTACH 'data/warehouse.duckdb' AS warehouse (READ_ONLY);
USE warehouse;  -- so `marts.fct_bookings` works without the `warehouse.` prefix

ATTACH ':memory:' AS bronze;
CREATE VIEW bronze.crm_emails AS SELECT * FROM delta_scan('data/lake/bronze/crm_emails');
CREATE VIEW bronze.google_ads_campaign_metrics AS SELECT * FROM delta_scan('data/lake/bronze/google_ads_campaign_metrics');
CREATE VIEW bronze.google_ads_campaigns AS SELECT * FROM delta_scan('data/lake/bronze/google_ads_campaigns');
CREATE VIEW bronze.meta_ads_campaigns AS SELECT * FROM delta_scan('data/lake/bronze/meta_ads_campaigns');
CREATE VIEW bronze.meta_ads_insights AS SELECT * FROM delta_scan('data/lake/bronze/meta_ads_insights');
CREATE VIEW bronze.product_activities AS SELECT * FROM delta_scan('data/lake/bronze/product_activities');
CREATE VIEW bronze.product_bookings AS SELECT * FROM delta_scan('data/lake/bronze/product_bookings');
CREATE VIEW bronze.product_clicks AS SELECT * FROM delta_scan('data/lake/bronze/product_clicks');
CREATE VIEW bronze.product_search_requests AS SELECT * FROM delta_scan('data/lake/bronze/product_search_requests');
CREATE VIEW bronze.product_sessions AS SELECT * FROM delta_scan('data/lake/bronze/product_sessions');
CREATE VIEW bronze.product_visitors AS SELECT * FROM delta_scan('data/lake/bronze/product_visitors');
