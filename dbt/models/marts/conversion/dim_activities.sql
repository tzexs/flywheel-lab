{{ config(materialized=spark_mart_materialization(), location=marts_location('dim_activities')) }}
-- Also written as Parquet for the Spark jobs (M4/M6).
select activity_id, destination, category, price_eur
from {{ ref('stg_product__activities') }}
