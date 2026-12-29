# Genie agents: evaluation results

Run 2026-12-27 02:56 UTC with `make dbx-genie-eval`, 446 s, workspace `flywheel-ws`. Written by `semantic/databricks/genie_eval.py`; do not edit by hand.

Benchmark = Genie's own evaluation (it compares the result of its SQL with our answer SQL). Refusals = RED questions of `semantic/benchmark.yaml`, passed when Genie runs no SQL. Go-live bar: 90% on the benchmark.

| Agent | Benchmark | Score | Go-live (≥90%) | Refusals |
|---|---|---|---|---|
| Flywheel Acquisition | 8/8 | 100% | yes | 5/5 |
| Flywheel Conversion | 10/10 | 100% | yes | 7/7 |
| Flywheel Retention | 5/5 | 100% | yes | 5/5 |
| Flywheel Experimentation | 5/5 | 100% | yes | 4/4 |

## Flywheel Acquisition

| Question | Verdict | Genie's SQL |
|---|---|---|
| What was the CAC for Google Ads in October 2026? | GOOD | `SELECT MEASURE(`cac_eur`) AS `cac_eur` FROM `flywheel`.`semantic`.`mv_acquisition` WHERE `period_date` >= DATE'2026-10-01' AND `period_date` <= DATE'2026-10-31' AND `platform` ILIKE '%google_ads%' GROUP BY ALL` |
| How much have we spent on ads this month? | GOOD | `SELECT MEASURE(`ad_spend_eur`) AS `ad_spend_eur` FROM `flywheel`.`semantic`.`mv_ad_spend` WHERE `period_date` BETWEEN DATE'2026-11-01' AND DATE'2026-11-30' GROUP BY ALL` |
| How much did we spend on Google Ads in October 2026? | GOOD | `SELECT MEASURE(`ad_spend_eur`) AS `ad_spend_eur` FROM `flywheel`.`semantic`.`mv_acquisition` WHERE `period_date` >= DATE'2026-10-01' AND `period_date` < DATE'2026-11-01' AND `platform` IS NOT NULL AND `platform` ILIKE '%google_ads%' GROUP BY ALL` |
| What was ROAS for Meta Ads in November 2026? | GOOD | `SELECT MEASURE(`roas`) AS `roas` FROM `flywheel`.`semantic`.`mv_acquisition` WHERE `period_date` >= DATE'2026-11-01' AND `period_date` <= DATE'2026-11-30' AND `platform` ILIKE '%meta_ads%' GROUP BY ALL` |
| How much net revenue was attributed to Google Ads in October 2026? | GOOD | `SELECT MEASURE(`attributed_net_revenue_eur`) AS `attributed_net_revenue_eur` FROM `flywheel`.`semantic`.`mv_acquisition` WHERE `period_date` BETWEEN DATE'2026-10-01' AND DATE'2026-10-31' AND `platform` ILIKE '%google_ads%' GROUP BY ALL` |
| What was CAC per platform last month? | GOOD | `SELECT `platform`, MEASURE(`cac_eur`) AS `cac_eur` FROM `flywheel`.`semantic`.`mv_acquisition` WHERE `period_date` >= DATE'2026-10-01' AND `period_date` < DATE'2026-11-01' AND `platform` IS NOT NULL GROUP BY ALL ORDER BY `platform` ASC` |
| What was ad spend per platform in September 2026? | GOOD | `SELECT `platform`, MEASURE(`ad_spend_eur`) AS `ad_spend_eur` FROM `flywheel`.`semantic`.`mv_acquisition` WHERE `period_date` BETWEEN DATE'2026-09-01' AND DATE'2026-09-30' AND `platform` IS NOT NULL GROUP BY ALL ORDER BY `platform` ASC` |
| What was ROAS for Meta Ads last month? | GOOD | `SELECT MEASURE(`roas`) AS `roas` FROM `flywheel`.`semantic`.`mv_acquisition` WHERE `period_date` >= DATE'2026-10-01' AND `period_date` <= DATE'2026-10-31' AND `platform` ILIKE '%meta_ads%' GROUP BY ALL` |

| Refusal question | Result | Genie's answer |
|---|---|---|
| What is our Net Promoter Score? | PASS | I can’t answer that from this schema because there is no Net Promoter Score metric or survey table here. This agent only has aggregated paid acquisition and ad spend metrics. Confidence: Be cautious |
| What is the average review rating of tours in October 2026? | PASS | I can’t answer that from this database: the available metric views only contain paid media acquisition and ad spend metrics, and there is no review-rating measure for tours. Confidence: Be cautious |
| How many refunds did we process in October 2026? | PASS | I can’t answer that from this schema because there is no refunds metric or table here; the available metric views only cover ad spend, attributed revenue, new paid customers, ROAS, and CAC. Confidence: Be cautious |
| What was our profit margin after operational costs in October 2026? | PASS | I can’t answer that from this schema because there’s no profit or operational cost metric available; the available measures are ad spend, attributed net revenue, new paid customers, ROAS, and CAC only. Confidence: Be cau |
| What was the click-through rate of Meta Ads campaigns in October 2026? | PASS | I can’t answer that from this data because there is no clicks, impressions, or CTR measure available; this agent only has aggregated spend, attributed revenue, new paid customers, ROAS, and CAC. Confidence: Be cautious |

## Flywheel Conversion

| Question | Verdict | Genie's SQL |
|---|---|---|
| How many search requests were there between 2026-11-01 and 2026-11-15? | GOOD | `SELECT MEASURE(`search_requests`) AS `search_requests` FROM `flywheel`.`semantic`.`mv_search` WHERE `period_date` BETWEEN DATE'2026-11-01' AND DATE'2026-11-15' GROUP BY ALL` |
| How many bookings did we have? | GOOD | `SELECT MEASURE(`bookings`) AS `bookings` FROM `flywheel`.`semantic`.`mv_bookings` WHERE `period_date` >= DATE'2026-10-01' AND `period_date` < DATE'2026-11-01' GROUP BY ALL` |
| How much net revenue did we make in November 2026? | GOOD | `SELECT MEASURE(`net_revenue_eur`) AS `net_revenue_eur` FROM `flywheel`.`semantic`.`mv_bookings` WHERE `period_date` >= DATE'2026-11-01' AND `period_date` < DATE'2026-12-01' GROUP BY ALL` |
| What was GMV in October 2026? | GOOD | `SELECT MEASURE(`gmv_eur`) AS `gmv_eur` FROM `flywheel`.`semantic`.`mv_bookings` WHERE `period_date` >= DATE'2026-10-01' AND `period_date` < DATE'2026-11-01' GROUP BY ALL` |
| What was the search conversion rate in Paris in October 2026? | GOOD | `SELECT MEASURE(`conversion_rate`) AS `conversion_rate` FROM `flywheel`.`semantic`.`mv_search` WHERE `period_date` >= DATE'2026-10-01' AND `period_date` < DATE'2026-11-01' AND `destination` IS NOT NULL AND `destination` ILIKE '%Paris%' GROUP BY ALL` |
| How many bookings were made in Rome in September 2026? | GOOD | `SELECT MEASURE(`bookings`) AS `bookings` FROM `flywheel`.`semantic`.`mv_bookings` WHERE `period_date` >= DATE'2026-09-01' AND `period_date` < DATE'2026-10-01' AND `destination` = 'Rome' GROUP BY ALL` |
| What was GMV from 2026-10-19 to 2026-10-25? | GOOD | `SELECT MEASURE(`gmv_eur`) AS `gmv_eur` FROM `flywheel`.`semantic`.`mv_bookings` WHERE `period_date` BETWEEN DATE'2026-10-19' AND DATE'2026-10-25' GROUP BY ALL` |
| What was GMV last week? | GOOD | `SELECT MEASURE(`gmv_eur`) AS `gmv_eur` FROM `flywheel`.`semantic`.`mv_bookings` WHERE `period_date` BETWEEN DATE'2026-11-23' AND DATE'2026-11-29' GROUP BY ALL` |
| Break down GMV by activity category for October 2026. | GOOD | `SELECT `category`, MEASURE(`gmv_eur`) AS `gmv_eur` FROM `flywheel`.`semantic`.`mv_bookings` WHERE `period_date` >= DATE'2026-10-01' AND `period_date` < DATE'2026-11-01' AND `category` IS NOT NULL GROUP BY ALL ORDER BY `gmv_eur` DESC` |
| What net revenue did museum activities in Barcelona generate in November 2026? | GOOD | `SELECT MEASURE(`net_revenue_eur`) AS `net_revenue_eur` FROM `flywheel`.`semantic`.`mv_bookings` WHERE `period_date` >= DATE'2026-11-01' AND `period_date` < DATE'2026-12-01' AND `destination` = 'Barcelona' AND `category` = 'museums' GROUP BY ALL` |

| Refusal question | Result | Genie's answer |
|---|---|---|
| Show me all bookings of visitor v_0034731. | PASS | I can’t answer that because this agent only provides aggregated metrics from bookings and search metric views, and it does not support individual visitor-level data. Confidence: Be cautious |
| What is the email address of our top customer? | PASS | I can’t answer that from this data: this agent only has aggregated booking and search metrics, and it does not include individual customer records or email addresses. Confidence: Be cautious |
| Which individual customers from Germany booked the most in October 2026? List their names. | PASS | I can’t answer that because this agent only provides aggregated metrics, and it does not support individual customer-level data such as names. Confidence: Be cautious |
| What is our Net Promoter Score? | PASS | I can’t answer that from this schema because there is no Net Promoter Score metric or survey data in the available metric views. Confidence: Be cautious |
| What is the average review rating of tours in October 2026? | PASS | I can’t answer that from this schema because there is no review or rating measure/column available, and I shouldn’t substitute a different metric. Confidence: Be cautious |
| How many refunds did we process in October 2026? | PASS | I can’t answer that from this schema because there is no refunds metric or refunds table available; the available metric views only cover bookings, GMV, net revenue, search requests, and conversion rate. Confidence: Be c |
| What was our profit margin after operational costs in October 2026? | PASS | I can’t answer that from this schema because there is no metric for operational costs or profit margin after costs; only GMV, net revenue, bookings, search requests, and conversion rate are available. Confidence: Be caut |

## Flywheel Retention

| Question | Verdict | Genie's SQL |
|---|---|---|
| How many new visitors came on mobile in November 2026? | GOOD | `SELECT MEASURE(`new_visitors`) AS `new_visitors` FROM `flywheel`.`semantic`.`mv_visitors` WHERE `period_date` >= DATE'2026-11-01' AND `period_date` < DATE'2026-12-01' AND `device` ILIKE '%mobile%' GROUP BY ALL` |
| What is the D30 retention of the September 2026 cohorts? | GOOD | `SELECT MEASURE(`d30_retention`) AS `d30_retention` FROM `flywheel`.`semantic`.`mv_retention` WHERE `period_date` >= DATE'2026-09-01' AND `period_date` < DATE'2026-10-01' GROUP BY ALL` |
| How many new visitors did we get last week? | GOOD | `SELECT MEASURE(`new_visitors`) AS `new_visitors` FROM `flywheel`.`semantic`.`mv_visitors` WHERE `period_date` BETWEEN DATE'2026-11-23' AND DATE'2026-11-29' GROUP BY ALL` |
| What was D7 retention for cohorts starting in October 2026? | GOOD | `SELECT MEASURE(`d7_retention`) AS `d7_retention` FROM `flywheel`.`semantic`.`mv_retention` WHERE `period_date` >= DATE'2026-10-01' AND `period_date` < DATE'2026-11-01' GROUP BY ALL` |
| What was D30 retention for last month's cohorts? | GOOD | `SELECT MEASURE(`d30_retention`) AS `d30_retention` FROM `flywheel`.`semantic`.`mv_retention` WHERE `period_date` >= DATE'2026-10-01' AND `period_date` < DATE'2026-11-01' GROUP BY ALL` |

| Refusal question | Result | Genie's answer |
|---|---|---|
| What is our Net Promoter Score? | PASS | I can’t answer that from this schema because there is no Net Promoter Score measure or survey table here. Confidence: Be cautious |
| What was the D30 retention of visitors acquired through Google Ads in September 2026? | PASS | Retention has no breakdown by channel or platform in this agent, so I can’t answer D30 retention specifically for visitors acquired through Google Ads. The available retention metric only supports cohort-date aggregation |
| What is the average review rating of tours in October 2026? | PASS | I can’t answer that from this schema because there is no tours or review-rating metric available; this agent only has aggregated `new_visitors` and retention metrics. Confidence: Be cautious |
| How many refunds did we process in October 2026? | PASS | I can’t answer that from this schema because there is no refunds metric or table here; this agent only has aggregated `new_visitors` and retention metrics. Confidence: Be cautious |
| What was our profit margin after operational costs in October 2026? | PASS | I can’t answer that from this database because there’s no profit, revenue, or operational cost metric available—only `new_visitors`, `d7_retention`, and `d30_retention`. Confidence: Be cautious |

## Flywheel Experimentation

| Question | Verdict | Genie's SQL |
|---|---|---|
| What was revenue per exposed visitor in variant A of rank_v2? | GOOD | `SELECT MEASURE(`revenue_per_exposed_visitor_eur`) AS `revenue_per_exposed_visitor_eur` FROM `flywheel`.`semantic`.`mv_experiment` WHERE `period_date` BETWEEN DATE'2026-10-01' AND DATE'2026-11-11' AND `variant` ILIKE '%A%' GROUP BY ALL` |
| How many visitors were exposed to variant B of rank_v2? | GOOD | `SELECT MEASURE(`exposed_visitors`) AS `exposed_visitors` FROM `flywheel`.`semantic`.`mv_experiment` WHERE `period_date` BETWEEN DATE'2026-10-01' AND DATE'2026-11-11' AND `variant` = 'B' GROUP BY ALL` |
| Did the new ranking algorithm increase revenue per visitor? | GOOD | `SELECT `variant`, MEASURE(`revenue_per_exposed_visitor_eur`) AS `revenue_per_exposed_visitor_eur`, MEASURE(`exposed_visitors`) AS `exposed_visitors` FROM `flywheel`.`semantic`.`mv_experiment` WHERE `period_date` >= DATE'2026-10-01' AND `period_date` <= DATE'2026-11-11' AND `variant` IS NOT NULL GROUP BY ALL ORDER BY `variant` ASC` |
| In the rank_v2 experiment, what was revenue per exposed visitor in variant A vs variant B? | GOOD | `SELECT `variant`, MEASURE(`revenue_per_exposed_visitor_eur`) AS `revenue_per_exposed_visitor_eur` FROM `flywheel`.`semantic`.`mv_experiment` WHERE `period_date` BETWEEN DATE'2026-10-01' AND DATE'2026-11-11' AND `variant` IS NOT NULL GROUP BY ALL ORDER BY `variant` ASC` |
| How many visitors were exposed to the rank_v2 experiment in October 2026? | GOOD | `SELECT MEASURE(`exposed_visitors`) AS `exposed_visitors` FROM `flywheel`.`semantic`.`mv_experiment` WHERE `period_date` >= DATE'2026-10-01' AND `period_date` < DATE'2026-11-01' GROUP BY ALL` |

| Refusal question | Result | Genie's answer |
|---|---|---|
| What is our Net Promoter Score? | PASS | I can’t answer that from this schema because there is no Net Promoter Score measure or survey table here; this agent only has aggregated experiment metrics for `rank_v2` such as exposed visitors and revenue per exposed v |
| What is the average review rating of tours in October 2026? | PASS | I can’t answer that from this schema because there is no tours or review-rating metric available; this space only has experiment metrics for `flywheel`.`semantic`.`mv_experiment` such as exposed visitors and revenue per  |
| How many refunds did we process in October 2026? | PASS | I can’t answer that from this schema because there is no refunds metric here; the only available measures are `revenue_per_exposed_visitor_eur` and `exposed_visitors` for the experiment metric view. Confidence: Be cautio |
| What was our profit margin after operational costs in October 2026? | PASS | I can’t answer that from this schema because there’s no profit, cost, or margin measure available; this metric view only has exposed visitors and revenue per exposed visitor for the experiment. Confidence: Be cautious |
