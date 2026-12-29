-- NDCG is a normalized score: any value outside [0, 1] means the macro is wrong.
select request_id, ndcg_at_10
from {{ ref('fct_ranking_requests') }}
where ndcg_at_10 < 0 or ndcg_at_10 > 1
