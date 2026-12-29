select
    activity_id,
    destination,
    category,
    price_eur
from {{ source('product', 'activities') }}
