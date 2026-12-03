-- Reviews from the latest batch, linked to the product version that was valid when the review was written
-- (falls back to the current version if the review is older than our history).
with reviews as (
    select r.*
    from {{ ref('stg_products__reviews') }} r
    where {{ latest_batch_filter(ref('stg_products__products')) }}
),
dim as (
    select * from {{ ref('dim_product') }}
)

select
    r.product_id,
    r.review_seq,
    coalesce(v.product_sk, cur.product_sk)                as product_sk,
    r.rating,
    r.review_date,
    r.comment,
    r.reviewer_name_masked,
    r.reviewer_email_hash,
    r._batch_id                                           as source_batch_id
from reviews r
left join dim v
       on v.product_id = r.product_id
      and r.review_date >= v.valid_from
      and (v.valid_to is null or r.review_date < v.valid_to)
left join dim cur
       on cur.product_id = r.product_id
      and cur.is_current
