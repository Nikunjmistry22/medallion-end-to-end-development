{{ config(unique_key=['_batch_id', 'product_id', 'review_seq']) }}

with records as (
    {{ api_records('products') }}
)

select
    try_to_number(r.rec:id::string)                       as product_id,
    rv.index + 1                                          as review_seq,
    try_to_number(rv.value:rating::string)                as rating,
    {{ pii_scrub('rv.value:comment') }}                   as comment,
    try_to_timestamp_tz(rv.value:date::string)            as review_date,
    {{ pii_mask('rv.value:reviewerName') }}               as reviewer_name_masked,
    {{ pii_hash('rv.value:reviewerEmail') }}              as reviewer_email_hash,
    r._batch_id, r._run_date, r._source_page, r._ingested_at, r._loaded_at,
    current_timestamp()                                   as _processed_at
from records r,
     lateral flatten(input => r.rec:reviews) rv
qualify row_number() over (partition by r._batch_id, product_id, review_seq
                           order by r._source_page, r._record_index) = 1
