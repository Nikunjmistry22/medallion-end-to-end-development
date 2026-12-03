{{ config(unique_key=['_batch_id', 'product_id', 'image_seq']) }}

with records as (
    {{ api_records('products') }}
)

select
    try_to_number(r.rec:id::string)                       as product_id,
    i.index + 1                                           as image_seq,
    {{ clean_str('i.value') }}                            as image_url,
    r._batch_id, r._run_date, r._source_page, r._ingested_at, r._loaded_at,
    current_timestamp()                                   as _processed_at
from records r,
     lateral flatten(input => r.rec:images) i
qualify row_number() over (partition by r._batch_id, product_id, image_seq
                           order by r._source_page, r._record_index) = 1
