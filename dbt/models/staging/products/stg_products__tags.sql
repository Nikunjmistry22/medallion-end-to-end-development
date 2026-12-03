{{ config(unique_key=['_batch_id', 'product_id', 'tag']) }}

with records as (
    {{ api_records('products') }}
)

select
    try_to_number(r.rec:id::string)                       as product_id,
    lower({{ clean_str('t.value') }})                     as tag,
    r._batch_id, r._run_date, r._source_page, r._ingested_at, r._loaded_at,
    current_timestamp()                                   as _processed_at
from records r,
     lateral flatten(input => r.rec:tags) t
where {{ clean_str('t.value') }} is not null
qualify row_number() over (partition by r._batch_id, product_id, tag
                           order by r._source_page, r._record_index) = 1
