{{ config(unique_key=['_batch_id', 'product_id']) }}

{%- set mapped = ['id', 'title', 'description', 'category', 'brand', 'sku', 'price',
                  'discountPercentage', 'rating', 'stock', 'weight', 'dimensions',
                  'warrantyInformation', 'shippingInformation', 'availabilityStatus',
                  'returnPolicy', 'minimumOrderQuantity', 'meta', 'thumbnail',
                  'reviews', 'tags', 'images'] %}

with records as (
    {{ api_records('products') }}
)

select
    try_to_number(rec:id::string)                         as product_id,
    {{ clean_str('rec:title') }}                          as title,
    {{ clean_str('rec:description') }}                    as description,
    lower({{ clean_str('rec:category') }})                as category,
    {{ clean_str('rec:brand') }}                          as brand,
    {{ clean_str('rec:sku') }}                            as sku,
    try_to_number(rec:price::string, 12, 2)               as price,
    try_to_double(rec:discountPercentage::string)         as discount_pct,
    try_to_double(rec:rating::string)                     as rating,
    try_to_number(rec:stock::string)                      as stock,
    try_to_double(rec:weight::string)                     as weight,
    try_to_double(rec:dimensions:width::string)           as width,
    try_to_double(rec:dimensions:height::string)          as height,
    try_to_double(rec:dimensions:depth::string)           as depth,
    {{ clean_str('rec:warrantyInformation') }}            as warranty_information,
    {{ clean_str('rec:shippingInformation') }}            as shipping_information,
    {{ clean_str('rec:availabilityStatus') }}             as availability_status,
    {{ clean_str('rec:returnPolicy') }}                   as return_policy,
    try_to_number(rec:minimumOrderQuantity::string)       as minimum_order_quantity,
    {{ clean_str('rec:meta:barcode') }}                   as barcode,
    {{ clean_str('rec:meta:qrCode') }}                    as qr_code_url,
    {{ clean_str('rec:thumbnail') }}                      as thumbnail_url,
    try_to_timestamp_tz(rec:meta:createdAt::string)       as created_at,
    try_to_timestamp_tz(rec:meta:updatedAt::string)       as updated_at,
    {{ unmapped_keys('rec', mapped) }}                    as _extra,
    _batch_id, _run_date, _source_page, _ingested_at, _loaded_at,
    current_timestamp()                                   as _processed_at
from records
-- one row per product per batch (an API page overlap must not create duplicates)
qualify row_number() over (partition by _batch_id, product_id order by _source_page, _record_index) = 1
