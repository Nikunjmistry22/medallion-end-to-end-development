{#- Type 2 columns: value of that version. Type 1 columns: latest known value on every version. -#}
{%- set type1 = ['description', 'weight', 'width', 'height', 'depth', 'barcode', 'qr_code_url',
                 'thumbnail_url', 'created_at', 'updated_at'] %}

select
    dbt_scd_id                                            as product_sk,
    product_id,
    title, category, brand, sku, price, discount_pct, stock, availability_status, rating,
    return_policy, warranty_information, shipping_information, minimum_order_quantity,
    {% for c in type1 -%}
    last_value({{ c }}) over (partition by product_id order by dbt_valid_from
                              rows between unbounded preceding and unbounded following) as {{ c }},
    {% endfor -%}
    dbt_valid_from                                        as valid_from,
    dbt_valid_to                                          as valid_to,
    dbt_valid_to is null                                  as is_current,
    coalesce(dbt_is_deleted::string ilike 'true', false)  as is_deleted,
    _batch_id                                             as source_batch_id
from {{ ref('snap_products') }}
