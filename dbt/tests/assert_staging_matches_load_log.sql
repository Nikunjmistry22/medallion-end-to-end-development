-- Completeness: every batch the loader marked SUCCESS must be in staging with the same record count.
-- (Products/recipes are de-duplicated per batch, so a count above the API total is also a failure.)
with loaded as (
    select source, batch_id, max_by(records_loaded, loaded_at) as records_loaded
    from {{ source('raw', 'load_log') }}
    where status = 'SUCCESS'
    group by source, batch_id
),
staged as (
    select 'products' as source, _batch_id as batch_id, count(*) as n
    from {{ ref('stg_products__products') }} group by 2
    union all
    select 'recipes', _batch_id, count(*)
    from {{ ref('stg_recipes__recipes') }} group by 2
)
select l.source, l.batch_id, l.records_loaded, coalesce(s.n, 0) as records_staged
from loaded l
left join staged s using (source, batch_id)
where l.source in ('products', 'recipes')
  and coalesce(s.n, 0) <> l.records_loaded
