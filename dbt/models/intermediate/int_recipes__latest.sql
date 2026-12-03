-- The newest batch only = "the state of the API now". Input for the SCD2 snapshot.
select *
from {{ ref('stg_recipes__recipes') }}
where {{ latest_batch_filter(ref('stg_recipes__recipes')) }}
