{%- set type1 = ['rating', 'review_count', 'user_id', 'image_url'] %}

with latest_batch as (
    select max(_batch_id) as _batch_id from {{ ref('int_recipes__latest') }}
),
counts as (
    select recipe_id,
           count(*) as ingredient_count
    from {{ ref('stg_recipes__ingredients') }}
    where _batch_id = (select _batch_id from latest_batch)
    group by recipe_id
),
steps as (
    select recipe_id, count(*) as step_count
    from {{ ref('stg_recipes__instructions') }}
    where _batch_id = (select _batch_id from latest_batch)
    group by recipe_id
)

select
    s.dbt_scd_id                                          as recipe_sk,
    s.recipe_id,
    s.recipe_name, s.cuisine, s.difficulty, s.prep_time_minutes, s.cook_time_minutes,
    s.servings, s.calories_per_serving,
    {% for c in type1 -%}
    last_value(s.{{ c }}) over (partition by s.recipe_id order by s.dbt_valid_from
                                rows between unbounded preceding and unbounded following) as {{ c }},
    {% endfor -%}
    s.prep_time_minutes + s.cook_time_minutes             as total_time_minutes,
    c.ingredient_count,
    st.step_count,
    s.dbt_valid_from                                      as valid_from,
    s.dbt_valid_to                                        as valid_to,
    s.dbt_valid_to is null                                as is_current,
    coalesce(s.dbt_is_deleted::string ilike 'true', false) as is_deleted,
    s._batch_id                                           as source_batch_id
from {{ ref('snap_recipes') }} s
left join counts c  on c.recipe_id  = s.recipe_id
left join steps  st on st.recipe_id = s.recipe_id
