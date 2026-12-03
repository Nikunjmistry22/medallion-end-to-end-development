{{ config(unique_key=['_batch_id', 'recipe_id']) }}

{%- set mapped = ['id', 'name', 'cuisine', 'difficulty', 'prepTimeMinutes', 'cookTimeMinutes',
                  'servings', 'caloriesPerServing', 'rating', 'reviewCount', 'userId', 'image',
                  'ingredients', 'instructions', 'tags', 'mealType'] %}

with records as (
    {{ api_records('recipes') }}
)

select
    try_to_number(rec:id::string)                         as recipe_id,
    {{ clean_str('rec:name') }}                           as recipe_name,
    lower({{ clean_str('rec:cuisine') }})                 as cuisine,
    lower({{ clean_str('rec:difficulty') }})              as difficulty,
    try_to_number(rec:prepTimeMinutes::string)            as prep_time_minutes,
    try_to_number(rec:cookTimeMinutes::string)            as cook_time_minutes,
    try_to_number(rec:servings::string)                   as servings,
    try_to_number(rec:caloriesPerServing::string)         as calories_per_serving,
    try_to_double(rec:rating::string)                     as rating,
    try_to_number(rec:reviewCount::string)                as review_count,
    try_to_number(rec:userId::string)                     as user_id,
    {{ clean_str('rec:image') }}                          as image_url,
    {{ unmapped_keys('rec', mapped) }}                    as _extra,
    _batch_id, _run_date, _source_page, _ingested_at, _loaded_at,
    current_timestamp()                                   as _processed_at
from records
qualify row_number() over (partition by _batch_id, recipe_id order by _source_page, _record_index) = 1
