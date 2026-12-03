{{ config(unique_key=['_batch_id', 'recipe_id', 'tag']) }}
{{ scalar_array('recipes', 'tags', 'recipe_id', 'tag', lower_value=true) }}
