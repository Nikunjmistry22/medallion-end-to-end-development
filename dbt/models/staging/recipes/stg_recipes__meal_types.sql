{{ config(unique_key=['_batch_id', 'recipe_id', 'meal_type']) }}
{{ scalar_array('recipes', 'mealType', 'recipe_id', 'meal_type', lower_value=true) }}
