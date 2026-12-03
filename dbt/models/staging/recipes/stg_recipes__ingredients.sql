{{ config(unique_key=['_batch_id', 'recipe_id', 'ingredient_seq']) }}
{{ scalar_array('recipes', 'ingredients', 'recipe_id', 'ingredient', seq_col='ingredient_seq') }}
