{{ config(unique_key=['_batch_id', 'recipe_id', 'step_no']) }}
{{ scalar_array('recipes', 'instructions', 'recipe_id', 'instruction', seq_col='step_no') }}
