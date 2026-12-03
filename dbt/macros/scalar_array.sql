{#
  Child table from an array of plain values (tags, ingredients, steps ...).
  Same idea as "from_array" + "scalar_column" in config/schemas/*.schema.json.
    seq_col  given -> keeps order (1-based), one row per position
    seq_col  none  -> a set: one row per distinct value (dedupe)
#}
{% macro scalar_array(source_name, array_key, parent_col, value_col, seq_col=none, lower_value=false) %}
with records as (
    {{ api_records(source_name) }}
)
select
    try_to_number(r.rec:id::string)                                    as {{ parent_col }},
    {% if seq_col %}a.index + 1                                        as {{ seq_col }},{% endif %}
    {% if lower_value %}lower({{ clean_str('a.value') }}){% else %}{{ clean_str('a.value') }}{% endif %} as {{ value_col }},
    r._batch_id, r._run_date, r._source_page, r._ingested_at, r._loaded_at,
    current_timestamp()                                                as _processed_at
from records r,
     lateral flatten(input => r.rec:"{{ array_key }}") a
where {{ clean_str('a.value') }} is not null
qualify row_number() over (
    partition by r._batch_id, {{ parent_col }}, {{ seq_col if seq_col else value_col }}
    order by r._source_page, r._record_index) = 1
{% endmacro %}
