{#
  Schema-evolution alarm. _extra holds API fields that no column maps yet.
  Fails (as a WARNING) when the API starts sending a new field, listing the new keys,
  so a developer can decide: add a column (append_new_columns adds it, nothing is dropped)
  or mark it PII / ignore it.
#}
{% test no_unmapped_fields(model, column_name) %}
    select distinct f.key as new_field
    from {{ model }},
         lateral flatten(input => {{ column_name }}) f
    where {{ column_name }} is not null
{% endtest %}
