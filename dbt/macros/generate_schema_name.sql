{# Use the folder's schema as-is (STAGING / SNAPSHOTS / MARTS) instead of dbt's
   default "<target_schema>_<custom>" naming. Env separation is by DATABASE (DE_DEV / DE_PROD). #}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ (custom_schema_name or target.schema) | trim | upper }}
{%- endmacro %}
