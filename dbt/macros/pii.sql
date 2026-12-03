{#
  PII rules - same intent as the Python silver layer (config/schemas/*.schema.json "pii"):
    hash  -> salted SHA-256 of lower(clean(value)); joinable, not reversible
    mask  -> first letter of each word + stars   ("Emily Johnson" -> "E**** J******")
    scrub -> emails / phone numbers inside free text replaced by [EMAIL] / [PHONE]

  The salt never appears in model SQL: it lives only inside a SECURE function
  (definition hidden from other roles), created at the start of every dbt run.
  Salt comes from env var DBT_PII_SALT. dev falls back to a fixed dev salt; prod refuses to run.
  Never change the salt of an environment: every existing hash would stop matching.
#}

{% macro clean_str(expr) -%}
    nullif(trim(regexp_replace({{ expr }}::string, '\\s+', ' ')), '')
{%- endmacro %}


{% macro create_pii_hash_function() %}
    {% set salt = env_var('DBT_PII_SALT', '') %}
    {% if not salt %}
        {% if target.name != 'dev' %}
            {{ exceptions.raise_compiler_error("DBT_PII_SALT is not set - target '" ~ target.name ~ "' requires a PII salt") }}
        {% endif %}
        {% set salt = 'dev-only-salt-change-me' %}
    {% endif %}
    {% if "'" in salt or "$" in salt %}
        {{ exceptions.raise_compiler_error("DBT_PII_SALT must not contain ' or $") }}
    {% endif %}
    create or replace secure function {{ target.database }}.STAGING.PII_HASH(v string)
      returns string
      comment = 'salted SHA-256 for PII columns; salt is set by dbt from DBT_PII_SALT'
      as $$
        case when nullif(trim(v), '') is null then null
             else sha2('{{ salt }}' || '|' || lower(trim(regexp_replace(v, '\\s+', ' '))), 256)
        end
      $$
{% endmacro %}


{% macro pii_hash(expr) -%}
    {{ target.database }}.STAGING.PII_HASH({{ expr }}::string)
{%- endmacro %}


{% macro pii_mask(expr) -%}
    case when {{ clean_str(expr) }} is null then null
         else array_to_string(
                transform(split({{ clean_str(expr) }}, ' '),
                          w variant -> left(w::string, 1) || repeat('*', greatest(length(w::string) - 1, 0))),
                ' ')
    end
{%- endmacro %}


{% macro pii_scrub(expr) -%}
    regexp_replace(
      regexp_replace({{ clean_str(expr) }},
                     '[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+[.][A-Za-z0-9.-]+', '[EMAIL]'),
      '[+]?[0-9][0-9 ().-]{7,}[0-9]', '[PHONE]')
{%- endmacro %}
