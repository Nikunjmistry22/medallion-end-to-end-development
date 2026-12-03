{#
  One row per API record, from the bronze table RAW.API_PAGES.

    rec            the record as VARIANT
    _batch_id ...  lineage (which batch / page / when)

  Incremental: only pages loaded after the newest _loaded_at already in the model.
  A batch re-loaded with --reload gets a new LOADED_AT, so it is picked up again and
  MERGEd over its old rows (unique_key includes _batch_id) - no duplicates.
#}
{% macro api_records(source_name) %}
    {%- set rkey = var('records_key')[source_name] -%}
    select
        p.batch_id                as _batch_id,
        p.run_date                as _run_date,
        p.page                    as _source_page,
        p.fetched_at              as _ingested_at,
        p.loaded_at               as _loaded_at,
        r.index                   as _record_index,
        r.value                   as rec
    from {{ source('raw', 'api_pages') }} p,
         lateral flatten(input => p.payload:data:"{{ rkey }}") r
    where p.source = '{{ source_name }}'
    {% if is_incremental() %}
      and p.loaded_at > (select coalesce(max(_loaded_at), '1900-01-01'::timestamp_tz) from {{ this }})
    {% endif %}
{% endmacro %}


{# keys of a record that are NOT mapped to a column -> kept in _extra so new API fields are never lost #}
{% macro unmapped_keys(rec, mapped) -%}
    nullif(object_delete({{ rec }}, '{{ mapped | join("', '") }}'), object_construct())
{%- endmacro %}


{# rows of the latest batch only (input for snapshots) #}
{% macro latest_batch_filter(relation) -%}
    _batch_id = (select _batch_id from {{ relation }}
                 order by _run_date desc, _ingested_at desc limit 1)
{%- endmacro %}
