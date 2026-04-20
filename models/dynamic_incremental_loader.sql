{{
  config(
    materialized='incremental',
    unique_key='run_id',
    incremental_strategy='merge',
    on_schema_change='sync_all_columns',
    tags=['rz', 'rcz', 'metadata_driven']
  )
}}

{%- set runtime_tables = get_dynamic_registry_rows() -%}

{%- if execute -%}
  {%- for table_cfg in runtime_tables -%}
    {%- do log('Running metadata-driven load for ' ~ table_cfg['source_schema'] ~ '.' ~ table_cfg['source_table'], info=True) -%}
    {%- do run_query(execute_dynamic_load(table_cfg)) -%}
  {%- endfor -%}
{%- endif -%}

with run_summary as (
    select
        '{{ invocation_id }}' as run_id,
        '{{ var("batch_id", invocation_id) }}' as batch_id,
        '{{ var("run_mode", "ALL") }}' as mode,
        {{ runtime_tables | length }} as tables_selected,
        current_timestamp() as completed_at
)
select *
from run_summary
{% if is_incremental() %}
where run_id not in (select run_id from {{ this }})
{% endif %}
