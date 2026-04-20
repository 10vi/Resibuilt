{#
  Print the projection plan for a single table without executing any load.

  Usage:
    dbt run-operation preview_column_mapping --vars '{
      "source_schema": "SALES",
      "source_table":  "ORDERS"
    }'
#}
{% macro preview_column_mapping() %}
  {%- set source_database = var('rz_source_database') -%}
  {%- set target_database = var('rcz_target_database', target.database) -%}
  {%- set source_schema   = var('source_schema') | upper -%}
  {%- set source_table    = var('source_table')  | upper -%}

  {%- set registry_sql -%}
    SELECT target_schema, target_table, load_type, incremental_column,
           target_incremental_column, primary_key, mapping_mode
    FROM {{ dynamic_metadata_relation('TABLE_REGISTRY') }}
    WHERE source_schema = '{{ source_schema }}' AND source_table = '{{ source_table }}'
      AND active_flag = TRUE
  {%- endset -%}

  {%- if execute -%}
    {%- set reg = run_query(registry_sql) -%}
    {%- if reg.rows | length == 0 -%}
      {%- do exceptions.raise_compiler_error(
          'No active TABLE_REGISTRY row for ' ~ source_schema ~ '.' ~ source_table
      ) -%}
    {%- endif -%}
    {%- set r = reg.rows[0] -%}
    {%- set table_cfg = {
          'source_schema': source_schema,
          'source_table':  source_table,
          'target_schema': r[0] | upper,
          'target_table':  r[1] | upper,
          'load_type':     r[2],
          'incremental_column':        r[3],
          'target_incremental_column': r[4],
          'primary_key':               r[5],
          'mapping_mode':              r[6]
    } -%}

    {%- set source_rel     = adapter.get_relation(database=source_database, schema=table_cfg.source_schema, identifier=table_cfg.source_table) -%}
    {%- set target_rel     = adapter.get_relation(database=target_database, schema=table_cfg.target_schema, identifier=table_cfg.target_table) -%}
    {%- set source_columns = adapter.get_columns_in_relation(source_rel) if source_rel else [] -%}
    {%- set target_columns = adapter.get_columns_in_relation(target_rel) if target_rel else [] -%}
    {%- set mapping_rows   = fetch_column_mapping_rows(source_schema, source_table) -%}
    {%- set effective_mode = resolve_mapping_mode(table_cfg.mapping_mode, mapping_rows) -%}
    {%- set specs          = resolve_column_projection(
                               source_columns, target_columns, mapping_rows,
                               effective_mode, 'PREVIEW_BATCH',
                               source_schema, source_table
                           ) -%}

    {%- do log('', info=True) -%}
    {%- do log('=== preview_column_mapping: ' ~ source_schema ~ '.' ~ source_table ~
               ' (mode=' ~ effective_mode ~ ', ' ~ (specs | length) ~ ' columns) ===', info=True) -%}
    {%- do log(
        '  %-4s %-30s %-18s %-30s %s' | format('#', 'TARGET_COLUMN', 'KIND', 'SOURCE_COLUMN', 'EXPRESSION'),
        info=True
    ) -%}
    {%- set idx = namespace(v=0) -%}
    {%- for s in specs -%}
      {%- set idx.v = idx.v + 1 -%}
      {%- do log(
          '  %-4s %-30s %-18s %-30s %s' | format(
              idx.v, s.name, s.resolution_kind,
              (s.source_column or '-'),
              s.expr
          ),
          info=True
      ) -%}
    {%- endfor -%}
    {%- do log('=== end preview ===', info=True) -%}
  {%- endif -%}
  {{ return('OK') }}
{% endmacro %}
