{#
  Shared helpers used by column-mapping macros.
#}

{#
  Guard against SQL injection / accidental DDL hidden in metadata-managed
  transformation_expression values. Rejects statement terminators, comment
  starters, and DDL keywords. Called by validate_column_mappings.
#}
{% macro assert_safe_transform_expression(expr, ctx) %}
  {%- if expr is none or expr | trim == '' -%}
    {{ return('') }}
  {%- endif -%}
  {%- set lower_expr = expr | lower -%}
  {%- set banned_tokens = [
        ';', '--', '/*', '*/',
        ' drop ', ' truncate ', ' delete ', ' update ',
        ' insert ', ' merge ', ' alter ', ' grant ',
        ' revoke ', ' create ', ' call '
     ] -%}
  {%- for token in banned_tokens -%}
    {%- if token in ' ' ~ lower_expr ~ ' ' -%}
      {%- do exceptions.raise_compiler_error(
          'Unsafe transformation_expression for ' ~ ctx ~
          ': token ' ~ token | trim ~ ' is not allowed. Expression: ' ~ expr
      ) -%}
    {%- endif -%}
  {%- endfor -%}
{% endmacro %}

{#
  Fetch all COLUMN_MAPPING rows for a single source table, ordered by ordinal.
#}
{% macro fetch_column_mapping_rows(source_schema, source_table) %}
  {%- set sql -%}
    SELECT
        source_column,
        target_column,
        target_data_type,
        transformation_expression,
        default_value,
        COALESCE(ordinal, 1000) AS ordinal
    FROM {{ dynamic_metadata_relation('COLUMN_MAPPING') }}
    WHERE source_schema = {{ dynamic_sql_literal(source_schema | upper) }}
      AND source_table  = {{ dynamic_sql_literal(source_table  | upper) }}
      AND is_active = TRUE
    ORDER BY ordinal, target_column
  {%- endset -%}

  {%- set rows = [] -%}
  {%- if execute -%}
    {%- set result = run_query(sql) -%}
    {%- for row in result.rows -%}
      {%- do rows.append({
            'source_column':             row[0],
            'target_column':             row[1],
            'target_data_type':          row[2],
            'transformation_expression': row[3],
            'default_value':             row[4],
            'ordinal':                   row[5]
      }) -%}
    {%- endfor -%}
  {%- endif -%}
  {{ return(rows) }}
{% endmacro %}

{#
  Pick the effective mapping_mode for a table. If the registry has an explicit
  mode, honor it. If it's AUTO, resolve to EXPLICIT when mappings exist and
  HYBRID otherwise (backwards-compatible with tables that have zero mapping
  rows).
#}
{% macro resolve_mapping_mode(registry_mode, mapping_rows) %}
  {%- set mode = (registry_mode or 'AUTO') | upper -%}
  {%- if mode == 'AUTO' -%}
    {%- if mapping_rows | length > 0 -%}
      {{ return('EXPLICIT') }}
    {%- else -%}
      {{ return('HYBRID') }}
    {%- endif -%}
  {%- endif -%}
  {{ return(mode) }}
{% endmacro %}
