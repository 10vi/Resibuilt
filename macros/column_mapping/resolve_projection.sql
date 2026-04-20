{#
  Build the ordered projection for a source -> target load.

  Inputs:
    source_columns : list from adapter.get_columns_in_relation(source)
    target_columns : list from adapter.get_columns_in_relation(target)  (can be empty)
    mapping_rows   : list from fetch_column_mapping_rows(...)
    mapping_mode   : 'EXPLICIT' | 'HYBRID' (AUTO resolved upstream)

  Returns:
    list of dicts, one per output column, in final order:
      {
        'name'            : <UPPER target column name>,
        'expr'            : <SQL expression referencing src.<col> or literal>,
        'data_type'       : <resolved Snowflake type>,
        'resolution_kind' : 'MAPPED_EXPRESSION' | 'MAPPED_DIRECT' |
                            'MAPPED_DEFAULT'    | 'PASSTHROUGH'    |
                            'AUTO_NULL'         | 'TECHNICAL',
        'source_column'   : <UPPER source column>   | None,
        'ordinal'         : <int>
      }

  Policy:
    * EXPLICIT mode  : only mapping rows (+ technical cols + target-preserving
                       AUTO_NULL cols for pre-existing target columns).
                       Unmapped source cols are dropped.
    * HYBRID mode    : mapping rows first, then any un-consumed source cols as
                       PASSTHROUGH.
    * Both modes fill in technical columns and preserve any target columns not
      otherwise projected (AUTO_NULL).
#}

{% macro resolve_column_projection(source_columns, target_columns, mapping_rows, mapping_mode, batch_id, source_schema, source_table) %}
  {%- set mode = (mapping_mode or 'HYBRID') | upper -%}

  {%- set source_lookup = {} -%}
  {%- for col in source_columns -%}
    {%- do source_lookup.update({col.name | upper: col}) -%}
  {%- endfor -%}

  {%- set target_lookup = {} -%}
  {%- for col in target_columns -%}
    {%- do target_lookup.update({col.name | upper: col}) -%}
  {%- endfor -%}

  {%- set used_source_columns = [] -%}
  {%- set projected_columns   = [] -%}
  {%- set column_specs        = [] -%}
  {%- set next_ordinal        = namespace(v=0) -%}

  {#-- Phase 1: mapping rows --#}
  {%- for row in mapping_rows -%}
    {%- set mapped_source = row['source_column'] | upper if row['source_column'] else none -%}
    {%- set mapped_target = row['target_column'] | upper -%}
    {%- set expr          = row['transformation_expression'] -%}
    {%- set default_value = row['default_value'] -%}
    {%- set declared_type = row['target_data_type'] -%}
    {%- set source_col    = source_lookup.get(mapped_source) if mapped_source else none -%}

    {%- set target_col        = target_lookup.get(mapped_target) -%}
    {%- set target_col_type   = target_col.data_type if target_col else none -%}
    {%- set resolved_type     = declared_type or target_col_type
                                 or (source_col.data_type if source_col else 'VARCHAR') -%}

    {%- set kind = none -%}
    {%- set expression = none -%}

    {%- if expr is not none and expr | trim != '' -%}
      {%- set expression = expr -%}
      {%- set kind       = 'MAPPED_EXPRESSION' -%}
      {#- If the expression references a known source column by name, mark it consumed. -#}
      {%- if mapped_source and mapped_source in source_lookup -%}
        {%- do used_source_columns.append(mapped_source) -%}
      {%- endif -%}
    {%- elif source_col is not none -%}
      {%- set expression = 'src.' ~ adapter.quote(source_col.name) -%}
      {%- set kind       = 'MAPPED_DIRECT' -%}
      {%- if resolved_type and resolved_type != source_col.data_type -%}
        {%- set expression = 'CAST(src.' ~ adapter.quote(source_col.name) ~ ' AS ' ~ resolved_type ~ ')' -%}
      {%- endif -%}
      {%- do used_source_columns.append(mapped_source) -%}
    {%- elif default_value is not none and default_value | trim != '' -%}
      {%- set expression = default_value -%}
      {%- set kind       = 'MAPPED_DEFAULT' -%}
    {%- else -%}
      {#- Validator should have rejected this upstream; final safety net -#}
      {%- set expression = 'CAST(NULL AS ' ~ resolved_type ~ ')' -%}
      {%- set kind       = 'AUTO_NULL' -%}
    {%- endif -%}

    {%- set next_ordinal.v = next_ordinal.v + 1 -%}
    {%- do column_specs.append({
          'name':            mapped_target,
          'expr':            expression,
          'data_type':       resolved_type,
          'resolution_kind': kind,
          'source_column':   mapped_source,
          'ordinal':         row['ordinal'] or next_ordinal.v
    }) -%}
    {%- do projected_columns.append(mapped_target) -%}
  {%- endfor -%}

  {#-- Phase 2: pass-through for HYBRID only --#}
  {%- if mode == 'HYBRID' -%}
    {%- for col in source_columns -%}
      {%- set col_name = col.name | upper -%}
      {%- if col_name not in used_source_columns and col_name not in projected_columns -%}
        {%- set next_ordinal.v = next_ordinal.v + 1 -%}
        {%- do column_specs.append({
              'name':            col_name,
              'expr':            'src.' ~ adapter.quote(col.name),
              'data_type':       col.data_type,
              'resolution_kind': 'PASSTHROUGH',
              'source_column':   col_name,
              'ordinal':         10000 + next_ordinal.v
        }) -%}
        {%- do projected_columns.append(col_name) -%}
      {%- endif -%}
    {%- endfor -%}
  {%- endif -%}

  {#-- Phase 3: technical columns --#}
  {%- set technical_columns = [
        {'name': '_BATCH_ID',       'expr': dynamic_sql_literal(batch_id),       'data_type': 'VARCHAR'},
        {'name': '_LOADED_AT',      'expr': 'CURRENT_TIMESTAMP()',               'data_type': 'TIMESTAMP_NTZ'},
        {'name': '_SOURCE_SCHEMA',  'expr': dynamic_sql_literal(source_schema),  'data_type': 'VARCHAR'},
        {'name': '_SOURCE_TABLE',   'expr': dynamic_sql_literal(source_table),   'data_type': 'VARCHAR'}
     ] -%}
  {%- for tc in technical_columns -%}
    {%- if tc['name'] not in projected_columns -%}
      {%- set next_ordinal.v = next_ordinal.v + 1 -%}
      {%- do column_specs.append({
            'name':            tc['name'],
            'expr':            tc['expr'],
            'data_type':       tc['data_type'],
            'resolution_kind': 'TECHNICAL',
            'source_column':   none,
            'ordinal':         20000 + next_ordinal.v
      }) -%}
      {%- do projected_columns.append(tc['name']) -%}
    {%- endif -%}
  {%- endfor -%}

  {#-- Phase 4: preserve target-only columns as AUTO_NULL --#}
  {%- for tcol in target_columns -%}
    {%- set tname = tcol.name | upper -%}
    {%- if tname not in projected_columns -%}
      {%- set next_ordinal.v = next_ordinal.v + 1 -%}
      {%- do column_specs.append({
            'name':            tname,
            'expr':            'CAST(NULL AS ' ~ tcol.data_type ~ ')',
            'data_type':       tcol.data_type,
            'resolution_kind': 'AUTO_NULL',
            'source_column':   none,
            'ordinal':         30000 + next_ordinal.v
      }) -%}
      {%- do projected_columns.append(tname) -%}
    {%- endif -%}
  {%- endfor -%}

  {#-- Final sort by ordinal so output order is stable and user-controllable --#}
  {%- set ordered_specs = column_specs | sort(attribute='ordinal') -%}
  {{ return(ordered_specs) }}
{% endmacro %}
