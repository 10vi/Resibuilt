{#
  Pre-flight validator for a single table's column mapping.

  Raises compiler errors for hard failures and logs warnings for soft issues.

  Hard failures (halt the load):
    * Mapping row references a source_column that does not exist in RZ.
    * Two mapping rows project to the same target_column (PK already prevents,
      but we re-check defensively for seed drift).
    * Two mapping rows consume the same source_column (ambiguous rename).
    * Mapping row has neither source_column, transformation_expression, nor
      default_value (violates the CHECK constraint, but re-validated here to
      surface a clear message).
    * transformation_expression contains banned tokens (see
      assert_safe_transform_expression).
    * EXPLICIT mode but zero mapping rows.
    * target_incremental_column set in registry but not present in projection.

  Warnings (logged, do not halt):
    * Source column exists in RZ but is not referenced anywhere -> it will
      either pass through (HYBRID) or be dropped (EXPLICIT).
    * Target column exists in RCZ but will be AUTO_NULL every load.
#}
{% macro validate_column_mapping_for_table(table_cfg) %}
  {%- set source_database           = var('rz_source_database') -%}
  {%- set target_database           = var('rcz_target_database', target.database) -%}
  {%- set source_schema             = table_cfg['source_schema'] | upper -%}
  {%- set source_table              = table_cfg['source_table']  | upper -%}
  {%- set target_schema             = table_cfg['target_schema'] | upper -%}
  {%- set target_table              = table_cfg['target_table']  | upper -%}
  {%- set target_incremental_column = (table_cfg.get('target_incremental_column') or '') | upper -%}
  {%- set registry_mode             = (table_cfg.get('mapping_mode') or 'AUTO') | upper -%}
  {%- set ctx                       = source_schema ~ '.' ~ source_table -%}

  {%- set source_rel = adapter.get_relation(database=source_database, schema=source_schema, identifier=source_table) -%}
  {%- if source_rel is none -%}
    {%- do log('validate_column_mapping: source relation missing, skipping: ' ~ ctx, info=True) -%}
    {{ return({}) }}
  {%- endif -%}

  {%- set target_rel     = adapter.get_relation(database=target_database, schema=target_schema, identifier=target_table) -%}
  {%- set source_columns = adapter.get_columns_in_relation(source_rel) -%}
  {%- set target_columns = adapter.get_columns_in_relation(target_rel) if target_rel else [] -%}
  {%- set mapping_rows   = fetch_column_mapping_rows(source_schema, source_table) -%}
  {%- set effective_mode = resolve_mapping_mode(registry_mode, mapping_rows) -%}

  {%- set source_names = [] -%}
  {%- for c in source_columns -%}{%- do source_names.append(c.name | upper) -%}{%- endfor -%}

  {%- set seen_target_cols  = [] -%}
  {%- set consumed_sources  = [] -%}

  {%- for row in mapping_rows -%}
    {%- set tcol   = row['target_column'] | upper -%}
    {%- set scol   = row['source_column'] | upper if row['source_column'] else none -%}
    {%- set expr   = row['transformation_expression'] -%}
    {%- set dflt   = row['default_value'] -%}
    {%- set row_ctx = ctx ~ ' -> ' ~ tcol -%}

    {{ assert_safe_transform_expression(expr, row_ctx) }}

    {%- if tcol in seen_target_cols -%}
      {%- do exceptions.raise_compiler_error(
          'Duplicate target_column ' ~ tcol ~ ' in COLUMN_MAPPING for ' ~ ctx
      ) -%}
    {%- endif -%}
    {%- do seen_target_cols.append(tcol) -%}

    {%- if scol -%}
      {%- if scol not in source_names -%}
        {%- do exceptions.raise_compiler_error(
            'COLUMN_MAPPING references source_column ' ~ scol ~
            ' which does not exist in ' ~ source_database ~ '.' ~ ctx
        ) -%}
      {%- endif -%}
      {%- if scol in consumed_sources
             and (expr is none or expr | trim == '') -%}
        {%- do exceptions.raise_compiler_error(
            'source_column ' ~ scol ~ ' is consumed by multiple mapping rows '
            'as a direct projection in ' ~ ctx ~
            '. Use a transformation_expression if duplication is intentional.'
        ) -%}
      {%- endif -%}
      {%- do consumed_sources.append(scol) -%}
    {%- endif -%}

    {%- set has_expr    = expr is not none and expr | trim != '' -%}
    {%- set has_default = dflt is not none and dflt | trim != '' -%}
    {%- if not scol and not has_expr and not has_default -%}
      {%- do exceptions.raise_compiler_error(
          'COLUMN_MAPPING row for ' ~ row_ctx ~
          ' has no source_column, no transformation_expression, and no default_value.'
      ) -%}
    {%- endif -%}
  {%- endfor -%}

  {%- if effective_mode == 'EXPLICIT' and mapping_rows | length == 0 -%}
    {%- do exceptions.raise_compiler_error(
        'TABLE_REGISTRY.mapping_mode=EXPLICIT for ' ~ ctx ~
        ' but COLUMN_MAPPING has zero rows. Seed the mapping or switch to HYBRID.'
    ) -%}
  {%- endif -%}

  {#-- Soft: unmapped source columns --#}
  {%- if effective_mode == 'EXPLICIT' -%}
    {%- set dropped = [] -%}
    {%- for sn in source_names -%}
      {%- if sn not in consumed_sources -%}{%- do dropped.append(sn) -%}{%- endif -%}
    {%- endfor -%}
    {%- if dropped | length > 0 -%}
      {%- do log(
          '[column_mapping] ' ~ ctx ~ ' EXPLICIT mode will DROP ' ~
          (dropped | length) ~ ' unmapped source column(s): ' ~ (dropped | join(', ')),
          info=True
      ) -%}
    {%- endif -%}
  {%- endif -%}

  {#-- Soft: target-only columns that will always be NULL --#}
  {%- set projected_targets = seen_target_cols -%}
  {%- set auto_null = [] -%}
  {%- for tc in target_columns -%}
    {%- set tname = tc.name | upper -%}
    {%- if tname not in projected_targets
           and tname not in ['_BATCH_ID', '_LOADED_AT', '_SOURCE_SCHEMA', '_SOURCE_TABLE'] -%}
      {%- do auto_null.append(tname) -%}
    {%- endif -%}
  {%- endfor -%}
  {%- if auto_null | length > 0 -%}
    {%- do log(
        '[column_mapping] ' ~ ctx ~ ' has ' ~ (auto_null | length) ~
        ' target column(s) with no projection: ' ~ (auto_null | join(', ')),
        info=True
    ) -%}
  {%- endif -%}

  {#-- Hard: target_incremental_column must be projected --#}
  {%- if target_incremental_column
         and target_incremental_column not in projected_targets
         and target_incremental_column not in source_names
         and effective_mode == 'EXPLICIT' -%}
    {%- do exceptions.raise_compiler_error(
        'TABLE_REGISTRY.target_incremental_column=' ~ target_incremental_column ~
        ' for ' ~ ctx ~ ' is not produced by any mapping row.'
    ) -%}
  {%- endif -%}

  {{ return({
      'table': ctx,
      'mode': effective_mode,
      'mapping_rows': mapping_rows | length,
      'source_cols': source_names | length,
      'target_cols': target_columns | length,
      'unmapped_sources': source_names | reject('in', consumed_sources) | list | length,
      'auto_null_targets': auto_null | length
  }) }}
{% endmacro %}


{#
  Validate every active table in TABLE_REGISTRY (optionally scoped). Run from
  Airflow or ad-hoc via:
    dbt run-operation validate_all_column_mappings \
      --vars '{"run_mode":"SCHEMA","schema_name":"SALES"}'
#}
{% macro validate_all_column_mappings() %}
  {%- set rows = get_dynamic_registry_rows() -%}
  {%- set summary = [] -%}
  {%- for row in rows -%}
    {%- set result = validate_column_mapping_for_table(row) -%}
    {%- if result -%}{%- do summary.append(result) -%}{%- endif -%}
  {%- endfor -%}

  {%- if execute -%}
    {%- do log(
        '[column_mapping] validated ' ~ (summary | length) ~ ' table(s). ' ~
        'Details above.', info=True
    ) -%}
    {%- for s in summary -%}
      {%- do log(
          '  - ' ~ s.table ~ ' mode=' ~ s.mode ~ ' mapping_rows=' ~ s.mapping_rows ~
          ' src_cols=' ~ s.source_cols ~ ' tgt_cols=' ~ s.target_cols ~
          ' unmapped_src=' ~ s.unmapped_sources ~ ' auto_null_tgt=' ~ s.auto_null_targets,
          info=True
      ) -%}
    {%- endfor -%}
  {%- endif -%}

  {{ return('OK') }}
{% endmacro %}
