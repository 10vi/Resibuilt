{#
  Bootstrap COLUMN_MAPPING rows for a table from INFORMATION_SCHEMA so the
  team can start from an auto-generated baseline and review diffs.

  Strategies:
    NAME       -- pair columns where UPPER(source.name) = UPPER(target.name).
                  Only rows where types differ produce seeds; identity pairs
                  are left to the pipeline's pass-through behavior.
    POSITIONAL -- pair by ordinal_position. Use when RZ/RCZ were deliberately
                  created with parallel column orders.
    FUZZY      -- pair by best Snowflake JAROWINKLER_SIMILARITY >= threshold,
                  with 1:1 matching. Best-effort; always review before writing.

  Usage (single table):
    dbt run-operation bootstrap_column_mapping --vars '{
      "source_schema": "SALES",
      "source_table":  "ORDERS",
      "target_schema": "SALES",
      "target_table":  "ORDERS",
      "strategy":      "FUZZY",
      "similarity_threshold": 0.82,
      "write": true
    }'

  Usage (every active registry row):
    dbt run-operation bootstrap_all_column_mappings --vars '{
      "strategy": "FUZZY",
      "similarity_threshold": 0.82,
      "write": false
    }'

  Set write=false (default) to dry-run; proposed rows are logged only.
#}

{#
  Internal core: given explicit table coords + strategy args, compute the
  pairing SQL, execute it, optionally MERGE into COLUMN_MAPPING, and return
  the proposed list.
#}
{% macro _bootstrap_pairs_for_table(
    source_schema, source_table,
    target_schema, target_table,
    strategy, similarity_threshold, write_flag
) %}
  {%- set src_db = var('rz_source_database') -%}
  {%- set tgt_db = var('rcz_target_database', target.database) -%}
  {%- set src_schema = source_schema | upper -%}
  {%- set src_table  = source_table  | upper -%}
  {%- set tgt_schema = (target_schema or src_schema) | upper -%}
  {%- set tgt_table  = (target_table  or src_table)  | upper -%}
  {%- set strat      = (strategy or 'FUZZY') | upper -%}
  {%- set thresh     = (similarity_threshold or 0.80) | float -%}
  {%- set write      = write_flag or false -%}

  {%- if strat not in ['NAME', 'POSITIONAL', 'FUZZY'] -%}
    {%- do exceptions.raise_compiler_error('Unknown bootstrap strategy: ' ~ strat) -%}
  {%- endif -%}

  {%- set pairing_sql -%}
    WITH s AS (
      SELECT UPPER(column_name) AS src_col,
             ordinal_position   AS src_pos,
             data_type          AS src_type
      FROM {{ src_db }}.INFORMATION_SCHEMA.COLUMNS
      WHERE UPPER(table_schema) = '{{ src_schema }}'
        AND UPPER(table_name)   = '{{ src_table  }}'
    ),
    t AS (
      SELECT UPPER(column_name) AS tgt_col,
             ordinal_position   AS tgt_pos,
             data_type          AS tgt_type
      FROM {{ tgt_db }}.INFORMATION_SCHEMA.COLUMNS
      WHERE UPPER(table_schema) = '{{ tgt_schema }}'
        AND UPPER(table_name)   = '{{ tgt_table  }}'
    )
    {% if strat == 'NAME' %}
    SELECT s.src_col, t.tgt_col, s.src_type, t.tgt_type, 1.0 AS score
    FROM s JOIN t ON s.src_col = t.tgt_col
    WHERE s.src_type <> t.tgt_type
    {% elif strat == 'POSITIONAL' %}
    SELECT s.src_col, t.tgt_col, s.src_type, t.tgt_type, 1.0 AS score
    FROM s JOIN t ON s.src_pos = t.tgt_pos
    WHERE s.src_col <> t.tgt_col OR s.src_type <> t.tgt_type
    {% else %}
    SELECT src_col, tgt_col, src_type, tgt_type, score FROM (
      SELECT s.src_col, t.tgt_col, s.src_type, t.tgt_type,
             JAROWINKLER_SIMILARITY(s.src_col, t.tgt_col) / 100.0 AS score
      FROM s CROSS JOIN t
    )
    WHERE score >= {{ thresh }}
    QUALIFY ROW_NUMBER() OVER (PARTITION BY src_col ORDER BY score DESC) = 1
       AND ROW_NUMBER() OVER (PARTITION BY tgt_col ORDER BY score DESC) = 1
    {% endif %}
  {%- endset -%}

  {%- set proposed = [] -%}
  {%- if execute -%}
    {%- set result = run_query(pairing_sql) -%}
    {%- for row in result.rows -%}
      {%- do proposed.append({
            'source_column':    row[0],
            'target_column':    row[1],
            'source_data_type': row[2],
            'target_data_type': row[3],
            'score':            row[4]
      }) -%}
    {%- endfor -%}

    {%- do log(
        '[bootstrap] ' ~ src_schema ~ '.' ~ src_table ~ ' -> ' ~ tgt_schema ~ '.' ~ tgt_table ~
        '  strategy=' ~ strat ~ '  proposals=' ~ (proposed | length) ~ '  write=' ~ write,
        info=True
    ) -%}
    {%- for p in proposed -%}
      {%- do log(
          '    ' ~ p.source_column ~ ' (' ~ p.source_data_type ~ ') -> ' ~
          p.target_column ~ ' (' ~ p.target_data_type ~ ')  score=' ~ p.score,
          info=True
      ) -%}
    {%- endfor -%}

    {%- if write and proposed | length > 0 -%}
      {%- set values = [] -%}
      {%- set ordinal_ns = namespace(v=0) -%}
      {%- for p in proposed -%}
        {%- set ordinal_ns.v = ordinal_ns.v + 10 -%}
        {%- set expr_literal = 'NULL' -%}
        {%- if p.source_data_type and p.target_data_type
               and (p.source_data_type | upper) != (p.target_data_type | upper) -%}
          {%- set expr_literal = dynamic_sql_literal(
              'CAST(src.\"' ~ p.source_column ~ '\" AS ' ~ p.target_data_type ~ ')'
          ) -%}
        {%- endif -%}
        {%- do values.append(
            "(" ~
            dynamic_sql_literal(src_schema) ~ "," ~
            dynamic_sql_literal(src_table)  ~ "," ~
            dynamic_sql_literal(p.source_column) ~ "," ~
            dynamic_sql_literal(p.target_column) ~ "," ~
            dynamic_sql_literal(p.target_data_type) ~ "," ~
            expr_literal ~ ",NULL," ~
            (ordinal_ns.v | string) ~ "," ~
            dynamic_sql_literal('bootstrap:' ~ strat) ~ ",TRUE)"
        ) -%}
      {%- endfor -%}

      {%- set merge_sql -%}
        MERGE INTO {{ dynamic_metadata_relation('COLUMN_MAPPING') }} tgt
        USING (
          SELECT * FROM (VALUES
            {{ values | join(',\n            ') }}
          ) AS v (
            source_schema, source_table, source_column, target_column,
            target_data_type, transformation_expression, default_value,
            ordinal, description, is_active
          )
        ) src
          ON  tgt.source_schema = src.source_schema
         AND  tgt.source_table  = src.source_table
         AND  tgt.target_column = src.target_column
        WHEN MATCHED THEN UPDATE SET
            source_column             = src.source_column,
            target_data_type          = COALESCE(tgt.target_data_type, src.target_data_type),
            transformation_expression = COALESCE(tgt.transformation_expression, src.transformation_expression),
            ordinal                   = COALESCE(tgt.ordinal, src.ordinal),
            description               = COALESCE(tgt.description, src.description),
            is_active                 = src.is_active,
            updated_at                = CURRENT_TIMESTAMP()
        WHEN NOT MATCHED THEN INSERT (
            source_schema, source_table, source_column, target_column,
            target_data_type, transformation_expression, default_value,
            ordinal, description, is_active, created_at, updated_at
        ) VALUES (
            src.source_schema, src.source_table, src.source_column, src.target_column,
            src.target_data_type, src.transformation_expression, src.default_value,
            src.ordinal, src.description, src.is_active,
            CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()
        )
      {%- endset -%}
      {%- do run_query(merge_sql) -%}
      {%- do log('[bootstrap] wrote ' ~ (proposed | length) ~ ' mapping row(s).', info=True) -%}
    {%- elif not write -%}
      {%- do log('[bootstrap] DRY-RUN -- set --vars \'{"write": true}\' to persist.', info=True) -%}
    {%- endif -%}
  {%- endif -%}

  {{ return(proposed) }}
{% endmacro %}


{% macro bootstrap_column_mapping() %}
  {{ return(_bootstrap_pairs_for_table(
      var('source_schema'),
      var('source_table'),
      var('target_schema', none),
      var('target_table',  none),
      var('strategy', 'FUZZY'),
      var('similarity_threshold', 0.80),
      var('write', false)
  )) }}
{% endmacro %}


{% macro bootstrap_all_column_mappings() %}
  {%- set strategy  = var('strategy', 'FUZZY') -%}
  {%- set threshold = var('similarity_threshold', 0.80) -%}
  {%- set write     = var('write', false) -%}
  {%- set rows      = get_dynamic_registry_rows() -%}

  {%- set total_proposed = namespace(v=0) -%}
  {%- for row in rows -%}
    {%- set proposed = _bootstrap_pairs_for_table(
          row['source_schema'], row['source_table'],
          row['target_schema'], row['target_table'],
          strategy, threshold, write
       ) -%}
    {%- set total_proposed.v = total_proposed.v + (proposed | length) -%}
  {%- endfor -%}

  {%- if execute -%}
    {%- do log(
        '[bootstrap_all] scanned=' ~ (rows | length) ~
        '  total_proposed=' ~ total_proposed.v ~
        '  write=' ~ write, info=True
    ) -%}
  {%- endif -%}
  {{ return('OK') }}
{% endmacro %}
