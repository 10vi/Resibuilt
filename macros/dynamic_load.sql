{% macro dynamic_metadata_relation(identifier) -%}
  {{ return(var('metadata_database', 'IH_METADATA') ~ '.' ~ var('metadata_schema', 'PIPELINE_METADATA') ~ '.' ~ identifier) }}
{%- endmacro %}

{% macro dynamic_sql_literal(value) -%}
  {%- if value is none -%}
    {{ return('NULL') }}
  {%- else -%}
    {{ return("'" ~ (value | string | replace("'", "''")) ~ "'") }}
  {%- endif -%}
{%- endmacro %}

{% macro dynamic_csv_list(raw_value) -%}
  {%- set values = [] -%}
  {%- if raw_value is string and raw_value | trim != '' -%}
    {%- for item in raw_value.split(',') -%}
      {%- set cleaned = item | trim | upper -%}
      {%- if cleaned != '' -%}
        {%- do values.append(cleaned) -%}
      {%- endif -%}
    {%- endfor -%}
  {%- endif -%}
  {{ return(values) }}
{%- endmacro %}

{#
  Return the list of table-config dicts this dbt invocation should process.
  Either hydrated from var('tables_payload') JSON (when called by Airflow),
  or queried directly from TABLE_REGISTRY.
#}
{% macro get_dynamic_registry_rows() -%}
  {%- set payload_raw = var('tables_payload', '[]') -%}
  {%- if payload_raw is string and payload_raw | trim not in ['', '[]'] -%}
    {{ return(fromjson(payload_raw)) }}
  {%- endif -%}

  {#-- TABLES mode: accept a JSON array of {"schema","table"} dicts or
      "SCHEMA.TABLE" strings via var('table_names_json'). --#}
  {%- set table_tuples = [] -%}
  {%- set table_names_json = var('table_names_json', '[]') -%}
  {%- if table_names_json is string and table_names_json | trim not in ['', '[]'] -%}
    {%- set parsed_items = fromjson(table_names_json) -%}
    {%- for item in parsed_items -%}
      {%- if item is mapping -%}
        {%- set s = (item.get('schema') or '') | upper -%}
        {%- set t = (item.get('table')  or '') | upper -%}
      {%- else -%}
        {%- set token = (item | string | upper) -%}
        {%- set s = token.split('.')[0] if '.' in token else '' -%}
        {%- set t = token.split('.')[-1] if '.' in token else '' -%}
      {%- endif -%}
      {%- if s != '' and t != '' -%}
        {%- do table_tuples.append("(UPPER(" ~ dynamic_sql_literal(s) ~ "), UPPER(" ~ dynamic_sql_literal(t) ~ "))") -%}
      {%- endif -%}
    {%- endfor -%}
  {%- endif -%}

  {%- set registry_sql -%}
    SELECT
        source_schema,
        source_table,
        target_schema,
        target_table,
        load_type,
        incremental_column,
        target_incremental_column,
        primary_key,
        parallel_group,
        retry_count,
        mapping_mode
    FROM {{ dynamic_metadata_relation('TABLE_REGISTRY') }}
    WHERE active_flag = TRUE
      {% if var('run_mode', 'ALL') == 'SCHEMA' and var('schema_name', '') | trim != '' %}
      AND UPPER(source_schema) = UPPER({{ dynamic_sql_literal(var('schema_name')) }})
      {% endif %}
      {% if var('run_mode', 'ALL') == 'SINGLE_TABLE' and var('table_name', '') | trim != '' %}
      AND UPPER(source_table) = UPPER({{ dynamic_sql_literal(var('table_name')) }})
      {% endif %}
      {% if var('run_mode', 'ALL') == 'TABLES' and table_tuples | length > 0 %}
      AND (UPPER(source_schema), UPPER(source_table)) IN (
        {{ table_tuples | join(', ') }}
      )
      {% endif %}
      {% if var('run_mode', 'ALL') == 'FAILED_ONLY' %}
      AND EXISTS (
          SELECT 1
          FROM {{ dynamic_metadata_relation('FAILED_TABLE_QUEUE') }} q
          WHERE q.schema_name = source_schema
            AND q.table_name  = source_table
            AND q.status IN ('RETRY_PENDING', 'RETRYING')
            {% if var('failed_batch_id', var('batch_id', '')) | trim != '' %}
            AND q.batch_id = {{ dynamic_sql_literal(var('failed_batch_id', var('batch_id'))) }}
            {% endif %}
      )
      {% endif %}
    ORDER BY parallel_group, source_schema, source_table
  {%- endset -%}

  {%- set rows = [] -%}
  {%- if execute -%}
    {%- set result = run_query(registry_sql) -%}
    {%- for row in result.rows -%}
      {%- do rows.append({
          'source_schema':             row[0],
          'source_table':              row[1],
          'target_schema':             row[2],
          'target_table':              row[3],
          'load_type':                 row[4],
          'incremental_column':        row[5],
          'target_incremental_column': row[6],
          'primary_key':               row[7],
          'parallel_group':            row[8],
          'retry_count':               row[9],
          'mapping_mode':              row[10]
      }) -%}
    {%- endfor -%}
  {%- endif -%}
  {{ return(rows) }}
{%- endmacro %}


{#
  Orchestrate the load for a single table. Pipeline:
    1. Resolve source/target relations and columns.
    2. Fetch COLUMN_MAPPING rows; resolve effective mode.
    3. Run validator (raises on hard errors).
    4. Build ordered projection via resolve_column_projection.
    5. Emit the generated MERGE/INSERT/TRUNCATE + INSERT sequence wrapped in a
       Snowflake EXECUTE IMMEDIATE block with error capture.

  Key design decisions after the column-mapping rewrite:
    * target_incremental_column (registry) drives the MAX() scan on the target
      side; source-side predicate still uses the RZ column name.
    * NULL-fallback data types come from target/declared metadata, never a
      hardcoded VARCHAR.
    * COLUMN_LOAD_AUDIT captures per-column resolution for every run.
#}
{% macro execute_dynamic_load(table_cfg) -%}
  {%- set source_database           = var('rz_source_database') -%}
  {%- set target_database           = var('rcz_target_database', target.database) -%}
  {%- set batch_id                  = var('batch_id', invocation_id) -%}
  {%- set max_retry_count           = var('max_retry_count', 3) | int -%}

  {%- set source_schema             = table_cfg['source_schema'] | upper -%}
  {%- set source_table              = table_cfg['source_table']  | upper -%}
  {%- set target_schema             = table_cfg['target_schema'] | upper -%}
  {%- set target_table              = table_cfg['target_table']  | upper -%}
  {%- set load_type                 = (table_cfg.get('load_type') or 'FULL') | upper -%}
  {%- set src_incremental_column    = table_cfg.get('incremental_column') -%}
  {%- set tgt_incremental_column    = table_cfg.get('target_incremental_column') or src_incremental_column -%}
  {%- set primary_key               = table_cfg.get('primary_key') -%}
  {%- set registry_mapping_mode     = table_cfg.get('mapping_mode') or 'AUTO' -%}

  {%- set source_relation = adapter.get_relation(
      database=source_database, schema=source_schema, identifier=source_table
  ) -%}

  {%- if source_relation is none -%}
    {{ return("SELECT 'Skipped missing source relation " ~ source_schema ~ "." ~ source_table ~ "'") }}
  {%- endif -%}

  {%- set target_relation = adapter.get_relation(
      database=target_database, schema=target_schema, identifier=target_table
  ) -%}

  {%- set source_columns = adapter.get_columns_in_relation(source_relation) -%}
  {%- set target_columns = adapter.get_columns_in_relation(target_relation) if target_relation else [] -%}

  {%- set mapping_rows   = fetch_column_mapping_rows(source_schema, source_table) -%}
  {%- set effective_mode = resolve_mapping_mode(registry_mapping_mode, mapping_rows) -%}

  {#-- Hard-fail up front on any invalid mapping state. --#}
  {%- do validate_column_mapping_for_table(table_cfg) -%}

  {%- set column_specs = resolve_column_projection(
      source_columns, target_columns, mapping_rows,
      effective_mode, batch_id, source_schema, source_table
  ) -%}

  {%- set target_lookup = {} -%}
  {%- for col in target_columns -%}
    {%- do target_lookup.update({col.name | upper: col}) -%}
  {%- endfor -%}

  {#-- Build SQL fragments from the resolved specs. --#}
  {%- set insert_columns       = [] -%}
  {%- set select_columns       = [] -%}
  {%- set update_assignments   = [] -%}
  {%- set add_column_statements = [] -%}
  {%- set select_exprs         = [] -%}
  {%- set audit_values         = [] -%}

  {%- for spec in column_specs -%}
    {%- do insert_columns.append(adapter.quote(spec['name'])) -%}
    {%- do select_columns.append('src_stage.' ~ adapter.quote(spec['name'])) -%}
    {%- do update_assignments.append('tgt.' ~ adapter.quote(spec['name']) ~ ' = src_stage.' ~ adapter.quote(spec['name'])) -%}
    {%- do select_exprs.append(spec['expr'] ~ ' AS ' ~ adapter.quote(spec['name'])) -%}

    {%- if spec['name'] not in target_lookup -%}
      {%- do add_column_statements.append(
          'ALTER TABLE ' ~ target_database ~ '.' ~ target_schema ~ '.' ~ target_table ~
          ' ADD COLUMN IF NOT EXISTS ' ~ adapter.quote(spec['name']) ~ ' ' ~ spec['data_type']
      ) -%}
    {%- endif -%}

    {%- do audit_values.append(
        "(" ~
        dynamic_sql_literal(invocation_id ~ '__' ~ source_schema ~ '__' ~ source_table) ~ "," ~
        dynamic_sql_literal(batch_id) ~ "," ~
        dynamic_sql_literal(source_schema) ~ "," ~
        dynamic_sql_literal(source_table)  ~ "," ~
        dynamic_sql_literal(target_schema) ~ "," ~
        dynamic_sql_literal(target_table)  ~ "," ~
        dynamic_sql_literal(spec['name'])  ~ "," ~
        dynamic_sql_literal(spec['source_column']) ~ "," ~
        dynamic_sql_literal(spec['resolution_kind']) ~ "," ~
        dynamic_sql_literal(spec['data_type']) ~ "," ~
        dynamic_sql_literal(spec['expr']) ~ "," ~
        (spec['ordinal'] | string) ~ ",CURRENT_TIMESTAMP())"
    ) -%}
  {%- endfor -%}

  {%- set staged_select -%}
    SELECT
      {{ select_exprs | join(',\n      ') }}
    FROM {{ source_relation }} src
    WHERE 1 = 1
    {%- if load_type == 'INCREMENTAL'
          and src_incremental_column
          and target_relation is not none
          and (tgt_incremental_column | upper) in target_lookup %}
      AND src.{{ adapter.quote(src_incremental_column) }} >= COALESCE(
          (SELECT DATEADD(MILLISECOND, -1, MAX({{ adapter.quote(tgt_incremental_column) }}))
             FROM {{ target_database }}.{{ target_schema }}.{{ target_table }}),
          TO_TIMESTAMP_NTZ('1900-01-01 00:00:00')
      )
    {%- endif %}
  {%- endset -%}

  {%- set merge_keys = dynamic_csv_list(primary_key) -%}
  {%- if merge_keys | length == 0 and load_type == 'INCREMENTAL' and tgt_incremental_column %}
    {%- do merge_keys.append(tgt_incremental_column | upper) -%}
  {%- endif -%}

  {%- set merge_predicates = [] -%}
  {%- for merge_key in merge_keys -%}
    {%- do merge_predicates.append('tgt.' ~ adapter.quote(merge_key) ~ ' = src_stage.' ~ adapter.quote(merge_key)) -%}
  {%- endfor -%}

  {%- set run_id         = invocation_id ~ '__' ~ source_schema ~ '__' ~ source_table -%}
  {%- set temp_table     = target_table ~ '__STAGE_' ~ (invocation_id | replace('-', '_')) -%}
  {%- set execution_log  = dynamic_metadata_relation('EXECUTION_LOG') -%}
  {%- set failed_queue   = dynamic_metadata_relation('FAILED_TABLE_QUEUE') -%}
  {%- set registry_table = dynamic_metadata_relation('TABLE_REGISTRY') -%}
  {%- set audit_table    = dynamic_metadata_relation('COLUMN_LOAD_AUDIT') -%}

  EXECUTE IMMEDIATE $$
  DECLARE
    v_run_id         STRING        DEFAULT {{ dynamic_sql_literal(run_id) }};
    v_batch_id       STRING        DEFAULT {{ dynamic_sql_literal(batch_id) }};
    v_rows_loaded    NUMBER        DEFAULT 0;
    v_current_retry  NUMBER        DEFAULT 0;
    v_error_message  STRING        DEFAULT NULL;
    v_started_at     TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP();
  BEGIN
    SELECT COALESCE(MAX(retry_count), 0)
      INTO :v_current_retry
    FROM {{ execution_log }}
    WHERE batch_id    = :v_batch_id
      AND schema_name = {{ dynamic_sql_literal(source_schema) }}
      AND table_name  = {{ dynamic_sql_literal(source_table) }};

    INSERT INTO {{ execution_log }} (
        run_id, batch_id, schema_name, table_name, status,
        rows_loaded, start_time, end_time, duration_seconds,
        error_message, retry_count
    ) VALUES (
        :v_run_id, :v_batch_id,
        {{ dynamic_sql_literal(source_schema) }},
        {{ dynamic_sql_literal(source_table) }},
        'RUNNING', NULL, :v_started_at, NULL, NULL, NULL, :v_current_retry
    );

    UPDATE {{ registry_table }}
       SET last_status = 'RUNNING', updated_at = CURRENT_TIMESTAMP()
     WHERE source_schema = {{ dynamic_sql_literal(source_schema) }}
       AND source_table  = {{ dynamic_sql_literal(source_table) }};

    DELETE FROM {{ audit_table }} WHERE run_id = :v_run_id;

    INSERT INTO {{ audit_table }} (
        run_id, batch_id, source_schema, source_table,
        target_schema, target_table, target_column, source_column,
        resolution_kind, data_type, expression, ordinal, logged_at
    ) VALUES
      {{ audit_values | join(',\n      ') }};

    CREATE SCHEMA IF NOT EXISTS {{ target_database }}.{{ target_schema }};

    CREATE TABLE IF NOT EXISTS {{ target_database }}.{{ target_schema }}.{{ target_table }} AS
    {{ staged_select }}
    LIMIT 0;

    {% for stmt in add_column_statements %}
    {{ stmt }};
    {% endfor %}

    CREATE OR REPLACE TEMP TABLE {{ temp_table }} AS
    {{ staged_select }};

    SELECT COUNT(*) INTO :v_rows_loaded FROM {{ temp_table }};

    {% if load_type == 'FULL' %}
    TRUNCATE TABLE {{ target_database }}.{{ target_schema }}.{{ target_table }};

    INSERT INTO {{ target_database }}.{{ target_schema }}.{{ target_table }} (
        {{ insert_columns | join(', ') }}
    )
    SELECT
        {{ insert_columns | join(', ') }}
    FROM {{ temp_table }};
    {% elif merge_predicates | length > 0 %}
    MERGE INTO {{ target_database }}.{{ target_schema }}.{{ target_table }} tgt
    USING {{ temp_table }} src_stage
      ON {{ merge_predicates | join(' AND ') }}
    WHEN MATCHED THEN UPDATE SET
      {{ update_assignments | join(', ') }}
    WHEN NOT MATCHED THEN INSERT (
      {{ insert_columns | join(', ') }}
    ) VALUES (
      {{ select_columns | join(', ') }}
    );
    {% else %}
    INSERT INTO {{ target_database }}.{{ target_schema }}.{{ target_table }} (
        {{ insert_columns | join(', ') }}
    )
    SELECT
        {{ insert_columns | join(', ') }}
    FROM {{ temp_table }};
    {% endif %}

    UPDATE {{ execution_log }}
       SET status           = 'SUCCESS',
           rows_loaded      = :v_rows_loaded,
           end_time         = CURRENT_TIMESTAMP(),
           duration_seconds = DATEDIFF('millisecond', start_time, CURRENT_TIMESTAMP()) / 1000,
           error_message    = NULL,
           retry_count      = 0
     WHERE run_id   = :v_run_id
       AND status   = 'RUNNING'
       AND end_time IS NULL;

    MERGE INTO {{ failed_queue }} q
    USING (
      SELECT
          :v_batch_id AS batch_id,
          {{ dynamic_sql_literal(source_schema) }} AS schema_name,
          {{ dynamic_sql_literal(source_table) }}  AS table_name
    ) s
      ON  q.batch_id    = s.batch_id
     AND  q.schema_name = s.schema_name
     AND  q.table_name  = s.table_name
    WHEN MATCHED THEN UPDATE SET
       status         = 'RESOLVED',
       resolved_at    = CURRENT_TIMESTAMP(),
       failure_reason = NULL;

    UPDATE {{ registry_table }}
       SET last_status = 'SUCCESS',
           retry_count = 0,
           updated_at  = CURRENT_TIMESTAMP()
     WHERE source_schema = {{ dynamic_sql_literal(source_schema) }}
       AND source_table  = {{ dynamic_sql_literal(source_table) }};

  EXCEPTION
    WHEN OTHER THEN
      v_error_message := SQLERRM;

      UPDATE {{ execution_log }}
         SET status           = 'FAILED',
             rows_loaded      = 0,
             end_time         = CURRENT_TIMESTAMP(),
             duration_seconds = DATEDIFF('millisecond', start_time, CURRENT_TIMESTAMP()) / 1000,
             error_message    = :v_error_message,
             retry_count      = :v_current_retry + 1
       WHERE run_id   = :v_run_id
         AND status   = 'RUNNING'
         AND end_time IS NULL;

      MERGE INTO {{ failed_queue }} q
      USING (
        SELECT
            :v_batch_id AS batch_id,
            {{ dynamic_sql_literal(source_schema) }} AS schema_name,
            {{ dynamic_sql_literal(source_table) }}  AS table_name
      ) s
        ON  q.batch_id    = s.batch_id
       AND  q.schema_name = s.schema_name
       AND  q.table_name  = s.table_name
      WHEN MATCHED THEN UPDATE SET
         failure_reason = :v_error_message,
         retry_count    = q.retry_count + 1,
         status         = IFF(q.retry_count + 1 >= {{ max_retry_count }}, 'PERMANENT_FAILURE', 'RETRY_PENDING'),
         resolved_at    = NULL
      WHEN NOT MATCHED THEN INSERT (
        batch_id, schema_name, table_name, failure_reason,
        retry_count, status, created_at, resolved_at
      ) VALUES (
        :v_batch_id,
        {{ dynamic_sql_literal(source_schema) }},
        {{ dynamic_sql_literal(source_table) }},
        :v_error_message, 1,
        IFF(1 >= {{ max_retry_count }}, 'PERMANENT_FAILURE', 'RETRY_PENDING'),
        CURRENT_TIMESTAMP(), NULL
      );

      UPDATE {{ registry_table }}
         SET last_status = IFF(:v_current_retry + 1 >= {{ max_retry_count }}, 'PERMANENT_FAILURE', 'FAILED'),
             retry_count = :v_current_retry + 1,
             updated_at  = CURRENT_TIMESTAMP()
       WHERE source_schema = {{ dynamic_sql_literal(source_schema) }}
         AND source_table  = {{ dynamic_sql_literal(source_table) }};
  END;
  $$;
{%- endmacro %}
