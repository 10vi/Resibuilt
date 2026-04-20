{% macro sync_registry() %}
  {%- set source_database = var('rz_source_database') -%}
  {%- set metadata_database = var('metadata_database', 'IH_METADATA') -%}
  {%- set metadata_schema = var('metadata_schema', 'PIPELINE_METADATA') -%}
  {%- set registry_table = metadata_database ~ '.' ~ metadata_schema ~ '.TABLE_REGISTRY' -%}
  {%- set scope_mode = var('registry_scope_mode', 'ALL') | upper -%}
  {%- set scope_schema = var('registry_scope_schema', '') | upper -%}
  {%- set parallel_chunks = var('parallel_chunks', 10) | int -%}

  {%- set schema_filter -%}
    {%- if scope_mode == 'SCHEMA' and scope_schema != '' -%}
      AND UPPER(t.table_schema) = '{{ scope_schema }}'
    {%- endif -%}
  {%- endset -%}

  {%- set deactivate_scope_filter -%}
    {%- if scope_mode == 'SCHEMA' and scope_schema != '' -%}
      AND tgt.source_schema = '{{ scope_schema }}'
    {%- endif -%}
  {%- endset -%}

  {#
    Snowflake does NOT support correlated sub-queries that reference
    INFORMATION_SCHEMA views in the outer query, so the inferred columns
    are built with CTEs + LEFT JOIN and ranked via QUALIFY ROW_NUMBER().
  #}
  {%- set merge_sql -%}
    MERGE INTO {{ registry_table }} AS tgt
    USING (
      WITH src_tables AS (
        SELECT
          UPPER(t.table_schema) AS source_schema,
          UPPER(t.table_name)   AS source_table
        FROM {{ source_database }}.INFORMATION_SCHEMA.TABLES t
        WHERE t.table_type = 'BASE TABLE'
          AND UPPER(t.table_schema) <> 'INFORMATION_SCHEMA'
          {{ schema_filter }}
      ),
      incremental_candidates AS (
        SELECT
          UPPER(c.table_schema) AS source_schema,
          UPPER(c.table_name)   AS source_table,
          UPPER(c.column_name)  AS column_name,
          CASE UPPER(c.column_name)
            WHEN 'LAST_MODIFIED_AT' THEN 1
            WHEN 'UPDATED_AT'       THEN 2
            WHEN 'MODIFIED_AT'      THEN 3
            WHEN 'UPDATED_DT'       THEN 4
            WHEN 'LAST_UPDATE_DATE' THEN 5
            ELSE 99
          END AS priority
        FROM {{ source_database }}.INFORMATION_SCHEMA.COLUMNS c
        WHERE UPPER(c.column_name) IN (
          'LAST_MODIFIED_AT', 'UPDATED_AT', 'MODIFIED_AT', 'UPDATED_DT', 'LAST_UPDATE_DATE'
        )
      ),
      best_incremental AS (
        SELECT source_schema, source_table, column_name AS inferred_incremental_column
        FROM incremental_candidates
        QUALIFY ROW_NUMBER() OVER (
          PARTITION BY source_schema, source_table ORDER BY priority
        ) = 1
      )
      SELECT
        st.source_schema,
        st.source_table,
        st.source_schema AS target_schema,
        st.source_table  AS target_table,
        IFF(bi.inferred_incremental_column IS NOT NULL, 'INCREMENTAL', 'FULL') AS inferred_load_type,
        bi.inferred_incremental_column                                         AS inferred_incremental_column,
        ABS(MOD(HASH(st.source_schema || '.' || st.source_table), {{ parallel_chunks }}))
          AS inferred_parallel_group
      FROM src_tables st
      LEFT JOIN best_incremental bi
        ON bi.source_schema = st.source_schema
       AND bi.source_table  = st.source_table
    ) AS src
      ON tgt.source_schema = src.source_schema
     AND tgt.source_table  = src.source_table
    WHEN MATCHED THEN UPDATE SET
      tgt.target_schema             = src.target_schema,
      tgt.target_table              = src.target_table,
      tgt.load_type                 = COALESCE(tgt.load_type, src.inferred_load_type),
      tgt.incremental_column        = COALESCE(tgt.incremental_column, src.inferred_incremental_column),
      tgt.target_incremental_column = COALESCE(tgt.target_incremental_column, src.inferred_incremental_column),
      tgt.parallel_group            = COALESCE(tgt.parallel_group, src.inferred_parallel_group),
      tgt.mapping_mode              = COALESCE(tgt.mapping_mode, 'AUTO'),
      tgt.active_flag               = TRUE,
      tgt.updated_at                = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN INSERT (
      source_schema,
      source_table,
      target_schema,
      target_table,
      load_type,
      incremental_column,
      target_incremental_column,
      primary_key,
      mapping_mode,
      active_flag,
      parallel_group,
      last_status,
      retry_count,
      created_at,
      updated_at
    ) VALUES (
      src.source_schema,
      src.source_table,
      src.target_schema,
      src.target_table,
      src.inferred_load_type,
      src.inferred_incremental_column,
      src.inferred_incremental_column,
      NULL,
      'AUTO',
      TRUE,
      src.inferred_parallel_group,
      'PENDING',
      0,
      CURRENT_TIMESTAMP(),
      CURRENT_TIMESTAMP()
    );
  {%- endset -%}

  {#
    Deactivate registry rows whose source table no longer exists.
    Rewritten to avoid correlated NOT EXISTS against INFORMATION_SCHEMA.
  #}
  {%- set deactivate_sql -%}
    UPDATE {{ registry_table }} AS tgt
    SET active_flag = FALSE,
        updated_at  = CURRENT_TIMESTAMP()
    WHERE tgt.active_flag = TRUE
      AND (tgt.source_schema, tgt.source_table) NOT IN (
        SELECT UPPER(t.table_schema), UPPER(t.table_name)
        FROM {{ source_database }}.INFORMATION_SCHEMA.TABLES t
        WHERE t.table_type = 'BASE TABLE'
          AND UPPER(t.table_schema) <> 'INFORMATION_SCHEMA'
      )
      {{ deactivate_scope_filter }}
    ;
  {%- endset -%}

  {% if execute %}
    {% do log('Syncing TABLE_REGISTRY from ' ~ source_database ~ '.INFORMATION_SCHEMA.TABLES', info=True) %}
    {% do run_query(merge_sql) %}
    {% do run_query(deactivate_sql) %}
    {% do log('TABLE_REGISTRY sync complete.', info=True) %}
  {% endif %}

  {{ return('OK') }}
{% endmacro %}
