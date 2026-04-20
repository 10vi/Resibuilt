{#
  MERGE the dbt-seed-managed COLUMN_MAPPING_SEED into the authoritative
  COLUMN_MAPPING table. Runs as a post-hook after `dbt seed` and is safe to
  invoke standalone via `dbt run-operation promote_column_mapping_seed`.

  Keeps manual COLUMN_MAPPING rows (e.g. produced by bootstrap_column_mapping)
  intact -- only rows present in the seed are touched.
#}
{% macro promote_column_mapping_seed() %}
  {%- set metadata_db     = var('metadata_database', 'IH_METADATA') -%}
  {%- set metadata_schema = var('metadata_schema',   'PIPELINE_METADATA') -%}
  {%- set target          = metadata_db ~ '.' ~ metadata_schema ~ '.COLUMN_MAPPING' -%}
  {%- set seed            = metadata_db ~ '.' ~ metadata_schema ~ '.COLUMN_MAPPING_SEED' -%}

  MERGE INTO {{ target }} AS tgt
  USING (
      SELECT
          UPPER(source_schema)              AS source_schema,
          UPPER(source_table)               AS source_table,
          NULLIF(UPPER(source_column), '')  AS source_column,
          UPPER(target_column)              AS target_column,
          target_data_type,
          transformation_expression,
          default_value,
          COALESCE(ordinal, 1000)           AS ordinal,
          description,
          COALESCE(is_active, TRUE)         AS is_active
      FROM {{ seed }}
  ) AS src
    ON  tgt.source_schema = src.source_schema
   AND  tgt.source_table  = src.source_table
   AND  tgt.target_column = src.target_column
  WHEN MATCHED THEN UPDATE SET
      tgt.source_column             = src.source_column,
      tgt.target_data_type          = src.target_data_type,
      tgt.transformation_expression = src.transformation_expression,
      tgt.default_value             = src.default_value,
      tgt.ordinal                   = src.ordinal,
      tgt.description               = src.description,
      tgt.is_active                 = src.is_active,
      tgt.updated_at                = CURRENT_TIMESTAMP()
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
{% endmacro %}
