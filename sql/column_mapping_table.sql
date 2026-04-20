CREATE SCHEMA IF NOT EXISTS IH_METADATA.PIPELINE_METADATA;

CREATE TABLE IF NOT EXISTS IH_METADATA.PIPELINE_METADATA.COLUMN_MAPPING (
    source_schema             VARCHAR(255) NOT NULL,
    source_table              VARCHAR(255) NOT NULL,
    source_column             VARCHAR(255),
    target_column             VARCHAR(255) NOT NULL,
    target_data_type          VARCHAR(255),
    transformation_expression VARCHAR(10000),
    default_value             VARCHAR(1000),
    ordinal                   NUMBER(10,0) NOT NULL DEFAULT 1000,
    description               VARCHAR(2000),
    is_active                 BOOLEAN NOT NULL DEFAULT TRUE,
    created_at                TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    updated_at                TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    CONSTRAINT PK_COLUMN_MAPPING
        PRIMARY KEY (source_schema, source_table, target_column),
    CONSTRAINT CHK_COLUMN_MAPPING_RESOLUTION
        CHECK (
            source_column IS NOT NULL
         OR (transformation_expression IS NOT NULL AND transformation_expression <> '')
         OR (default_value IS NOT NULL AND default_value <> '')
        )
);

-- Additive migration for pre-existing deployments: add new columns if missing.
ALTER TABLE IH_METADATA.PIPELINE_METADATA.COLUMN_MAPPING
    ADD COLUMN IF NOT EXISTS target_data_type VARCHAR(255);

ALTER TABLE IH_METADATA.PIPELINE_METADATA.COLUMN_MAPPING
    ADD COLUMN IF NOT EXISTS ordinal NUMBER(10,0) NOT NULL DEFAULT 1000;

ALTER TABLE IH_METADATA.PIPELINE_METADATA.COLUMN_MAPPING
    ADD COLUMN IF NOT EXISTS description VARCHAR(2000);

ALTER TABLE IH_METADATA.PIPELINE_METADATA.COLUMN_MAPPING
    ALTER COLUMN transformation_expression SET DATA TYPE VARCHAR(10000);
