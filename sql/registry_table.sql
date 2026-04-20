CREATE SCHEMA IF NOT EXISTS IH_METADATA.PIPELINE_METADATA;

CREATE TABLE IF NOT EXISTS IH_METADATA.PIPELINE_METADATA.TABLE_REGISTRY (
    source_schema              VARCHAR(255) NOT NULL,
    source_table               VARCHAR(255) NOT NULL,
    target_schema              VARCHAR(255) NOT NULL,
    target_table               VARCHAR(255) NOT NULL,
    load_type                  VARCHAR(50)  NOT NULL DEFAULT 'FULL',
    incremental_column         VARCHAR(255),
    target_incremental_column  VARCHAR(255),
    primary_key                VARCHAR(1000),
    mapping_mode               VARCHAR(20)  NOT NULL DEFAULT 'AUTO',
    active_flag                BOOLEAN      NOT NULL DEFAULT TRUE,
    parallel_group             NUMBER(10,0) NOT NULL DEFAULT 0,
    last_status                VARCHAR(50)  DEFAULT 'PENDING',
    retry_count                NUMBER(10,0) NOT NULL DEFAULT 0,
    created_at                 TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    updated_at                 TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    CONSTRAINT PK_TABLE_REGISTRY PRIMARY KEY (source_schema, source_table),
    CONSTRAINT CHK_TABLE_REGISTRY_LOAD_TYPE
        CHECK (UPPER(load_type) IN ('FULL', 'INCREMENTAL')),
    CONSTRAINT CHK_TABLE_REGISTRY_LAST_STATUS
        CHECK (UPPER(last_status) IN ('PENDING', 'RUNNING', 'SUCCESS', 'FAILED', 'PERMANENT_FAILURE')),
    CONSTRAINT CHK_TABLE_REGISTRY_MAPPING_MODE
        CHECK (UPPER(mapping_mode) IN ('AUTO', 'EXPLICIT', 'HYBRID'))
);

-- Additive migration for pre-existing deployments.
ALTER TABLE IH_METADATA.PIPELINE_METADATA.TABLE_REGISTRY
    ADD COLUMN IF NOT EXISTS target_incremental_column VARCHAR(255);

ALTER TABLE IH_METADATA.PIPELINE_METADATA.TABLE_REGISTRY
    ADD COLUMN IF NOT EXISTS mapping_mode VARCHAR(20) NOT NULL DEFAULT 'AUTO';
