CREATE SCHEMA IF NOT EXISTS IH_METADATA.PIPELINE_METADATA;

-- One row per projected column per load. Explains why a target column has the
-- value it has: which source column/expression/default was used, or whether it
-- was NULL-padded. Invaluable for debugging rename/drift issues.
CREATE TABLE IF NOT EXISTS IH_METADATA.PIPELINE_METADATA.COLUMN_LOAD_AUDIT (
    run_id           VARCHAR(255) NOT NULL,
    batch_id         VARCHAR(255) NOT NULL,
    source_schema    VARCHAR(255) NOT NULL,
    source_table     VARCHAR(255) NOT NULL,
    target_schema    VARCHAR(255) NOT NULL,
    target_table     VARCHAR(255) NOT NULL,
    target_column    VARCHAR(255) NOT NULL,
    source_column    VARCHAR(255),
    resolution_kind  VARCHAR(50)  NOT NULL,
    data_type        VARCHAR(255),
    expression       VARCHAR(10000),
    ordinal          NUMBER(10,0) NOT NULL,
    logged_at        TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    CONSTRAINT CHK_COLUMN_LOAD_AUDIT_KIND
        CHECK (UPPER(resolution_kind) IN (
            'MAPPED_EXPRESSION',
            'MAPPED_DIRECT',
            'MAPPED_DEFAULT',
            'PASSTHROUGH',
            'AUTO_NULL',
            'TECHNICAL'
        ))
);

CREATE INDEX IF NOT EXISTS IDX_COLUMN_LOAD_AUDIT_RUN
    ON IH_METADATA.PIPELINE_METADATA.COLUMN_LOAD_AUDIT (run_id);

CREATE INDEX IF NOT EXISTS IDX_COLUMN_LOAD_AUDIT_TABLE
    ON IH_METADATA.PIPELINE_METADATA.COLUMN_LOAD_AUDIT (source_schema, source_table);
