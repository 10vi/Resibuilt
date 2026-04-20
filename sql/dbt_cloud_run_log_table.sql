CREATE SCHEMA IF NOT EXISTS IH_METADATA.PIPELINE_METADATA;

-- Tracks every dbt Cloud run triggered by the RZ -> RCZ DAG. One row per
-- Airflow task execution. Correlates Airflow batch_id with dbt Cloud run_id,
-- job_id, and UI href so failures can be traced end-to-end without leaving
-- Snowflake.
CREATE TABLE IF NOT EXISTS IH_METADATA.PIPELINE_METADATA.BATCH_DBT_CLOUD_RUN_LOG (
    batch_id            VARCHAR(255) NOT NULL,
    airflow_dag_id      VARCHAR(255) NOT NULL,
    airflow_task_id     VARCHAR(255) NOT NULL,
    airflow_map_index   NUMBER(10,0),
    chunk_id            NUMBER(10,0),
    dbt_cloud_account_id NUMBER(38,0),
    dbt_cloud_job_id    NUMBER(38,0) NOT NULL,
    dbt_cloud_run_id    NUMBER(38,0) NOT NULL,
    dbt_cloud_run_href  VARCHAR(1000),
    status              VARCHAR(50),
    trigger_reason      VARCHAR(1000),
    steps_override      VARCHAR(16000),
    started_at          TIMESTAMP_NTZ,
    ended_at            TIMESTAMP_NTZ,
    logged_at           TIMESTAMP_NTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
    CONSTRAINT PK_BATCH_DBT_CLOUD_RUN_LOG
        PRIMARY KEY (batch_id, airflow_task_id, COALESCE(airflow_map_index, -1))
);

CREATE INDEX IF NOT EXISTS IDX_BATCH_DBT_CLOUD_RUN_LOG_BATCH
    ON IH_METADATA.PIPELINE_METADATA.BATCH_DBT_CLOUD_RUN_LOG (batch_id);

CREATE INDEX IF NOT EXISTS IDX_BATCH_DBT_CLOUD_RUN_LOG_RUN
    ON IH_METADATA.PIPELINE_METADATA.BATCH_DBT_CLOUD_RUN_LOG (dbt_cloud_run_id);
