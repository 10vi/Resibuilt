import json
import logging
import os
import uuid
from collections import defaultdict
from datetime import datetime, timedelta
from typing import Any

from airflow import DAG
from airflow.decorators import task
from airflow.exceptions import AirflowException
from airflow.models.param import Param
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import get_current_context
from airflow.providers.dbt.cloud.hooks.dbt import DbtCloudHook
from airflow.providers.dbt.cloud.operators.dbt import DbtCloudRunJobOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.utils.trigger_rule import TriggerRule


LOGGER = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Snowflake / metadata configuration
# ---------------------------------------------------------------------------
SNOWFLAKE_CONN_ID = os.environ.get("SNOWFLAKE_CONN_ID", "snowflake_default")
METADATA_DATABASE = os.environ.get("PIPELINE_METADATA_DATABASE", "IH_METADATA")
METADATA_SCHEMA = os.environ.get("PIPELINE_METADATA_SCHEMA", "PIPELINE_METADATA")
RZ_SOURCE_DATABASE = os.environ.get("RZ_SOURCE_DATABASE", "RZ")
RCZ_TARGET_DATABASE = os.environ.get("RCZ_TARGET_DATABASE", "RCZ")
MAX_TABLE_RETRY_COUNT = int(os.environ.get("MAX_TABLE_RETRY_COUNT", "3"))
DEFAULT_PARALLEL_CHUNKS = int(os.environ.get("DEFAULT_PARALLEL_CHUNKS", "10"))

# ---------------------------------------------------------------------------
# Schedule
#
# Empty or "None" keeps the DAG manual-only (legacy behavior). Set to a cron
# expression (e.g. "0 2 * * *") to enable auto-scheduled runs. Scheduled
# invocations use the DAG param defaults, i.e. mode=ALL, so one daily run
# sweeps every active table in TABLE_REGISTRY.
# ---------------------------------------------------------------------------
_RAW_SCHEDULE = os.environ.get("RZ_RCZ_SCHEDULE_INTERVAL", "").strip()
SCHEDULE_INTERVAL: str | None = (
    None if _RAW_SCHEDULE.lower() in {"", "none", "null"} else _RAW_SCHEDULE
)

# ---------------------------------------------------------------------------
# dbt Cloud configuration
#
# Every dbt invocation in this DAG is delegated to a single "framework" job in
# dbt Cloud. The job's own steps are irrelevant because every task overrides
# them via `steps_override`. This keeps job sprawl to zero while still giving
# us dbt Cloud's artifact storage, logs, and RBAC.
#
# Required Airflow connection: DBT_CLOUD_CONN_ID (type "dbt Cloud").
# Required env vars: DBT_CLOUD_ACCOUNT_ID, DBT_CLOUD_JOB_ID.
# ---------------------------------------------------------------------------
DBT_CLOUD_CONN_ID = os.environ.get("DBT_CLOUD_CONN_ID", "dbt_cloud_default")
DBT_CLOUD_ACCOUNT_ID = int(os.environ["DBT_CLOUD_ACCOUNT_ID"]) if os.environ.get("DBT_CLOUD_ACCOUNT_ID") else None
DBT_CLOUD_JOB_ID = int(os.environ["DBT_CLOUD_JOB_ID"]) if os.environ.get("DBT_CLOUD_JOB_ID") else None
DBT_CLOUD_CHECK_INTERVAL = int(os.environ.get("DBT_CLOUD_CHECK_INTERVAL", "30"))
DBT_CLOUD_RUN_TIMEOUT_SECONDS = int(os.environ.get("DBT_CLOUD_RUN_TIMEOUT_SECONDS", "7200"))
DBT_TARGET_NAME_OVERRIDE = os.environ.get("DBT_TARGET", "prod")


if DBT_CLOUD_JOB_ID is None:
    # Surface a clear error at DAG parse time rather than runtime so the
    # scheduler log tells the operator exactly what is missing.
    raise AirflowException(
        "DBT_CLOUD_JOB_ID environment variable is required. "
        "Set it to the numeric dbt Cloud job id this DAG should trigger."
    )


default_args = {
    "owner": "data-platform",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
}


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def _get_snowflake_hook() -> SnowflakeHook:
    return SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)


def _metadata_table(name: str) -> str:
    return f"{METADATA_DATABASE}.{METADATA_SCHEMA}.{name}"


def _dbt_vars_arg(extra: dict[str, Any]) -> str:
    """Serialize a dict into a shell-safe ``--vars '<json>'`` argument.

    dbt Cloud executes each step in its own shell, so JSON values are wrapped
    in single quotes. Any single quote inside the JSON is escaped by closing
    and reopening the quoted string -- standard POSIX sh pattern.
    """
    base_vars: dict[str, Any] = {
        "rz_source_database": RZ_SOURCE_DATABASE,
        "rcz_target_database": RCZ_TARGET_DATABASE,
        "metadata_database": METADATA_DATABASE,
        "metadata_schema": METADATA_SCHEMA,
        "max_retry_count": MAX_TABLE_RETRY_COUNT,
    }
    base_vars.update(extra)
    payload = json.dumps(base_vars, separators=(",", ":"))
    safe = payload.replace("'", "'\\''")
    return f"--vars '{safe}'"


def _trigger_reason(batch_id: str, label: str) -> str:
    return f"airflow:rz_to_rcz_dynamic_load:{batch_id}:{label}"


def _parse_table_names(raw: Any) -> list[tuple[str, str]]:
    """Normalize the ``table_names`` param into a list of (schema, table) tuples.

    Accepts:
      - ``None`` / empty -> []
      - ``list[str]`` where each string is ``"SCHEMA.TABLE"``
      - a single comma-separated string, e.g. ``"SALES.ORDERS, SALES.CUSTOMERS"``
      - ``list[dict]`` with ``schema`` + ``table`` keys (convenience for JSON)
    """
    if raw is None or raw == "":
        return []

    items: list[Any]
    if isinstance(raw, str):
        items = [part.strip() for part in raw.split(",") if part.strip()]
    elif isinstance(raw, list):
        items = raw
    else:
        raise AirflowException(f"Unsupported table_names value: {raw!r}")

    parsed: list[tuple[str, str]] = []
    for item in items:
        if isinstance(item, dict):
            schema = (item.get("schema") or "").strip().upper()
            table = (item.get("table") or "").strip().upper()
        elif isinstance(item, str):
            token = item.strip().upper()
            if "." not in token:
                raise AirflowException(
                    f"table_names entry '{item}' must be in 'SCHEMA.TABLE' format."
                )
            schema, _, table = token.partition(".")
        else:
            raise AirflowException(f"Unsupported table_names entry: {item!r}")

        if not schema or not table:
            raise AirflowException(
                f"table_names entry '{item}' must include both schema and table."
            )
        parsed.append((schema, table))
    return parsed


# ---------------------------------------------------------------------------
# DAG
# ---------------------------------------------------------------------------
DAG_DOC_MD = """
# RZ -> RCZ Dynamic Load

Single DAG that supports four invocation patterns, all driven by params.

## 1. Auto-scheduled (daily sweep of every active registry row)

Set `RZ_RCZ_SCHEDULE_INTERVAL=0 2 * * *` (or any cron) on the scheduler. Runs
triggered by the scheduler use param defaults:

```
mode=ALL, validate_column_mappings=True, skip_sync_registry=False
```

## 2. Specific tables (one or many)

Trigger manually with config:

```json
{
  "mode": "TABLES",
  "table_names": ["SALES.ORDERS", "SALES.CUSTOMERS"],
  "skip_sync_registry": true
}
```

Alternative CSV form: `"table_names": "SALES.ORDERS, SALES.CUSTOMERS"`.
Single-table invocations can also use the legacy `SINGLE_TABLE` mode with
`table_name` + (optional) `schema_name`.

## 3. Failed-only retry

Retries tables sitting in `FAILED_TABLE_QUEUE` with status
`RETRY_PENDING` / `RETRYING`. Pin to a specific failing batch via `batch_id`:

```json
{"mode": "FAILED_ONLY", "batch_id": "rz_rcz_20260420T020000_abc12345"}
```

Omit `batch_id` to retry every pending failure across all batches.

## 4. Full manual (ad-hoc reloads)

```json
{"mode": "ALL", "parallel_chunks": 20}
```

## Useful params

- `validate_column_mappings` (bool, default True): skip the column-mapping
  validation for time-sensitive reruns.
- `skip_sync_registry` (bool, default False): skip the `sync_registry`
  run-operation; safe when you know the registry is already up to date.
- `parallel_chunks` (int): cap concurrent dbt Cloud runs.
- `dbt_cloud_job_id_override` (int): fire at a non-default dbt Cloud job for
  a one-off (e.g. a staging job for debugging).
"""


with DAG(
    dag_id="rz_to_rcz_dynamic_load",
    description=(
        "Metadata-driven RZ -> RCZ framework. Airflow orchestrates; every dbt "
        "invocation is dispatched to a single dbt Cloud job via steps_override."
    ),
    doc_md=DAG_DOC_MD,
    start_date=datetime(2026, 4, 16),
    schedule_interval=SCHEDULE_INTERVAL,
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["rz", "rcz", "dbt-cloud", "snowflake", "metadata-driven"],
    params={
        "mode": Param(
            "ALL",
            enum=["ALL", "FAILED_ONLY", "SINGLE_TABLE", "TABLES", "SCHEMA"],
            description=(
                "ALL = sweep every active registry row (default for scheduled runs). "
                "TABLES = load an explicit list via table_names. "
                "SINGLE_TABLE = legacy one-table path via table_name. "
                "SCHEMA = every active table under schema_name. "
                "FAILED_ONLY = retry rows in FAILED_TABLE_QUEUE."
            ),
        ),
        "table_name": Param(
            None, type=["null", "string"],
            description="Used only when mode=SINGLE_TABLE.",
        ),
        "table_names": Param(
            None, type=["null", "array", "string"],
            description=(
                "Used only when mode=TABLES. Accepts list of 'SCHEMA.TABLE' "
                "strings, a comma-separated string, or list of {schema, table} "
                "dicts."
            ),
        ),
        "schema_name": Param(
            None, type=["null", "string"],
            description="Used only when mode=SCHEMA.",
        ),
        "batch_id": Param(
            None, type=["null", "string"],
            description=(
                "Auto-generated if omitted. When mode=FAILED_ONLY, pins the "
                "retry to a specific failing batch."
            ),
        ),
        "parallel_chunks": Param(
            DEFAULT_PARALLEL_CHUNKS, type="integer", minimum=1,
            description="Max concurrent dbt Cloud runs.",
        ),
        "skip_sync_registry": Param(
            False, type="boolean",
            description=(
                "Skip the sync_registry run-operation. Safe when the registry "
                "is already current (e.g. follow-up FAILED_ONLY / TABLES runs)."
            ),
        ),
        "validate_column_mappings": Param(
            True, type="boolean",
            description="Run validate_all_column_mappings before loading.",
        ),
        "dbt_cloud_job_id_override": Param(
            None, type=["null", "integer"],
            description="Override DBT_CLOUD_JOB_ID for this run only.",
        ),
    },
) as dag:
    start = EmptyOperator(task_id="start")

    # -----------------------------------------------------------------------
    # Resolve runtime config (batch_id, mode, etc.)
    # -----------------------------------------------------------------------
    @task
    def resolve_runtime_config() -> dict[str, Any]:
        params = get_current_context()["params"]
        mode = (params.get("mode") or "ALL").upper()
        table_name = (params.get("table_name") or "").upper()
        schema_name = (params.get("schema_name") or "").upper()
        input_batch_id = params.get("batch_id") or ""
        batch_id = (
            input_batch_id
            or f"rz_rcz_{datetime.utcnow().strftime('%Y%m%dT%H%M%S')}_{uuid.uuid4().hex[:8]}"
        )
        parallel_chunks = int(params.get("parallel_chunks") or DEFAULT_PARALLEL_CHUNKS)
        job_id_override = params.get("dbt_cloud_job_id_override")

        table_names = _parse_table_names(params.get("table_names"))

        if mode == "SINGLE_TABLE" and not table_name:
            raise AirflowException("`table_name` is required when mode=SINGLE_TABLE.")
        if mode == "TABLES" and not table_names:
            raise AirflowException(
                "`table_names` (list of 'SCHEMA.TABLE') is required when mode=TABLES."
            )
        if mode == "SCHEMA" and not schema_name:
            raise AirflowException("`schema_name` is required when mode=SCHEMA.")

        config = {
            "mode": mode,
            "table_name": table_name,
            "table_names": [
                {"schema": s, "table": t} for s, t in table_names
            ],
            "schema_name": schema_name,
            "batch_id": batch_id,
            "failed_batch_id": input_batch_id,
            "parallel_chunks": parallel_chunks,
            "skip_sync_registry": bool(params.get("skip_sync_registry", False)),
            "validate_column_mappings": bool(params.get("validate_column_mappings", True)),
            "dbt_cloud_job_id": int(job_id_override) if job_id_override else DBT_CLOUD_JOB_ID,
            "is_scheduled_run": get_current_context()["dag_run"].run_type == "scheduled",
        }
        LOGGER.info("Resolved runtime config: %s", config)
        return config

    # -----------------------------------------------------------------------
    # Task builders for dbt Cloud invocations.
    #
    # `steps_override` is rendered at task-execute time through Jinja (Airflow
    # templates list[str] fields), so we inject batch_id / scope args via
    # templated strings sourced from resolve_runtime_config's XCom.
    # -----------------------------------------------------------------------
    SYNC_REGISTRY_VARS = {
        "parallel_chunks": DEFAULT_PARALLEL_CHUNKS,
        "registry_scope_mode": "ALL",
        "registry_scope_schema": "",
    }

    @task.branch(task_id="should_sync_registry")
    def should_sync_registry() -> str:
        """Skip the registry sync when the operator explicitly asked for it.

        Scheduled runs always sync (registry freshness matters). Manual
        ad-hoc runs (FAILED_ONLY, TABLES, SINGLE_TABLE) can short-circuit
        the scan to save ~a minute on the hot path.
        """
        params = get_current_context()["params"]
        skip = bool(params.get("skip_sync_registry", False))
        return "skip_sync_registry" if skip else "sync_registry"

    # When scope is SCHEMA, pass it to the registry sync so we only refresh
    # the relevant partition of the registry. For TABLES / SINGLE_TABLE /
    # FAILED_ONLY / ALL, sync_registry operates over ALL schemas.
    sync_registry = DbtCloudRunJobOperator(
        task_id="sync_registry",
        dbt_cloud_conn_id=DBT_CLOUD_CONN_ID,
        account_id=DBT_CLOUD_ACCOUNT_ID,
        job_id="{{ ti.xcom_pull(task_ids='resolve_runtime_config')['dbt_cloud_job_id'] }}",
        trigger_reason=(
            "airflow:rz_to_rcz_dynamic_load:"
            "{{ ti.xcom_pull(task_ids='resolve_runtime_config')['batch_id'] }}:sync_registry"
        ),
        steps_override=[
            "dbt run-operation sync_registry "
            f"--target {DBT_TARGET_NAME_OVERRIDE} "
            + _dbt_vars_arg(
                {
                    "parallel_chunks": DEFAULT_PARALLEL_CHUNKS,
                    "registry_scope_mode": (
                        "{% set cfg = ti.xcom_pull(task_ids='resolve_runtime_config') %}"
                        "{{ 'SCHEMA' if cfg['mode'] == 'SCHEMA' else 'ALL' }}"
                    ),
                    "registry_scope_schema": (
                        "{{ ti.xcom_pull(task_ids='resolve_runtime_config')['schema_name'] or '' }}"
                    ),
                    "batch_id": "{{ ti.xcom_pull(task_ids='resolve_runtime_config')['batch_id'] }}",
                }
            )
        ],
        wait_for_termination=True,
        check_interval=DBT_CLOUD_CHECK_INTERVAL,
        timeout=DBT_CLOUD_RUN_TIMEOUT_SECONDS,
        retry_from_failure=False,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    skip_sync_registry = EmptyOperator(task_id="skip_sync_registry")
    sync_registry_gate = EmptyOperator(
        task_id="sync_registry_gate",
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # -----------------------------------------------------------------------
    # Column-mapping validation (gated by param)
    # -----------------------------------------------------------------------
    @task.branch(task_id="should_validate_mappings")
    def should_validate_mappings() -> str:
        params = get_current_context()["params"]
        if bool(params.get("validate_column_mappings", True)):
            return "validate_column_mappings"
        return "skip_validate_column_mappings"

    validate_column_mappings = DbtCloudRunJobOperator(
        task_id="validate_column_mappings",
        dbt_cloud_conn_id=DBT_CLOUD_CONN_ID,
        account_id=DBT_CLOUD_ACCOUNT_ID,
        job_id="{{ ti.xcom_pull(task_ids='resolve_runtime_config')['dbt_cloud_job_id'] }}",
        trigger_reason=(
            "airflow:rz_to_rcz_dynamic_load:"
            "{{ ti.xcom_pull(task_ids='resolve_runtime_config')['batch_id'] }}:validate"
        ),
        steps_override=[
            "dbt run-operation validate_all_column_mappings "
            f"--target {DBT_TARGET_NAME_OVERRIDE} "
            + _dbt_vars_arg(
                {
                    "run_mode": "{{ ti.xcom_pull(task_ids='resolve_runtime_config')['mode'] }}",
                    "schema_name": "{{ ti.xcom_pull(task_ids='resolve_runtime_config')['schema_name'] }}",
                    "table_name": "{{ ti.xcom_pull(task_ids='resolve_runtime_config')['table_name'] }}",
                    "table_names_json": (
                        "{{ ti.xcom_pull(task_ids='resolve_runtime_config')['table_names'] | tojson }}"
                    ),
                    "batch_id": "{{ ti.xcom_pull(task_ids='resolve_runtime_config')['batch_id'] }}",
                    "failed_batch_id": (
                        "{{ ti.xcom_pull(task_ids='resolve_runtime_config')['failed_batch_id'] }}"
                    ),
                }
            )
        ],
        wait_for_termination=True,
        check_interval=DBT_CLOUD_CHECK_INTERVAL,
        timeout=DBT_CLOUD_RUN_TIMEOUT_SECONDS,
        retry_from_failure=False,
        retries=0,
    )

    skip_validate_column_mappings = EmptyOperator(task_id="skip_validate_column_mappings")
    validation_gate = EmptyOperator(
        task_id="validation_gate",
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    # -----------------------------------------------------------------------
    # Fetch scope and build one dbt Cloud invocation per chunk
    # -----------------------------------------------------------------------
    @task
    def fetch_work_items(runtime_config: dict[str, Any]) -> list[dict[str, Any]]:
        hook = _get_snowflake_hook()
        mode = runtime_config["mode"]
        binds: dict[str, Any] = {
            "schema_name": runtime_config["schema_name"],
            "table_name": runtime_config["table_name"],
            "failed_batch_id": runtime_config["failed_batch_id"],
        }

        where_clause = ["r.active_flag = TRUE"]
        if mode == "SINGLE_TABLE":
            where_clause.append("UPPER(r.source_table) = %(table_name)s")
        elif mode == "SCHEMA":
            where_clause.append("UPPER(r.source_schema) = %(schema_name)s")
        elif mode == "TABLES":
            pairs = runtime_config.get("table_names") or []
            if not pairs:
                raise AirflowException("mode=TABLES with empty table_names list.")
            # Build positional binds for (schema, table) IN clause.
            tuple_placeholders: list[str] = []
            for idx, pair in enumerate(pairs):
                schema_key = f"tbl_schema_{idx}"
                table_key = f"tbl_name_{idx}"
                binds[schema_key] = pair["schema"].upper()
                binds[table_key] = pair["table"].upper()
                tuple_placeholders.append(f"(%({schema_key})s, %({table_key})s)")
            where_clause.append(
                "(UPPER(r.source_schema), UPPER(r.source_table)) IN ("
                + ", ".join(tuple_placeholders)
                + ")"
            )
        elif mode == "FAILED_ONLY":
            where_clause.append(
                f"""EXISTS (
                    SELECT 1
                    FROM {_metadata_table('FAILED_TABLE_QUEUE')} fq
                    WHERE fq.schema_name = r.source_schema
                      AND fq.table_name = r.source_table
                      AND fq.status IN ('RETRY_PENDING', 'RETRYING')
                      AND (%(failed_batch_id)s = '' OR fq.batch_id = %(failed_batch_id)s)
                )"""
            )

        query = f"""
            SELECT
                r.source_schema,
                r.source_table,
                r.target_schema,
                r.target_table,
                r.load_type,
                r.incremental_column,
                r.target_incremental_column,
                r.primary_key,
                COALESCE(r.parallel_group, 0) AS parallel_group,
                COALESCE(r.retry_count, 0)    AS retry_count,
                COALESCE(r.mapping_mode, 'AUTO') AS mapping_mode
            FROM {_metadata_table('TABLE_REGISTRY')} r
            WHERE {' AND '.join(where_clause)}
            ORDER BY parallel_group, source_schema, source_table
        """

        records = hook.get_records(sql=query, parameters=binds)
        work_items = [
            {
                "source_schema": row[0],
                "source_table": row[1],
                "target_schema": row[2],
                "target_table": row[3],
                "load_type": row[4],
                "incremental_column": row[5],
                "target_incremental_column": row[6],
                "primary_key": row[7],
                "parallel_group": row[8],
                "retry_count": row[9],
                "mapping_mode": row[10],
            }
            for row in records
        ]

        # In TABLES mode, surface anything the user asked for that is not in
        # the registry. Otherwise the run would silently skip those tables.
        if mode == "TABLES":
            requested = {
                (p["schema"].upper(), p["table"].upper())
                for p in runtime_config.get("table_names") or []
            }
            fetched = {(w["source_schema"], w["source_table"]) for w in work_items}
            missing = sorted(requested - fetched)
            if missing:
                raise AirflowException(
                    "table_names entries not found in active TABLE_REGISTRY: "
                    + ", ".join(f"{s}.{t}" for s, t in missing)
                )

        if not work_items:
            # Scheduled runs with an empty scope are a no-op, not a failure.
            # Manual targeted runs should fail loudly so the operator notices.
            if runtime_config.get("is_scheduled_run") or mode == "FAILED_ONLY":
                LOGGER.warning("No tables matched runtime config %s", runtime_config)
            else:
                raise AirflowException(
                    f"No tables matched mode={mode}. Check TABLE_REGISTRY / params."
                )
        else:
            LOGGER.info(
                "Fetched %s work items for batch %s (mode=%s)",
                len(work_items),
                runtime_config["batch_id"],
                mode,
            )
        return work_items

    @task
    def prepare_chunk_invocations(
        runtime_config: dict[str, Any], work_items: list[dict[str, Any]]
    ) -> list[dict[str, Any]]:
        """Return one `.expand_kwargs` entry per chunk for DbtCloudRunJobOperator."""
        if not work_items:
            return []

        requested_chunks = max(int(runtime_config["parallel_chunks"]), 1)
        effective_chunks = min(requested_chunks, len(work_items))
        grouped_items: dict[int, list[dict[str, Any]]] = defaultdict(list)

        for index, item in enumerate(work_items):
            base_group = int(item.get("parallel_group") or 0)
            chunk_id = (base_group + index) % effective_chunks
            grouped_items[chunk_id].append(item)

        invocations: list[dict[str, Any]] = []
        for chunk_id in sorted(grouped_items):
            tables_payload = json.dumps(grouped_items[chunk_id])
            vars_arg = _dbt_vars_arg(
                {
                    "run_mode": runtime_config["mode"],
                    "table_name": runtime_config["table_name"],
                    "schema_name": runtime_config["schema_name"],
                    "batch_id": runtime_config["batch_id"],
                    "tables_payload": tables_payload,
                }
            )
            invocations.append(
                {
                    "job_id": runtime_config["dbt_cloud_job_id"],
                    "trigger_reason": _trigger_reason(
                        runtime_config["batch_id"], f"chunk_{chunk_id:03d}"
                    ),
                    "steps_override": [
                        f"dbt run --select dynamic_incremental_loader "
                        f"--target {DBT_TARGET_NAME_OVERRIDE} {vars_arg}"
                    ],
                }
            )

        LOGGER.info(
            "Prepared %s dbt Cloud invocations for %s tables (requested parallelism=%s)",
            len(invocations),
            len(work_items),
            requested_chunks,
        )
        return invocations

    runtime_config = resolve_runtime_config()
    work_items = fetch_work_items(runtime_config)
    chunk_invocations = prepare_chunk_invocations(runtime_config, work_items)

    run_chunk = DbtCloudRunJobOperator.partial(
        task_id="run_dbt_chunk",
        dbt_cloud_conn_id=DBT_CLOUD_CONN_ID,
        account_id=DBT_CLOUD_ACCOUNT_ID,
        wait_for_termination=True,
        check_interval=DBT_CLOUD_CHECK_INTERVAL,
        timeout=DBT_CLOUD_RUN_TIMEOUT_SECONDS,
        retry_from_failure=True,
        retries=1,
        retry_delay=timedelta(minutes=5),
    ).expand_kwargs(chunk_invocations)

    # -----------------------------------------------------------------------
    # Persist dbt Cloud run metadata per batch so every run is traceable from
    # Snowflake without leaving the warehouse. Runs with ALL_DONE so that
    # failed runs are also logged (their run_id is published as XCom as soon
    # as the job is triggered, before wait-for-termination finishes).
    # -----------------------------------------------------------------------
    def _log_dbt_cloud_run(
        *,
        batch_id: str,
        task_id: str,
        run_id: int | None,
        job_id: int | None,
        trigger_reason: str,
        steps_override: list[str] | None,
        map_index: int | None = None,
        chunk_id: int | None = None,
    ) -> None:
        if run_id is None:
            LOGGER.warning(
                "Skipping dbt Cloud run log for task=%s map_index=%s -- run_id missing.",
                task_id,
                map_index,
            )
            return

        href = None
        status = None
        started_at = None
        ended_at = None
        try:
            dbt_hook = DbtCloudHook(dbt_cloud_conn_id=DBT_CLOUD_CONN_ID)
            run_details = dbt_hook.get_job_run(
                run_id=run_id, account_id=DBT_CLOUD_ACCOUNT_ID
            ).json()["data"]
            href = run_details.get("href")
            status = run_details.get("status_humanized") or run_details.get("status")
            started_at = run_details.get("started_at")
            ended_at = run_details.get("finished_at")
        except Exception as exc:  # noqa: BLE001 -- best-effort enrichment
            LOGGER.warning("Failed to enrich dbt Cloud run %s: %s", run_id, exc)

        hook = _get_snowflake_hook()
        merge_sql = f"""
            MERGE INTO {_metadata_table('BATCH_DBT_CLOUD_RUN_LOG')} tgt
            USING (
                SELECT
                    %(batch_id)s           AS batch_id,
                    %(dag_id)s             AS airflow_dag_id,
                    %(task_id)s            AS airflow_task_id,
                    %(map_index)s          AS airflow_map_index,
                    %(chunk_id)s           AS chunk_id,
                    %(account_id)s         AS dbt_cloud_account_id,
                    %(job_id)s             AS dbt_cloud_job_id,
                    %(run_id)s             AS dbt_cloud_run_id,
                    %(href)s               AS dbt_cloud_run_href,
                    %(status)s             AS status,
                    %(trigger_reason)s     AS trigger_reason,
                    %(steps_override)s     AS steps_override,
                    TRY_TO_TIMESTAMP_NTZ(%(started_at)s) AS started_at,
                    TRY_TO_TIMESTAMP_NTZ(%(ended_at)s)   AS ended_at
            ) src
              ON  tgt.batch_id           = src.batch_id
             AND  tgt.airflow_task_id    = src.airflow_task_id
             AND  COALESCE(tgt.airflow_map_index, -1) = COALESCE(src.airflow_map_index, -1)
            WHEN MATCHED THEN UPDATE SET
                dbt_cloud_run_id   = src.dbt_cloud_run_id,
                dbt_cloud_run_href = src.dbt_cloud_run_href,
                status             = src.status,
                started_at         = src.started_at,
                ended_at           = src.ended_at,
                logged_at          = CURRENT_TIMESTAMP()
            WHEN NOT MATCHED THEN INSERT (
                batch_id, airflow_dag_id, airflow_task_id, airflow_map_index,
                chunk_id, dbt_cloud_account_id, dbt_cloud_job_id, dbt_cloud_run_id,
                dbt_cloud_run_href, status, trigger_reason, steps_override,
                started_at, ended_at, logged_at
            ) VALUES (
                src.batch_id, src.airflow_dag_id, src.airflow_task_id, src.airflow_map_index,
                src.chunk_id, src.dbt_cloud_account_id, src.dbt_cloud_job_id, src.dbt_cloud_run_id,
                src.dbt_cloud_run_href, src.status, src.trigger_reason, src.steps_override,
                src.started_at, src.ended_at, CURRENT_TIMESTAMP()
            )
        """
        hook.run(
            sql=merge_sql,
            parameters={
                "batch_id": batch_id,
                "dag_id": "rz_to_rcz_dynamic_load",
                "task_id": task_id,
                "map_index": map_index,
                "chunk_id": chunk_id,
                "account_id": DBT_CLOUD_ACCOUNT_ID,
                "job_id": job_id,
                "run_id": run_id,
                "href": href,
                "status": status,
                "trigger_reason": trigger_reason,
                "steps_override": json.dumps(steps_override) if steps_override else None,
                "started_at": started_at,
                "ended_at": ended_at,
            },
        )

    @task(trigger_rule=TriggerRule.ALL_DONE)
    def register_sync_registry_run(runtime_config: dict[str, Any]) -> None:
        context = get_current_context()
        ti = context["ti"]
        run_id = ti.xcom_pull(task_ids="sync_registry")
        _log_dbt_cloud_run(
            batch_id=runtime_config["batch_id"],
            task_id="sync_registry",
            run_id=int(run_id) if run_id is not None else None,
            job_id=runtime_config["dbt_cloud_job_id"],
            trigger_reason=_trigger_reason(runtime_config["batch_id"], "sync_registry"),
            steps_override=None,
        )

    @task(trigger_rule=TriggerRule.ALL_DONE)
    def register_validate_run(runtime_config: dict[str, Any]) -> None:
        context = get_current_context()
        ti = context["ti"]
        run_id = ti.xcom_pull(task_ids="validate_column_mappings")
        if run_id is None:
            LOGGER.info("Validation was skipped; no dbt Cloud run to log.")
            return
        _log_dbt_cloud_run(
            batch_id=runtime_config["batch_id"],
            task_id="validate_column_mappings",
            run_id=int(run_id),
            job_id=runtime_config["dbt_cloud_job_id"],
            trigger_reason=_trigger_reason(runtime_config["batch_id"], "validate"),
            steps_override=None,
        )

    @task(trigger_rule=TriggerRule.ALL_DONE)
    def register_chunk_runs(
        runtime_config: dict[str, Any], invocations: list[dict[str, Any]]
    ) -> None:
        context = get_current_context()
        ti = context["ti"]
        run_ids = ti.xcom_pull(task_ids="run_dbt_chunk") or []
        if isinstance(run_ids, (str, int)):
            run_ids = [run_ids]
        for idx, invocation in enumerate(invocations):
            try:
                run_id = int(run_ids[idx]) if idx < len(run_ids) and run_ids[idx] is not None else None
            except (TypeError, ValueError):
                run_id = None
            _log_dbt_cloud_run(
                batch_id=runtime_config["batch_id"],
                task_id="run_dbt_chunk",
                run_id=run_id,
                job_id=invocation.get("job_id"),
                trigger_reason=invocation.get("trigger_reason", ""),
                steps_override=invocation.get("steps_override"),
                map_index=idx,
                chunk_id=idx,
            )

    log_sync_registry = register_sync_registry_run(runtime_config)
    log_validate = register_validate_run(runtime_config)
    log_chunks = register_chunk_runs(runtime_config, chunk_invocations)

    # -----------------------------------------------------------------------
    # Finalize batch -- summarize table-level outcomes + dbt Cloud runs.
    # -----------------------------------------------------------------------
    @task(trigger_rule=TriggerRule.ALL_DONE)
    def finalize_batch(runtime_config: dict[str, Any]) -> dict[str, Any]:
        hook = _get_snowflake_hook()
        batch_id = runtime_config["batch_id"]

        summary_rows = hook.get_records(
            sql=f"""
                SELECT status, COUNT(*) AS table_count
                FROM {_metadata_table('EXECUTION_LOG')}
                WHERE batch_id = %(batch_id)s
                GROUP BY status
            """,
            parameters={"batch_id": batch_id},
        )
        summary = {row[0]: int(row[1]) for row in summary_rows}

        dbt_runs = hook.get_records(
            sql=f"""
                SELECT airflow_task_id, status, COUNT(*) AS run_count
                FROM {_metadata_table('BATCH_DBT_CLOUD_RUN_LOG')}
                WHERE batch_id = %(batch_id)s
                GROUP BY airflow_task_id, status
                ORDER BY airflow_task_id, status
            """,
            parameters={"batch_id": batch_id},
        )
        dbt_cloud_summary = [
            {"task_id": row[0], "status": row[1], "runs": int(row[2])}
            for row in dbt_runs
        ]

        permanent_failures = hook.get_first(
            sql=f"""
                SELECT COUNT(*)
                FROM {_metadata_table('FAILED_TABLE_QUEUE')}
                WHERE batch_id = %(batch_id)s
                  AND status = 'PERMANENT_FAILURE'
            """,
            parameters={"batch_id": batch_id},
        )[0]

        LOGGER.info("Batch %s table summary: %s", batch_id, summary)
        LOGGER.info("Batch %s dbt Cloud runs: %s", batch_id, dbt_cloud_summary)

        if permanent_failures:
            raise AirflowException(
                f"Batch {batch_id} completed with {permanent_failures} permanent failures. "
                "Review FAILED_TABLE_QUEUE and BATCH_DBT_CLOUD_RUN_LOG before the next rerun."
            )
        return {
            "batch_id": batch_id,
            "table_summary": summary,
            "dbt_cloud_summary": dbt_cloud_summary,
        }

    finish = finalize_batch(runtime_config)

    # -----------------------------------------------------------------------
    # Dependency wiring
    #
    # Two branch tasks gate optional work:
    #   should_sync_registry -> sync_registry | skip_sync_registry
    #                        -> sync_registry_gate  (NONE_FAILED_MIN_ONE_SUCCESS)
    #   should_validate_mappings -> validate_column_mappings | skip_validate
    #                            -> validation_gate
    #
    # Logging tasks (log_*) use trigger_rule=ALL_DONE and sit on side-branches,
    # so a dbt Cloud failure still halts the main critical path while the log
    # row is still written. `finish` uses ALL_DONE so a summary is always
    # produced.
    # -----------------------------------------------------------------------
    sync_branch = should_sync_registry()
    validate_branch = should_validate_mappings()

    start >> runtime_config >> sync_branch
    sync_branch >> [sync_registry, skip_sync_registry]
    sync_registry >> log_sync_registry
    [sync_registry, skip_sync_registry] >> sync_registry_gate

    sync_registry_gate >> validate_branch
    validate_branch >> [validate_column_mappings, skip_validate_column_mappings]
    validate_column_mappings >> log_validate
    [validate_column_mappings, skip_validate_column_mappings] >> validation_gate

    validation_gate >> work_items >> chunk_invocations >> run_chunk
    run_chunk >> log_chunks

    [run_chunk, log_chunks, log_sync_registry, log_validate] >> finish
