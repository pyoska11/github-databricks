# Databricks notebook source
# ruff: noqa: F821
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path.cwd().parent / "src"))

from github_activity.batch import BATCH_ID, CHECKSUM, batch_id_for_run, drop_relation
from github_activity.guard import enforce_schedule_guard
from github_activity.ingest import candidate_schema, initialize, namespace
from github_activity.lock import pipeline_lock

for name, default in {
    "catalog": "github_activity",
    "schema": "dev",
    "run_id": "",
    "job_id": "",
    "trigger_type": "",
}.items():
    dbutils.widgets.text(name, default)

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
run_id = dbutils.widgets.get("run_id")
target = namespace(catalog, schema)
candidate = candidate_schema(catalog, schema)
batch_id = batch_id_for_run(run_id)
if not BATCH_ID.fullmatch(batch_id):
    raise ValueError("Unsupported transform batch ID")

spark.conf.set("spark.sql.session.timeZone", "UTC")
guard = enforce_schedule_guard(
    dbutils,
    spark,
    job_id=dbutils.widgets.get("job_id"),
    trigger_type=dbutils.widgets.get("trigger_type"),
    threshold=3,
)
initialize(spark, target)

pending_rows = spark.sql(
    f"""
    SELECT source_hour, checksum
    FROM {target}.ingestion_ledger
    WHERE source = 'opendigger' AND status = 'complete'
      AND checksum IS NOT NULL AND NOT (checksum <=> published_checksum)
    ORDER BY source_hour
    """
).collect()
pending = [{"source_hour": row.source_hour, "checksum": row.checksum} for row in pending_rows]
if not pending:
    dbutils.jobs.taskValues.set(key="has_work", value="false")
    dbutils.jobs.taskValues.set(key="batch_id", value="")
    dbutils.jobs.taskValues.set(key="batch_hours", value="[]")
    dbutils.notebook.exit(
        json.dumps(
            {
                "has_work": False,
                "batch_id": "",
                "hours": [],
                "items": [],
                "schedule_guard": guard,
            }
        )
    )

for item in pending:
    if not BATCH_ID.fullmatch(batch_id):
        raise ValueError("Unsupported transform batch ID")
    if not item["source_hour"] or not item["source_hour"].replace("-", "").isdigit():
        raise ValueError("Invalid pending source hour")
    if not CHECKSUM.fullmatch(item["checksum"] or ""):
        raise ValueError(f"Invalid pending checksum for {item['source_hour']}")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {candidate}")
superseded_batch = ""
with pipeline_lock(
    spark,
    target,
    f"prepare-{batch_id}",
    wait_seconds=120,
    lease_seconds=300,
):
    active = spark.sql(
        f"""
        SELECT batch_id FROM {target}.transform_batches
        WHERE status IN ('preparing', 'validated') AND batch_id != '{batch_id}'
        ORDER BY created_at DESC LIMIT 1
        """
    ).first()
    if active:
        superseded_batch = active.batch_id
    spark.sql(
        f"""
        UPDATE {target}.transform_batches
        SET status = 'failed', error_message = 'Superseded by batch {batch_id}'
        WHERE batch_id != '{batch_id}' AND status IN ('preparing', 'validated')
        """
    )

    # Fail closed: invalidate the fixed candidate schema before overwriting any artifact.
    spark.sql(
        f"""
        CREATE OR REPLACE TABLE {candidate}.candidate_owner AS
        SELECT CAST(NULL AS STRING) AS batch_id, CAST(NULL AS STRING) AS run_id,
               CAST(NULL AS INT) AS item_count, CAST(NULL AS TIMESTAMP) AS prepared_at
        WHERE 1 = 0
        """
    )
    spark.sql(f"DELETE FROM {target}.transform_batch_items WHERE batch_id = '{batch_id}'")
    spark.sql(f"DELETE FROM {target}.transform_batches WHERE batch_id = '{batch_id}'")
    spark.sql(
        f"""
        INSERT INTO {target}.transform_batches
          (batch_id, run_id, status, item_count, created_at)
        VALUES ('{batch_id}', '{run_id}', 'preparing', {len(pending)}, current_timestamp())
        """
    )
    values = ",\n            ".join(
        f"('{batch_id}', 'opendigger', '{item['source_hour']}', "
        f"'{item['checksum']}', false, false, current_timestamp())"
        for item in pending
    )
    spark.sql(
        f"""
        INSERT INTO {target}.transform_batch_items
          (batch_id, source, source_hour, checksum, validated, published, created_at)
        VALUES
            {values}
        """
    )
    # Freeze both candidate inputs as tables so later ingest or batch runs cannot change them.
    drop_relation(spark, f"{candidate}.batch_items")
    spark.sql(
        f"""
        CREATE OR REPLACE TABLE {candidate}.batch_items AS
        SELECT source_hour, checksum
        FROM {target}.transform_batch_items
        WHERE batch_id = '{batch_id}'
        """
    )
    drop_relation(spark, f"{candidate}.publication_scope")
    spark.sql(
        f"""
        CREATE OR REPLACE TABLE {candidate}.publication_scope AS
        SELECT 'opendigger' AS source, source_hour, published_checksum
        FROM {target}.ingestion_ledger
        WHERE source = 'opendigger' AND published_checksum IS NOT NULL
          AND source_hour NOT IN (
              SELECT source_hour FROM {target}.transform_batch_items
              WHERE batch_id = '{batch_id}'
          )
        UNION ALL
        SELECT 'opendigger' AS source, source_hour, checksum AS published_checksum
        FROM {target}.transform_batch_items
        WHERE batch_id = '{batch_id}'
        """
    )
    main_table = spark.sql(f"SHOW TABLES IN {target} LIKE 'silver_observations'").collect()
    if main_table:
        spark.sql(
            f"""
            CREATE OR REPLACE TABLE {candidate}.silver_observations
            CLONE {target}.silver_observations
            """
        )
    else:
        spark.sql(f"DROP TABLE IF EXISTS {candidate}.silver_observations")
    spark.sql(
        f"""
        CREATE OR REPLACE TABLE {candidate}.candidate_owner AS
        SELECT '{batch_id}' AS batch_id, '{run_id}' AS run_id,
               {len(pending)} AS item_count, current_timestamp() AS prepared_at
        """
    )

hours = [item["source_hour"] for item in pending]
dbutils.jobs.taskValues.set(key="has_work", value="true")
dbutils.jobs.taskValues.set(key="batch_id", value=batch_id)
dbutils.jobs.taskValues.set(key="batch_hours", value=json.dumps(hours))
dbutils.notebook.exit(
    json.dumps(
        {
            "has_work": True,
            "batch_id": batch_id,
            "superseded_batch": superseded_batch,
            "candidate_schema": candidate,
            "hours": hours,
            "items": pending,
            "schedule_guard": guard,
        }
    )
)
