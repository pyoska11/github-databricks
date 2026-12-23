# Databricks notebook source
# ruff: noqa: F821
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path.cwd().parent / "src"))

from github_activity.batch import BATCH_ID, batch_id_for_run
from github_activity.ingest import candidate_schema, initialize, namespace

for name, default in {
    "catalog": "github_activity",
    "schema": "dev",
    "run_id": "",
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

pending = [
    {"source_hour": row.source_hour, "checksum": row.checksum}
    for row in spark.sql(
        f"""
        SELECT source_hour, checksum
        FROM {target}.ingestion_ledger
        WHERE source = 'opendigger' AND status = 'complete'
          AND checksum IS NOT NULL AND NOT (checksum <=> published_checksum)
        ORDER BY source_hour
        """
    ).collect()
]
if not pending:
    dbutils.jobs.taskValues.set(key="has_work", value="false")
    dbutils.jobs.taskValues.set(key="batch_id", value="")
    dbutils.jobs.taskValues.set(key="batch_hours", value="[]")
    dbutils.notebook.exit(json.dumps({"has_work": False, "batch_id": "", "hours": [], "items": []}))

initialize(spark, target)
active = spark.sql(
    f"""
    SELECT batch_id FROM {target}.transform_batches
    WHERE status IN ('preparing', 'validated')
      AND created_at > current_timestamp() - INTERVAL 60 MINUTES
      AND batch_id != '{batch_id}'
    LIMIT 1
    """
).first()
superseded_batch = ""
if active:
    # max_concurrent_runs=1 prevents overlapping transform runs, so an unfinished
    # previous batch is abandoned and can be superseded by this repair run.
    superseded_batch = active.batch_id
    spark.sql(
        f"""
        UPDATE {target}.transform_batches
        SET status = 'failed', error_message = 'Superseded by batch {batch_id}'
        WHERE batch_id = '{active.batch_id}'
          AND status IN ('preparing', 'validated')
        """
    )

spark.sql(
    f"""
    DELETE FROM {target}.transform_batch_items WHERE batch_id = '{batch_id}'
    """
)
spark.sql(
    f"""
    DELETE FROM {target}.transform_batches WHERE batch_id = '{batch_id}'
    """
)
spark.sql(
    f"""
    INSERT INTO {target}.transform_batches
      (batch_id, run_id, status, item_count, created_at)
    VALUES ('{batch_id}', '{run_id}', 'preparing', {len(pending)}, current_timestamp())
    """
)
for item in pending:
    spark.sql(
        f"""
        INSERT INTO {target}.transform_batch_items
          (batch_id, source, source_hour, checksum, validated, published, created_at)
        VALUES ('{batch_id}', 'opendigger', '{item["source_hour"]}',
                '{item["checksum"]}', false, false, current_timestamp())
        """
    )

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {candidate}")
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
    CREATE OR REPLACE VIEW {candidate}.publication_scope AS
    SELECT 'opendigger' AS source, source_hour, published_checksum
    FROM {target}.ingestion_ledger
    WHERE source = 'opendigger' AND status = 'complete'
      AND published_checksum IS NOT NULL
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
spark.sql(
    f"""
    CREATE OR REPLACE VIEW {candidate}.batch_items AS
    SELECT source_hour, checksum
    FROM {target}.transform_batch_items
    WHERE batch_id = '{batch_id}'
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
        }
    )
)
