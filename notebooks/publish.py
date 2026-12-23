# Databricks notebook source
# ruff: noqa: F821
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path.cwd().parent / "src"))

from github_activity.batch import BATCH_ID, validate_snapshot
from github_activity.ingest import candidate_schema, namespace

for name, default in {
    "catalog": "github_activity",
    "schema": "dev",
    "batch_id": "",
    "run_id": "",
}.items():
    dbutils.widgets.text(name, default)

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
batch_id = dbutils.widgets.get("batch_id")
run_id = dbutils.widgets.get("run_id")
target = namespace(catalog, schema)
candidate = candidate_schema(catalog, schema)
if not BATCH_ID.fullmatch(batch_id or ""):
    raise ValueError("A valid transform batch ID is required")

spark.conf.set("spark.sql.session.timeZone", "UTC")
batch = spark.sql(
    f"""
    SELECT batch_id, status, item_count FROM {target}.transform_batches
    WHERE batch_id = '{batch_id}' LIMIT 1
    """
).first()
if batch is None or batch.status != "validated":
    raise ValueError(f"Transform batch was not validated before publication: {batch_id}")
items = [
    {
        "source_hour": row.source_hour,
        "checksum": row.checksum,
        "validated": row.validated,
        "published": row.published,
    }
    for row in spark.sql(
        f"""
        SELECT source_hour, checksum, validated, published
        FROM {target}.transform_batch_items
        WHERE batch_id = '{batch_id}'
        ORDER BY source_hour
        """
    ).collect()
]
if not items or len(items) != batch.item_count:
    raise ValueError("Transform batch items do not match the validated batch header")
if not all(item["validated"] for item in items):
    raise ValueError("Transform batch contains unvalidated items")

ledger_rows = {}
for item in items:
    row = spark.sql(
        f"""
        SELECT status, checksum
        FROM {target}.ingestion_ledger
        WHERE source = 'opendigger' AND source_hour = '{item["source_hour"]}' LIMIT 1
        """
    ).first()
    if row is None:
        raise ValueError(f"Ledger row disappeared for batch hour {item['source_hour']}")
    ledger_rows[item["source_hour"]] = {
        "status": row.status,
        "checksum": row.checksum,
    }
validate_snapshot(items, ledger_rows)

main_table = spark.sql(f"SHOW TABLES IN {target} LIKE 'silver_observations'").collect()
if not main_table:
    spark.sql(
        f"""
        CREATE TABLE {target}.silver_observations
        DEEP CLONE {candidate}.silver_observations
        """
    )
else:
    spark.sql(
        f"""
        MERGE INTO {target}.silver_observations AS destination
        USING (
            SELECT candidate.source_hour, candidate.checksum, candidate.event_id,
                   candidate.event_type, candidate.event_time, candidate.repo_id,
                   candidate.repo_name, candidate.action, candidate.merged
            FROM {candidate}.silver_observations AS candidate
            JOIN {target}.transform_batch_items AS item
              ON item.batch_id = '{batch_id}'
             AND item.source_hour = candidate.source_hour
             AND item.checksum = candidate.checksum
        ) AS source
        ON destination.source_hour = source.source_hour
           AND destination.checksum = source.checksum
           AND destination.event_id = source.event_id
        WHEN MATCHED THEN UPDATE SET
            event_type = source.event_type, event_time = source.event_time,
            repo_id = source.repo_id, repo_name = source.repo_name,
            action = source.action, merged = source.merged
        WHEN NOT MATCHED THEN INSERT
            (source_hour, checksum, event_id, event_type, event_time, repo_id,
             repo_name, action, merged)
        VALUES
            (source.source_hour, source.checksum, source.event_id, source.event_type,
             source.event_time, source.repo_id, source.repo_name, source.action, source.merged)
        """
    )

# One atomic Delta MERGE publishes exactly the validated batch hours and checksums.
spark.sql(
    f"""
    MERGE INTO {target}.ingestion_ledger AS ledger
    USING (
        SELECT item.source_hour, item.checksum
        FROM {target}.transform_batch_items AS item
        WHERE item.batch_id = '{batch_id}' AND item.validated = true
    ) AS batch
    ON ledger.source = 'opendigger'
       AND ledger.source_hour = batch.source_hour
       AND ledger.status = 'complete'
       AND ledger.checksum = batch.checksum
    WHEN MATCHED THEN UPDATE SET
        published_checksum = batch.checksum, published_at = current_timestamp()
    """
)
published = []
for item in items:
    row = spark.sql(
        f"""
        SELECT checksum = published_checksum AS ok
        FROM {target}.ingestion_ledger
        WHERE source = 'opendigger' AND source_hour = '{item["source_hour"]}'
          AND checksum = '{item["checksum"]}'
        LIMIT 1
        """
    ).first()
    if row is not None and row.ok is True:
        published.append(item["source_hour"])
if len(published) != len(items):
    raise ValueError("Batch publication did not atomically publish every validated item")

spark.sql(
    f"""
    UPDATE {target}.transform_batch_items
    SET published = true, published_at = current_timestamp()
    WHERE batch_id = '{batch_id}'
    """
)
spark.sql(
    f"""
    UPDATE {target}.transform_batches
    SET status = 'published', published_at = current_timestamp()
    WHERE batch_id = '{batch_id}'
    """
)
remaining = (
    spark.sql(
        f"""
        SELECT count(*) AS pending
        FROM {target}.ingestion_ledger
        WHERE source = 'opendigger' AND status = 'complete'
          AND checksum IS NOT NULL AND NOT (checksum <=> published_checksum)
        """
    )
    .first()
    .pending
)
dbutils.jobs.taskValues.set(key="published_hours", value=json.dumps(published))
dbutils.jobs.taskValues.set(key="remaining_pending_hours", value=str(remaining))
dbutils.notebook.exit(
    json.dumps(
        {
            "batch_id": batch_id,
            "run_id": run_id,
            "published_hours": published,
            "remaining_pending_hours": remaining,
        }
    )
)
