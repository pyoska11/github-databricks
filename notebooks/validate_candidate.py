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
    "validation_fixture": "",
}.items():
    dbutils.widgets.text(name, default)

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
batch_id = dbutils.widgets.get("batch_id")
run_id = dbutils.widgets.get("run_id")
fixture = dbutils.widgets.get("validation_fixture")
target = namespace(catalog, schema)
candidate = candidate_schema(catalog, schema)
if not BATCH_ID.fullmatch(batch_id or ""):
    raise ValueError("A valid transform batch ID is required")
if fixture not in {"", "fail"}:
    raise ValueError("validation_fixture must be empty or fail")
if fixture == "fail" and schema != "dev":
    raise ValueError("The controlled candidate fixture is restricted to the dev schema")

spark.conf.set("spark.sql.session.timeZone", "UTC")
batch = spark.sql(
    f"""
    SELECT batch_id, status, item_count FROM {target}.transform_batches
    WHERE batch_id = '{batch_id}' LIMIT 1
    """
).first()
if batch is None or batch.status not in {"preparing", "validated"}:
    raise ValueError(f"Transform batch is not ready for validation: {batch_id}")
rows = spark.sql(
    f"""
    WITH batch AS (
        SELECT item.source_hour, item.checksum, item.validated, item.published,
               ledger.status AS ledger_status, ledger.checksum AS ledger_checksum,
               ledger.bronze_rows, ledger.quarantine_rows
        FROM {target}.transform_batch_items AS item
        LEFT JOIN {target}.ingestion_ledger AS ledger
          ON ledger.source = 'opendigger' AND ledger.source_hour = item.source_hour
        WHERE item.batch_id = '{batch_id}'
    ),
    observations AS (
        SELECT batch.source_hour, count(*) AS observations
        FROM batch
        JOIN {candidate}.silver_observations AS silver
          ON silver.source_hour = batch.source_hour AND silver.checksum = batch.checksum
        GROUP BY batch.source_hour
    ),
    coverage AS (
        SELECT batch.source_hour, max(mart.validated) AS validated
        FROM batch
        LEFT JOIN {candidate}.mart_data_coverage AS mart
          ON mart.source_hour = batch.source_hour
        GROUP BY batch.source_hour
    ),
    silver AS (
        SELECT batch.source_hour, count(*) AS events
        FROM batch
        JOIN {candidate}.silver_events AS events
          ON events.source_hour = batch.source_hour
        GROUP BY batch.source_hour
    ),
    gold AS (
        SELECT batch.source_hour, coalesce(sum(fact.events), 0) AS events
        FROM batch
        LEFT JOIN {candidate}.fact_repo_activity_hourly AS fact
          ON fact.source_hour = batch.source_hour
        GROUP BY batch.source_hour
    ),
    scope AS (
        SELECT batch.source_hour, count(scope.source_hour) AS matched
        FROM batch
        LEFT JOIN {candidate}.publication_scope AS scope
          ON scope.source = 'opendigger'
         AND scope.source_hour = batch.source_hour
         AND scope.published_checksum = batch.checksum
        GROUP BY batch.source_hour
    ),
    leaked AS (
        SELECT count(*) AS leaked
        FROM {candidate}.silver_events AS events
        LEFT JOIN {candidate}.publication_scope AS scope
          ON scope.source = 'opendigger'
         AND events.source_hour = scope.source_hour
         AND events.checksum = scope.published_checksum
        WHERE events.checksum IS NOT NULL AND scope.source_hour IS NULL
    )
    SELECT batch.source_hour, batch.checksum, batch.validated, batch.published,
           batch.ledger_status, batch.ledger_checksum, batch.bronze_rows,
           batch.quarantine_rows, coalesce(coverage.validated, false) AS coverage_validated,
           coalesce(observations.observations, 0) AS observations,
           coalesce(silver.events, 0) AS silver_events,
           coalesce(gold.events, 0) AS gold_events,
           coalesce(scope.matched, 0) AS scope_matched,
           leaked.leaked AS leaked
    FROM batch
    LEFT JOIN observations ON observations.source_hour = batch.source_hour
    LEFT JOIN coverage ON coverage.source_hour = batch.source_hour
    LEFT JOIN silver ON silver.source_hour = batch.source_hour
    LEFT JOIN gold ON gold.source_hour = batch.source_hour
    LEFT JOIN scope ON scope.source_hour = batch.source_hour
    CROSS JOIN leaked
    ORDER BY batch.source_hour
    """
).collect()

items = []
ledger_rows = {}
reconciled = []
for row in rows:
    item = {
        "source_hour": row.source_hour,
        "checksum": row.checksum,
        "validated": row.validated,
    }
    items.append(item)
    ledger_rows[row.source_hour] = {
        "status": row.ledger_status,
        "checksum": row.ledger_checksum,
        "bronze_rows": row.bronze_rows,
        "quarantine_rows": row.quarantine_rows,
    }
    if row.ledger_status is None:
        raise ValueError(f"Ledger row disappeared for batch hour {row.source_hour}")
    if row.scope_matched != 1:
        raise ValueError(
            f"Candidate publication scope does not cover batch hour: {row.source_hour}"
        )
    if row.leaked:
        raise ValueError(f"{row.leaked} candidate Silver events are outside the candidate scope")
    expected_silver = (row.bronze_rows or 0) - (row.quarantine_rows or 0)
    if row.observations > max(expected_silver, 0):
        raise ValueError(f"Candidate Silver observations exceed Bronze for {row.source_hour}")
    if not row.coverage_validated:
        raise ValueError(f"Candidate coverage does not validate {row.source_hour}")
    if row.silver_events != row.gold_events:
        raise ValueError(f"Candidate Gold hourly metrics do not reconcile for {row.source_hour}")
    reconciled.append(
        {
            "source_hour": row.source_hour,
            "observations": row.observations,
            "events": expected_silver,
            "silver_events": row.silver_events,
            "gold_events": row.gold_events,
        }
    )

if not items:
    raise ValueError(f"Transform batch has no items: {batch_id}")
if len(items) != batch.item_count:
    raise ValueError("Transform batch item count does not match its header")
validate_snapshot(items, ledger_rows)

if fixture == "fail":
    raise ValueError("Controlled candidate validation failure fixture")

spark.sql(
    f"""
    UPDATE {target}.transform_batch_items
    SET validated = true
    WHERE batch_id = '{batch_id}'
    """
)
spark.sql(
    f"""
    UPDATE {target}.transform_batches
    SET status = 'validated', validated_at = current_timestamp()
    WHERE batch_id = '{batch_id}'
    """
)
dbutils.jobs.taskValues.set(key="validated", value="true")
dbutils.jobs.taskValues.set(
    key="validated_hours", value=json.dumps([item["source_hour"] for item in items])
)
dbutils.notebook.exit(
    json.dumps(
        {
            "batch_id": batch_id,
            "run_id": run_id,
            "validated_hours": [item["source_hour"] for item in items],
            "reconciled": reconciled,
        }
    )
)
