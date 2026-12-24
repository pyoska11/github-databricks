# Databricks notebook source
# ruff: noqa: F821
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path.cwd().parent / "src"))

from github_activity.batch import (
    BATCH_ID,
    validate_candidate_batch,
    validate_candidate_rows,
    validate_scope_snapshot,
    validate_snapshot,
)
from github_activity.ingest import candidate_schema, namespace
from github_activity.lock import pipeline_lock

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


def load_items():
    return [
        {
            "source_hour": row.source_hour,
            "checksum": row.checksum,
            "status": row.status,
        }
        for row in spark.sql(
            f"""
            SELECT source_hour, checksum, status
            FROM {target}.transform_batch_items
            WHERE batch_id = '{batch_id}'
            ORDER BY source_hour
            """
        ).collect()
    ]


def load_ledger(items):
    rows = {}
    for item in items:
        row = spark.sql(
            f"""
            SELECT status, checksum, bronze_rows, quarantine_rows
            FROM {target}.ingestion_ledger
            WHERE source = 'opendigger' AND source_hour = '{item["source_hour"]}'
            LIMIT 1
            """
        ).first()
        if row is not None:
            rows[item["source_hour"]] = {
                "status": row.status,
                "checksum": row.checksum,
                "bronze_rows": row.bronze_rows,
                "quarantine_rows": row.quarantine_rows,
            }
    return rows


def check_candidate_identity(items):
    batch_rows = [
        row.batch_id
        for row in spark.sql(
            f"SELECT DISTINCT batch_id FROM {candidate}.publication_scope WHERE batch_id IS NOT NULL"
        ).collect()
    ]
    validate_candidate_batch(batch_rows, batch_id)
    candidate_items = {
        (row.source_hour, row.published_checksum)
        for row in spark.sql(
            f"""
            SELECT source_hour, published_checksum FROM {candidate}.publication_scope
            WHERE is_batch_item = true
            """
        ).collect()
    }
    expected_items = {(item["source_hour"], item["checksum"]) for item in items}
    if candidate_items != expected_items:
        raise ValueError("Candidate batch scope does not match the frozen batch rows")
    if not items or any(item["status"] not in {"preparing", "validated"} for item in items):
        raise ValueError(f"Transform batch is not ready for publication: {batch_id}")


def check_scope_snapshot(items):
    published_rows = [
        {"source_hour": row.source_hour, "published_checksum": row.published_checksum}
        for row in spark.sql(
            f"""
            SELECT source_hour, published_checksum
            FROM {target}.ingestion_ledger
            WHERE source = 'opendigger' AND published_checksum IS NOT NULL
            """
        ).collect()
    ]
    candidate_rows = [
        {"source_hour": row.source_hour, "published_checksum": row.published_checksum}
        for row in spark.sql(
            f"""
            SELECT source_hour, published_checksum
            FROM {candidate}.publication_scope
            WHERE source = 'opendigger' AND published_checksum IS NOT NULL
            """
        ).collect()
    ]
    validate_scope_snapshot(items, published_rows, candidate_rows)


def candidate_validation_rows(items):
    rows = spark.sql(
        f"""
        WITH batch AS (
            SELECT item.source_hour, item.checksum, item.status,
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
            SELECT batch.source_hour, max(coalesce(mart.validated, false)) AS validated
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
             AND scope.is_batch_item = true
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
        SELECT batch.source_hour, batch.checksum, batch.status,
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
    return rows


def validate_candidate(items):
    if not BATCH_ID.fullmatch(batch_id):
        raise ValueError("Unsupported transform batch ID")
    check_candidate_identity(items)
    ledger_rows = load_ledger(items)
    validate_snapshot(items, ledger_rows)
    check_scope_snapshot(items)
    rows = candidate_validation_rows(items)
    candidate_rows = []
    for row in rows:
        if row.scope_matched != 1:
            raise ValueError(
                f"Candidate publication scope does not cover batch hour: {row.source_hour}"
            )
        candidate_rows.append(
            {
                "source_hour": row.source_hour,
                "checksum": row.checksum,
                "ledger_status": row.ledger_status,
                "ledger_checksum": row.ledger_checksum,
                "scope_checksum": row.checksum if row.scope_matched == 1 else None,
                "leaked": row.leaked,
                "observations": row.observations,
                "bronze_rows": row.bronze_rows,
                "quarantine_rows": row.quarantine_rows,
                "coverage_validated": row.coverage_validated,
                "silver_events": row.silver_events,
                "gold_events": row.gold_events,
            }
        )
    reconciled = validate_candidate_rows(candidate_rows)
    if len(candidate_rows) != len(items):
        raise ValueError("Transform batch item count does not match candidate validation")
    return reconciled


published = []
with pipeline_lock(
    spark,
    target,
    f"publish-{batch_id}",
    wait_seconds=300,
    lease_seconds=1800,
):
    # Revalidate and copy candidate rows only after acquiring the writer lease. Prepare
    # uses the same lease when replacing the fixed candidate schema, and ingest/rechecks
    # use it for every ledger mutation, so no candidate, ledger or checksum can change
    # between validation, the candidate merge and the atomic visibility MERGE.
    items = load_items()
    reconciled = validate_candidate(items)
    item_columns = {
        field.name for field in spark.table(f"{target}.transform_batch_items").schema.fields
    }
    legacy_validated = ", validated = true" if "validated" in item_columns else ""
    legacy_published = ", published = true" if "published" in item_columns else ""
    legacy_published_at = (
        ", published_at = current_timestamp()" if "published_at" in item_columns else ""
    )

    # Candidate rows are merged before visibility changes; they remain invisible until the
    # atomic ledger publication flips published_checksum for every batch hour.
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
                 source.event_time, source.repo_id, source.repo_name, source.action,
                 source.merged)
            """
        )
    spark.sql(
        f"""
        UPDATE {target}.transform_batch_items
        SET status = 'validated'{legacy_validated}
        WHERE batch_id = '{batch_id}'
        """
    )
    # One atomic Delta MERGE publishes exactly the validated batch hours and checksums.
    spark.sql(
        f"""
        MERGE INTO {target}.ingestion_ledger AS ledger
        USING (
            SELECT item.source_hour, item.checksum
            FROM {target}.transform_batch_items AS item
            WHERE item.batch_id = '{batch_id}' AND item.status = 'validated'
        ) AS batch
        ON ledger.source = 'opendigger'
           AND ledger.source_hour = batch.source_hour
           AND ledger.status = 'complete'
           AND ledger.checksum = batch.checksum
        WHEN MATCHED THEN UPDATE SET
            published_checksum = batch.checksum, published_at = current_timestamp()
        """
    )
    verified = spark.sql(
        f"""
        SELECT count(*) AS n
        FROM {target}.transform_batch_items AS item
        JOIN {target}.ingestion_ledger AS ledger
          ON ledger.source = 'opendigger'
         AND ledger.source_hour = item.source_hour
         AND ledger.checksum = item.checksum
         AND ledger.status = 'complete'
         AND ledger.published_checksum = item.checksum
        WHERE item.batch_id = '{batch_id}'
        """
    ).first()
    if verified is None or verified.n != len(items):
        raise ValueError("Batch publication did not atomically publish every validated item")
    published = [item["source_hour"] for item in items]
    spark.sql(
        f"""
        UPDATE {target}.transform_batch_items
        SET status = 'published'{legacy_published}{legacy_published_at}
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
            "validated_hours": [item["source_hour"] for item in items],
            "reconciled": reconciled,
            "published_hours": published,
            "remaining_pending_hours": remaining,
        }
    )
)
