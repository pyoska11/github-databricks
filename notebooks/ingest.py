# Databricks notebook source
# ruff: noqa: F821
import json
import sys
from datetime import UTC, datetime
from pathlib import Path

sys.path.insert(0, str(Path.cwd().parent / "src"))

from github_activity.guard import enforce_schedule_guard
from github_activity.ingest import (
    advance_gap_cursor,
    coverage_summary,
    discover,
    finalized_hour,
    ingest,
    initialize,
    namespace,
    scheduled_archive_hour,
    validate_ingested,
)

for name, default in {
    "catalog": "github_activity",
    "schema": "dev",
    "start_hour": "",
    "lookback_hours": "12",
    "max_hours": "1",
    "hour": "",
    "recovery_mode": "scheduled",
    "publication_lag_minutes": "60",
    "scheduled_time": "",
    "run_id": "",
    "force_recheck": "false",
    "validation_fixture": "",
    "job_id": "",
    "trigger_type": "",
}.items():
    dbutils.widgets.text(name, default)

target = namespace(dbutils.widgets.get("catalog"), dbutils.widgets.get("schema"))
spark.conf.set("spark.sql.session.timeZone", "UTC")
guard = enforce_schedule_guard(
    dbutils,
    spark,
    job_id=dbutils.widgets.get("job_id"),
    trigger_type=dbutils.widgets.get("trigger_type"),
    threshold=3,
)
initialize(spark, target)
now = datetime.now(UTC)
scheduled_time = dbutils.widgets.get("scheduled_time")
publication_lag_minutes = int(dbutils.widgets.get("publication_lag_minutes"))
latest_finalized = finalized_hour(now, publication_lag_minutes)
expected_hour = scheduled_archive_hour(scheduled_time or now, publication_lag_minutes)
force_recheck = dbutils.widgets.get("force_recheck").lower() == "true"
before = coverage_summary(
    spark,
    target,
    dbutils.widgets.get("start_hour"),
    latest_finalized,
)
hours = discover(
    spark,
    target,
    dbutils.widgets.get("start_hour"),
    int(dbutils.widgets.get("lookback_hours")),
    int(dbutils.widgets.get("max_hours")),
    dbutils.widgets.get("hour"),
    now,
    scheduled_time=scheduled_time,
    recovery_mode=dbutils.widgets.get("recovery_mode"),
    publication_lag_minutes=publication_lag_minutes,
    force_recheck=force_recheck,
)
results = [
    ingest(
        spark,
        target,
        hour,
        dbutils.widgets.get("run_id"),
        replay=bool(dbutils.widgets.get("hour")),
        force_recheck=force_recheck,
        validation_fixture=dbutils.widgets.get("validation_fixture"),
    )
    for hour in hours
]
validation = validate_ingested(spark, target, [])
validation["validated_hours"] = [
    result["source_hour"] for result in results if result["status"] == "complete"
]
validation["pending_hours"] = [
    result["source_hour"] for result in results if result["status"] == "pending"
]
advance_gap_cursor(
    spark,
    target,
    dbutils.widgets.get("start_hour"),
    latest_finalized,
)
after = coverage_summary(
    spark,
    target,
    dbutils.widgets.get("start_hour"),
    latest_finalized,
)
available_hours = (
    [
        row.source_hour
        for row in spark.sql(
            f"""
        SELECT source_hour FROM {target}.ingestion_ledger
        WHERE source = 'opendigger' AND source_hour IN ({",".join("'" + h + "'" for h in hours) or "''"})
          AND status = 'complete' AND checksum IS NOT NULL
        """
        ).collect()
    ]
    if hours
    else []
)
summary = {
    "expected_hour": expected_hour,
    "actual_hours": hours,
    "available_hours": available_hours,
    "backlog_hours": after["backlog_hours"],
    "availability": after["availability"],
    "coverage": after,
    "coverage_before": before,
    "results": results,
    "validation": validation,
    "schedule_guard": guard,
}
dbutils.jobs.taskValues.set(key="selected_hours", value=json.dumps(hours))
dbutils.jobs.taskValues.set(
    key="ingestion_results", value=json.dumps(results, separators=(",", ":"))
)
dbutils.jobs.taskValues.set(key="expected_hour", value=expected_hour)
dbutils.jobs.taskValues.set(key="actual_hours", value=json.dumps(hours))
dbutils.jobs.taskValues.set(key="backlog_hours", value=str(after["backlog_hours"]))
dbutils.jobs.taskValues.set(key="availability", value=str(after["availability"]))
dbutils.jobs.taskValues.set(
    key="process_required", value=str(validation["process_required"]).lower()
)
dbutils.notebook.exit(json.dumps(summary))
