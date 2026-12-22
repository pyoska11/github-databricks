# Databricks notebook source
# ruff: noqa: F821
import json
import sys
from datetime import UTC, datetime
from pathlib import Path

sys.path.insert(0, str(Path.cwd().parent / "src"))

from github_activity.ingest import discover, ingest, initialize, namespace

for name, default in {
    "catalog": "github_activity",
    "schema": "dev",
    "start_hour": "",
    "lookback_hours": "12",
    "max_hours": "1",
    "hour": "",
    "recovery_mode": "scheduled",
    "publication_lag_minutes": "50",
    "scheduled_time": "",
    "run_id": "",
}.items():
    dbutils.widgets.text(name, default)

target = namespace(dbutils.widgets.get("catalog"), dbutils.widgets.get("schema"))
spark.conf.set("spark.sql.session.timeZone", "UTC")
initialize(spark, target)
hours = discover(
    spark,
    target,
    dbutils.widgets.get("start_hour"),
    int(dbutils.widgets.get("lookback_hours")),
    int(dbutils.widgets.get("max_hours")),
    dbutils.widgets.get("hour"),
    datetime.now(UTC),
    scheduled_time=dbutils.widgets.get("scheduled_time"),
    recovery_mode=dbutils.widgets.get("recovery_mode"),
    publication_lag_minutes=int(dbutils.widgets.get("publication_lag_minutes")),
)
results = [
    ingest(
        spark, target, hour, dbutils.widgets.get("run_id"), replay=bool(dbutils.widgets.get("hour"))
    )
    for hour in hours
]
dbutils.jobs.taskValues.set(key="selected_hours", value=json.dumps(hours))
dbutils.jobs.taskValues.set(
    key="ingestion_results", value=json.dumps(results, separators=(",", ":"))
)
dbutils.notebook.exit(json.dumps(results))
