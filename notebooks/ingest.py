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
)
results = [ingest(spark, target, hour, dbutils.widgets.get("run_id")) for hour in hours]
dbutils.notebook.exit(json.dumps(results))
