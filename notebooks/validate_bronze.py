# Databricks notebook source
# ruff: noqa: F821
import json

dbutils.widgets.text("catalog", "github_activity")
dbutils.widgets.text("schema", "dev")
dbutils.widgets.text("run_id", "")
dbutils.widgets.text("validation_fixture", "")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
run_id = dbutils.widgets.get("run_id")
fixture = dbutils.widgets.get("validation_fixture")
if catalog != "github_activity" or schema not in {"dev", "prod"} or not run_id:
    raise ValueError("Expected the project catalog, a project schema, and a Lakeflow run ID")
if fixture not in {"", "fail"}:
    raise ValueError("validation_fixture must be empty or fail")
if fixture == "fail" and schema != "dev":
    raise ValueError("The controlled validation fixture is restricted to the dev schema")

ledger = f"{catalog}.{schema}.ingestion_ledger"
bronze = f"{catalog}.{schema}.bronze"
spark.conf.set("spark.sql.session.timeZone", "UTC")
selected_hours = json.loads(
    dbutils.jobs.taskValues.get(taskKey="ingest", key="selected_hours", default="[]")
)
rows = []
for hour in selected_hours:
    row = spark.sql(
        f"""SELECT source_hour, checksum, status, bronze_rows, quarantine_rows, archive_path,
                   published_checksum FROM {ledger}
            WHERE source = 'opendigger' AND source_hour = :hour LIMIT 1""",
        args={"hour": hour},
    ).first()
    if row:
        rows.append(row)

validated = []
pending = []
process_required = False
for row in rows:
    if row.status == "pending":
        pending.append(row.source_hour)
        continue
    if row.status != "complete" or not row.checksum or not row.archive_path:
        raise ValueError(f"Ingestion ledger is not complete for {row.source_hour}")
    actual = spark.sql(
        f"""
            SELECT count(*) AS bronze_rows,
                   count_if(quarantine_reason IS NOT NULL) AS quarantine_rows
            FROM {bronze}
            WHERE source = 'opendigger' AND source_hour = :hour AND checksum = :checksum
        """,
        args={"hour": row.source_hour, "checksum": row.checksum},
    ).first()
    if (actual.bronze_rows, actual.quarantine_rows) != (
        row.bronze_rows,
        row.quarantine_rows,
    ):
        raise ValueError(f"Bronze counts do not reconcile for {row.source_hour}")
    validated.append(row.source_hour)
    process_required = process_required or row.checksum != row.published_checksum

pending_corrections = (
    spark.sql(
        f"""SELECT count(*) AS n FROM {ledger}
        WHERE source = 'opendigger' AND status = 'complete' AND checksum IS NOT NULL
          AND NOT (checksum <=> published_checksum)"""
    )
    .first()
    .n
)
process_required = process_required or pending_corrections > 0

if fixture == "fail":
    raise ValueError("Controlled Bronze validation failure fixture")

dbutils.jobs.taskValues.set(key="process_required", value=process_required)
dbutils.notebook.exit(
    json.dumps(
        {
            "validated_hours": validated,
            "pending_hours": pending,
            "pending_corrections": pending_corrections,
            "process_required": process_required,
            "run_id": run_id,
        }
    )
)
