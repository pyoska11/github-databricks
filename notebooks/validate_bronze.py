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
rows = spark.sql(
    f"""
        SELECT source_hour, checksum, status, bronze_rows, quarantine_rows, archive_path
        FROM {ledger}
        WHERE source = 'opendigger' AND run_id = :run_id
        ORDER BY source_hour
    """,
    args={"run_id": run_id},
).collect()

validated = []
for row in rows:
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

if fixture == "fail":
    raise ValueError("Controlled Bronze validation failure fixture")

dbutils.notebook.exit(json.dumps({"validated_hours": validated, "run_id": run_id}))
