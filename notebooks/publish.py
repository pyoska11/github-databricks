# Databricks notebook source
# ruff: noqa: F821
import json

dbutils.widgets.text("catalog", "github_activity")
dbutils.widgets.text("schema", "dev")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
if catalog != "github_activity" or schema not in {"dev", "prod"}:
    raise ValueError("Expected github_activity and the dev or prod schema")

spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.sql(f"""
    UPDATE {catalog}.{schema}.ingestion_ledger
    SET published_checksum = checksum, published_at = current_timestamp()
    WHERE status = 'complete' AND NOT (checksum <=> published_checksum)
""")
health = spark.table(f"{catalog}.{schema}.mart_pipeline_health").first()
dbutils.notebook.exit(json.dumps(health.asDict(), default=str))
