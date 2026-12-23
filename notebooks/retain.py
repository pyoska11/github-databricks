# Databricks notebook source
# ruff: noqa: F821
import json
import re
from pathlib import Path

dbutils.widgets.text("catalog", "github_activity")
dbutils.widgets.text("schema", "dev")
dbutils.widgets.text("retention_mode", "preview")
dbutils.widgets.text("max_retire_hours", "100")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
mode = dbutils.widgets.get("retention_mode")
max_retire_hours = int(dbutils.widgets.get("max_retire_hours"))
if (
    catalog != "github_activity"
    or schema not in {"dev", "prod"}
    or mode not in {"preview", "apply"}
    or not 1 <= max_retire_hours <= 1000
):
    raise ValueError(
        "Expected the project catalog, a dev or prod schema, preview or apply mode, "
        "and a 1–1000 hour retention cap"
    )

target = f"{catalog}.{schema}"
ledger = f"{target}.ingestion_ledger"
volume = Path("/Volumes") / catalog / schema / "archives"
spark.conf.set("spark.sql.session.timeZone", "UTC")

# Path clearing is the durable retirement marker. The checksum and counters remain for coverage.
candidates = spark.sql(f"""
    SELECT source_hour, checksum, archive_path, bronze_rows
    FROM {ledger}
    WHERE source = 'opendigger' AND status = 'complete'
      AND checksum = published_checksum AND completed_at < current_timestamp() - INTERVAL 7 DAYS
      AND archive_path IS NOT NULL
    ORDER BY completed_at
    LIMIT {max_retire_hours}
""").collect()

retired = []
for row in candidates:
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}-\d{2}", row.source_hour):
        raise ValueError("Unexpected archive hour in the project ingestion ledger")
    if not re.fullmatch(r"[0-9a-f]{64}", row.checksum):
        raise ValueError("Unexpected checksum in the project ingestion ledger")
    archive = volume / f"{row.source_hour}-{row.checksum}.json.gz"
    if str(archive) != row.archive_path:
        raise ValueError("Archive path does not match the project volume and checksum")

    if mode == "apply":
        # File deletion is idempotent. Bronze and the marker are finalized in that order.
        for version in volume.glob(f"{row.source_hour}-*.json.gz"):
            if re.fullmatch(rf"{row.source_hour}-[0-9a-f]{{64}}\.json\.gz", version.name):
                version.unlink(missing_ok=True)
        args = {"hour": row.source_hour, "checksum": row.checksum}
        spark.sql(
            f"""
                DELETE FROM {target}.bronze
                WHERE source = 'opendigger' AND source_hour = :hour AND checksum = :checksum
            """,
            args=args,
        )
        spark.sql(
            f"""
                UPDATE {ledger} SET archive_path = NULL
                WHERE source = 'opendigger' AND source_hour = :hour AND checksum = :checksum
            """,
            args=args,
        )
        retired.append(row.source_hour)

dbutils.notebook.exit(
    json.dumps(
        {
            "mode": mode,
            "max_retire_hours": max_retire_hours,
            "eligible_hours": [row.source_hour for row in candidates],
            "eligible_bronze_rows": sum(row.bronze_rows for row in candidates),
            "retired_hours": retired,
        }
    )
)
