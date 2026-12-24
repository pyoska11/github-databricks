# Databricks notebook source
# ruff: noqa: F821
import json
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path.cwd().parent / "src"))

from github_activity.lock import initialize_lock, pipeline_lock

for name, default in {
    "catalog": "github_activity",
    "schema": "dev",
    "retention_mode": "preview",
    "max_retire_hours": "200",
    "run_id": "",
}.items():
    dbutils.widgets.text(name, default)

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
mode = dbutils.widgets.get("retention_mode")
max_retire_hours = int(dbutils.widgets.get("max_retire_hours"))
run_id = dbutils.widgets.get("run_id")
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
# Active batches/corrections and unpublishable rows are excluded before selection.
candidates = spark.sql(f"""
    SELECT ledger.source_hour, ledger.checksum, ledger.archive_path, ledger.bronze_rows
    FROM {ledger} AS ledger
    WHERE ledger.source = 'opendigger'
      AND ledger.status = 'complete'
      AND ledger.checksum = ledger.published_checksum
      AND ledger.completed_at < current_timestamp() - INTERVAL 7 DAYS
      AND ledger.archive_path IS NOT NULL
      AND NOT EXISTS (
          SELECT 1
          FROM {target}.transform_batch_items AS item
          JOIN {target}.transform_batches AS batch
            ON batch.batch_id = item.batch_id
          WHERE item.source_hour = ledger.source_hour
            AND batch.status IN ('preparing', 'validated')
      )
    ORDER BY ledger.completed_at
    LIMIT {max_retire_hours}
""").collect()

retired = []
skipped = []
if mode == "apply":
    initialize_lock(spark, target)
for row in candidates:
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}-\d{2}", row.source_hour):
        raise ValueError("Unexpected archive hour in the project ingestion ledger")
    if not re.fullmatch(r"[0-9a-f]{64}", row.checksum):
        raise ValueError("Unexpected checksum in the project ingestion ledger")
    archive = volume / f"{row.source_hour}-{row.checksum}.json.gz"
    if str(archive) != row.archive_path:
        raise ValueError("Archive path does not match the project volume and checksum")

    if mode == "preview":
        continue

    with pipeline_lock(
        spark,
        target,
        f"retention-{run_id or 'run'}-{row.source_hour}",
        wait_seconds=60,
        lease_seconds=180,
    ):
        still_eligible = spark.sql(
            f"""
            SELECT ledger.source_hour
            FROM {ledger} AS ledger
            WHERE ledger.source = 'opendigger'
              AND ledger.source_hour = :hour
              AND ledger.status = 'complete'
              AND ledger.checksum = :checksum
              AND ledger.published_checksum = :checksum
              AND ledger.archive_path = :path
              AND ledger.completed_at < current_timestamp() - INTERVAL 7 DAYS
              AND NOT EXISTS (
                  SELECT 1
                  FROM {target}.transform_batch_items AS item
                  JOIN {target}.transform_batches AS batch
                    ON batch.batch_id = item.batch_id
                  WHERE item.source_hour = ledger.source_hour
                    AND batch.status IN ('preparing', 'validated')
              )
            LIMIT 1
            """,
            args={
                "hour": row.source_hour,
                "checksum": row.checksum,
                "path": str(archive),
            },
        ).first()
        if still_eligible is None:
            skipped.append(row.source_hour)
            continue

        # Delete only the exact published archive/checksum; a concurrent correction download
        # writes a different checksum path and all ledger mutations take the same lease.
        archive.unlink(missing_ok=True)
        args = {
            "hour": row.source_hour,
            "checksum": row.checksum,
            "path": str(archive),
        }
        spark.sql(
            f"""
            DELETE FROM {target}.bronze
            WHERE source = 'opendigger' AND source_hour = :hour AND checksum = :checksum
            """,
            args={"hour": row.source_hour, "checksum": row.checksum},
        )
        spark.sql(
            f"""
            UPDATE {ledger}
            SET archive_path = NULL
            WHERE source = 'opendigger' AND source_hour = :hour
              AND checksum = :checksum AND published_checksum = :checksum
              AND archive_path = :path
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
            "skipped_hours": skipped,
        }
    )
)
