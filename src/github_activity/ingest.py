"""Bounded OpenDigger ingestion into project-scoped Unity Catalog tables."""

import json
import re
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

from github_activity.archive import archive_url, download, error_category, session

SOURCE = "opendigger"
EVENT_TYPES = ("WatchEvent", "ForkEvent", "PullRequestEvent", "IssuesEvent")
HOUR_FORMAT = "%Y-%m-%d-%H"
EVENT_SCHEMA = """
id STRING, type STRING, created_at STRING,
repo STRUCT<id: BIGINT, name: STRING>,
payload STRUCT<action: STRING, pull_request: STRUCT<merged: BOOLEAN>>,
_corrupt_record STRING
"""


def hour_key(hour):
    value = datetime.strptime(hour, HOUR_FORMAT)
    if value.strftime(HOUR_FORMAT) != hour:
        raise ValueError("Use YYYY-MM-DD-HH UTC for an archive hour")
    return value.replace(tzinfo=UTC)


def namespace(catalog, schema):
    if catalog != "github_activity" or not re.fullmatch(r"(dev|prod)", schema):
        raise ValueError("Expected github_activity and the dev or prod schema")
    return f"{catalog}.{schema}"


def initialize(spark, target):
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {target}.ingestion_ledger (
            source STRING NOT NULL, source_hour STRING NOT NULL, url STRING NOT NULL,
            status STRING NOT NULL, attempts INT NOT NULL, checksum STRING,
            published_checksum STRING, archive_path STRING, compressed_bytes BIGINT,
            source_rows BIGINT, bronze_rows BIGINT, quarantine_rows BIGINT,
            event_counts MAP<STRING, BIGINT>, run_id STRING, error_category STRING,
            error_message STRING, started_at TIMESTAMP, completed_at TIMESTAMP,
            updated_at TIMESTAMP, published_at TIMESTAMP, duration_seconds DOUBLE
        ) USING DELTA
    """)
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {target}.bronze (
            source STRING, source_hour STRING, checksum STRING, event_id STRING,
            event_type STRING, event_time TIMESTAMP, repo_id BIGINT, repo_name STRING,
            action STRING, merged BOOLEAN, raw_payload STRING,
            quarantine_reason STRING, malformed_record STRING
        ) USING DELTA
    """)


def discover(spark, target, start_hour, lookback_hours, limit, replay, now):
    if not 1 <= lookback_hours <= 48 or limit != 1:
        raise ValueError("The benchmark pilot allows one archive per run and a 1–48 hour lookback")
    cutoff = (now - timedelta(minutes=20)).replace(minute=0, second=0, microsecond=0)
    if replay:
        if hour_key(replay) >= cutoff:
            raise ValueError("Replay requires a finalized archive hour")
        return [replay]
    first = max(hour_key(start_hour), cutoff - timedelta(hours=lookback_hours))
    recoverable = [
        row.source_hour
        for row in spark.sql(
            f"""
            SELECT source_hour
            FROM {target}.ingestion_ledger
            WHERE source = :source
              AND (status IN ('pending', 'failed')
                   OR (status = 'running' AND updated_at < current_timestamp() - INTERVAL 60 MINUTES))
              AND source_hour < :cutoff
            ORDER BY source_hour
            LIMIT {limit}
        """,
            args={
                "source": SOURCE,
                "cutoff": cutoff.strftime(HOUR_FORMAT),
            },
        ).collect()
    ]
    known = {
        row.source_hour
        for row in spark.sql(
            f"""
            SELECT source_hour FROM {target}.ingestion_ledger
            WHERE source = :source AND source_hour >= :first
            AND (status = 'complete' OR updated_at >= current_timestamp() - INTERVAL 60 MINUTES)
        """,
            args={"source": SOURCE, "first": first.strftime(HOUR_FORMAT)},
        ).collect()
    }
    hours = [
        (first + timedelta(hours=offset)).strftime(HOUR_FORMAT)
        for offset in range(int((cutoff - first).total_seconds() // 3600))
    ]
    eligible = [hour for hour in hours if hour not in known]
    return list(dict.fromkeys([*recoverable, *eligible]))[:limit]


def write_bronze(spark, target, hour, archive):
    from pyspark.sql import functions as F

    records = spark.read.text(str(archive.path)).select(
        "value", F.from_json("value", EVENT_SCHEMA).alias("event")
    )
    malformed = F.col("event._corrupt_record").isNotNull() | F.col("event.type").isNull()
    distribution = {
        row.kind: row["count"]
        for row in records.select(
            F.when(malformed, F.lit("(malformed)")).otherwise(F.col("event.type")).alias("kind")
        )
        .groupBy("kind")
        .count()
        .collect()
    }
    if sum(distribution.values()) != archive.event_count:
        raise ValueError("Spark row count differs from the OpenDigger manifest")
    retained = records.where(malformed | F.col("event.type").isin(*EVENT_TYPES))
    event_time = F.expr("try_cast(event.created_at as timestamp)")
    reason = (
        F.when(malformed, "malformed_event")
        .when(F.col("event.id").isNull(), "missing_event_id")
        .when(F.col("event.repo.id").isNull(), "missing_repo_id")
        .when(event_time.isNull(), "invalid_event_time")
    )
    bronze = retained.select(
        F.lit(SOURCE).alias("source"),
        F.lit(hour).alias("source_hour"),
        F.lit(archive.checksum).alias("checksum"),
        F.col("event.id").alias("event_id"),
        F.col("event.type").alias("event_type"),
        event_time.alias("event_time"),
        F.col("event.repo.id").alias("repo_id"),
        F.col("event.repo.name").alias("repo_name"),
        F.col("event.payload.action").alias("action"),
        F.col("event.payload.pull_request.merged").alias("merged"),
        F.get_json_object("value", "$.payload").alias("raw_payload"),
        reason.alias("quarantine_reason"),
        F.when(malformed, F.col("value")).alias("malformed_record"),
    )
    bronze.write.mode("overwrite").option(
        "replaceWhere", f"source = '{SOURCE}' AND source_hour = '{hour}'"
    ).saveAsTable(f"{target}.bronze")
    stats = spark.sql(
        f"""
        SELECT count(*) AS rows, count_if(quarantine_reason IS NOT NULL) AS quarantined
        FROM {target}.bronze WHERE source = :source AND source_hour = :hour
    """,
        args={"source": SOURCE, "hour": hour},
    ).first()
    return distribution, stats.rows, stats.quarantined


def ingest(spark, target, hour, run_id):
    keys = {"source": SOURCE, "hour": hour, "run_id": run_id, "url": archive_url(hour)}
    spark.sql(
        f"""
        MERGE INTO {target}.ingestion_ledger AS ledger
        USING (SELECT :source AS source, :hour AS source_hour) AS input
        ON ledger.source = input.source AND ledger.source_hour = input.source_hour
        WHEN MATCHED THEN UPDATE SET status = 'running', attempts = ledger.attempts + 1,
            run_id = :run_id, started_at = current_timestamp(), updated_at = current_timestamp(),
            error_category = NULL, error_message = NULL, duration_seconds = NULL,
            completed_at = NULL
        WHEN NOT MATCHED THEN INSERT
            (source, source_hour, url, status, attempts, run_id, started_at, updated_at)
        VALUES (:source, :hour, :url, 'running', 1, :run_id, current_timestamp(), current_timestamp())
    """,
        args=keys,
    )
    started = time.monotonic()
    volume = Path("/Volumes") / target.replace(".", "/") / "archives"
    try:
        with session() as client:
            archive = download(client, hour, volume)
        distribution, rows, quarantined = write_bronze(spark, target, hour, archive)
    except Exception as error:
        category = error_category(error)
        spark.sql(
            f"""
            UPDATE {target}.ingestion_ledger
            SET status = :status, error_category = :category, error_message = :message,
                duration_seconds = :duration, updated_at = current_timestamp()
            WHERE source = :source AND source_hour = :hour
        """,
            args={
                "source": SOURCE,
                "hour": hour,
                "category": category,
                "message": str(error)[:1000],
                "status": "pending" if category == "not_published" else "failed",
                "duration": time.monotonic() - started,
            },
        )
        if category == "not_published":
            return {"source_hour": hour, "status": "pending"}
        raise
    spark.sql(
        f"""
        UPDATE {target}.ingestion_ledger
        SET status = 'complete', checksum = :checksum, archive_path = :path,
            compressed_bytes = :bytes, source_rows = :source_rows, bronze_rows = :bronze_rows,
            quarantine_rows = :quarantined, event_counts = from_json(:counts, 'MAP<STRING, BIGINT>'),
            completed_at = current_timestamp(), updated_at = current_timestamp(),
            duration_seconds = :duration
        WHERE source = :source AND source_hour = :hour
    """,
        args={
            "source": SOURCE,
            "hour": hour,
            "checksum": archive.checksum,
            "path": str(archive.path),
            "bytes": archive.bytes,
            "source_rows": archive.event_count,
            "bronze_rows": rows,
            "quarantined": quarantined,
            "counts": json.dumps(distribution),
            "duration": time.monotonic() - started,
        },
    )
    return {
        "source_hour": hour,
        "status": "complete",
        "bronze_rows": rows,
        "quarantine_rows": quarantined,
    }
