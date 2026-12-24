"""Bounded OpenDigger ingestion into project-scoped Unity Catalog tables."""

import json
import re
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

from github_activity.archive import archive_url, download, error_category, session
from github_activity.lock import initialize_lock, pipeline_lock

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
    if catalog != "github_activity" or not re.fullmatch(r"(dev|prod)(_candidate)?", schema):
        raise ValueError("Expected github_activity and the dev or prod schema")
    return f"{catalog}.{schema}"


def candidate_schema(catalog, schema):
    if catalog != "github_activity" or schema not in {"dev", "prod"}:
        raise ValueError("Expected github_activity and the dev or prod schema")
    return f"{catalog}.{schema}_candidate"


def finalized_hour(now, publication_lag_minutes):
    if not 0 <= publication_lag_minutes <= 180:
        raise ValueError("publication_lag_minutes must be between 0 and 180")
    cutoff = now - timedelta(minutes=publication_lag_minutes)
    return cutoff.replace(minute=0, second=0, microsecond=0) - timedelta(hours=1)


def scheduled_archive_hour(trigger_time, publication_lag_minutes):
    if isinstance(trigger_time, str):
        trigger_time = datetime.fromisoformat(trigger_time)
    if trigger_time.tzinfo is None:
        trigger_time = trigger_time.replace(tzinfo=UTC)
    return finalized_hour(trigger_time.astimezone(UTC), publication_lag_minutes).strftime(
        HOUR_FORMAT
    )


def initialize(spark, target):
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {target}.ingestion_ledger (
            source STRING NOT NULL, source_hour STRING NOT NULL, url STRING NOT NULL,
            status STRING NOT NULL, attempts INT NOT NULL, checksum STRING,
            published_checksum STRING, archive_path STRING, compressed_bytes BIGINT,
            source_rows BIGINT, bronze_rows BIGINT, quarantine_rows BIGINT,
            event_counts MAP<STRING, BIGINT>, run_id STRING, error_category STRING,
            error_message STRING, started_at TIMESTAMP, completed_at TIMESTAMP,
            updated_at TIMESTAMP, published_at TIMESTAMP, duration_seconds DOUBLE,
            next_attempt_at TIMESTAMP
        ) USING DELTA
    """)
    ledger_columns = {
        field.name for field in spark.table(f"{target}.ingestion_ledger").schema.fields
    }
    if "next_attempt_at" not in ledger_columns:
        spark.sql(f"ALTER TABLE {target}.ingestion_ledger ADD COLUMNS (next_attempt_at TIMESTAMP)")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {target}.bronze (
            source STRING, source_hour STRING, checksum STRING, event_id STRING,
            event_type STRING, event_time TIMESTAMP, repo_id BIGINT, repo_name STRING,
            action STRING, merged BOOLEAN, raw_payload STRING,
            quarantine_reason STRING, malformed_record STRING
        ) USING DELTA
    """)
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {target}.transform_batches (
            batch_id STRING NOT NULL, run_id STRING, status STRING NOT NULL,
            item_count INT, created_at TIMESTAMP, validated_at TIMESTAMP,
            published_at TIMESTAMP, error_message STRING
        ) USING DELTA
    """)
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {target}.transform_batch_items (
            batch_id STRING NOT NULL, source STRING NOT NULL, source_hour STRING NOT NULL,
            checksum STRING NOT NULL, validated BOOLEAN NOT NULL, published BOOLEAN NOT NULL,
            created_at TIMESTAMP, published_at TIMESTAMP
        ) USING DELTA
    """)
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {target}.ingestion_gap_state (
            source STRING NOT NULL, cursor_hour STRING NOT NULL, updated_at TIMESTAMP
        ) USING DELTA
    """)
    # Published analytics resolve visibility from the atomic ledger publication state.
    initialize_lock(spark, target)
    # Published analytics always expose the last successfully published checksum,
    # even while a newer archive is pending or a correction fails.
    spark.sql(f"""
        CREATE OR REPLACE VIEW {target}.publication_scope AS
        SELECT source, source_hour, published_checksum
        FROM {target}.ingestion_ledger
        WHERE source = 'opendigger' AND published_checksum IS NOT NULL
    """)
    # Candidate builds use the candidate schema views instead of this empty placeholder.
    spark.sql(f"""
        CREATE OR REPLACE VIEW {target}.batch_items AS
        SELECT CAST(NULL AS STRING) AS source_hour, CAST(NULL AS STRING) AS checksum
        WHERE 1 = 0
    """)


def scheduled_hour_needs_attempt(spark, target, hour, now):
    row = spark.sql(
        f"""
            SELECT status, checksum, published_checksum, next_attempt_at
            FROM {target}.ingestion_ledger
            WHERE source = :source AND source_hour = :hour
            LIMIT 1
        """,
        args={"source": SOURCE, "hour": hour.strftime(HOUR_FORMAT)},
    ).first()
    if row is None:
        return True
    if row.status == "complete" and row.checksum is not None:
        return False
    return row.next_attempt_at is None or row.next_attempt_at.replace(tzinfo=UTC) <= now


def gap_cursor(spark, target, start_hour):
    row = spark.sql(
        f"""
            SELECT cursor_hour
            FROM {target}.ingestion_gap_state
            WHERE source = :source
            LIMIT 1
        """,
        args={"source": SOURCE},
    ).first()
    if row is not None and row.cursor_hour:
        return hour_key(row.cursor_hour)
    return hour_key(start_hour)


def next_gap_cursor(cursor_hour, start_hour, latest_finalized, known_hours):
    first = max(hour_key(cursor_hour), hour_key(start_hour))
    if first > latest_finalized:
        return first
    current = first
    while current <= latest_finalized and current.strftime(HOUR_FORMAT) in known_hours:
        current += timedelta(hours=1)
    return current


def advance_gap_cursor(spark, target, start_hour, latest_finalized):
    cursor = gap_cursor(spark, target, start_hour)
    first = max(cursor, hour_key(start_hour))
    if first <= latest_finalized:
        known = {
            row.source_hour
            for row in spark.sql(
                f"""
                SELECT source_hour FROM {target}.ingestion_ledger
                WHERE source = :source AND source_hour >= :first AND source_hour <= :last
            """,
                args={
                    "source": SOURCE,
                    "first": first.strftime(HOUR_FORMAT),
                    "last": latest_finalized.strftime(HOUR_FORMAT),
                },
            ).collect()
        }
    else:
        known = set()
    next_cursor = next_gap_cursor(
        cursor.strftime(HOUR_FORMAT),
        start_hour,
        latest_finalized,
        known,
    ).strftime(HOUR_FORMAT)
    spark.sql(
        f"""
        MERGE INTO {target}.ingestion_gap_state AS state
        USING (SELECT :source AS source) AS input
        ON state.source = input.source
        WHEN MATCHED THEN UPDATE SET cursor_hour = :cursor, updated_at = current_timestamp()
        WHEN NOT MATCHED THEN INSERT (source, cursor_hour, updated_at)
        VALUES (:source, :cursor, current_timestamp())
        """,
        args={"source": SOURCE, "cursor": next_cursor},
    )
    return next_cursor


def coverage_summary(spark, target, start_hour, latest_finalized):
    first = hour_key(start_hour)
    if first > latest_finalized:
        return {
            "expected_hours": 0,
            "published_hours": 0,
            "missing_hours": 0,
            "pending_hours": 0,
            "failed_hours": 0,
            "awaiting_publication_hours": 0,
            "backlog_hours": 0,
            "availability": 1.0,
        }
    rows = spark.sql(
        f"""
        SELECT source_hour, status, checksum, published_checksum
        FROM {target}.ingestion_ledger
        WHERE source = :source AND source_hour >= :first AND source_hour <= :last
        """,
        args={
            "source": SOURCE,
            "first": first.strftime(HOUR_FORMAT),
            "last": latest_finalized.strftime(HOUR_FORMAT),
        },
    ).collect()
    ledger = {row.source_hour: row for row in rows}
    expected = int((latest_finalized - first).total_seconds() // 3600) + 1
    counts = {
        "published": 0,
        "missing": 0,
        "pending": 0,
        "failed": 0,
        "awaiting": 0,
    }
    current = first
    while current <= latest_finalized:
        hour = current.strftime(HOUR_FORMAT)
        row = ledger.get(hour)
        if row is None:
            counts["missing"] += 1
        elif (
            row.status == "complete"
            and row.checksum is not None
            and row.checksum == row.published_checksum
        ):
            counts["published"] += 1
        elif row.status == "pending":
            counts["pending"] += 1
        elif row.status in {"running", "complete"}:
            counts["awaiting"] += 1
        else:
            counts["failed"] += 1
        current += timedelta(hours=1)
    return {
        "expected_hours": expected,
        "published_hours": counts["published"],
        "missing_hours": counts["missing"],
        "pending_hours": counts["pending"],
        "failed_hours": counts["failed"],
        "awaiting_publication_hours": counts["awaiting"],
        "backlog_hours": expected - counts["published"],
        "availability": round(counts["published"] / expected, 4) if expected else 1.0,
    }


def discover(
    spark,
    target,
    start_hour,
    lookback_hours,
    limit,
    replay,
    now,
    scheduled_time="",
    recovery_mode="scheduled",
    publication_lag_minutes=60,
    force_recheck=False,
):
    if not 1 <= lookback_hours <= 48 or limit != 1:
        raise ValueError(
            "The hourly pilot allows one archive per run and a 1–48 hour recovery window"
        )
    latest_finalized = finalized_hour(now, publication_lag_minutes)
    if replay:
        if hour_key(replay) > latest_finalized:
            raise ValueError("Replay requires a finalized archive hour")
        existing = spark.sql(
            f"""SELECT status, checksum, published_checksum FROM {target}.ingestion_ledger
                WHERE source = :source AND source_hour = :hour LIMIT 1""",
            args={"source": SOURCE, "hour": replay},
        ).first()
        if (
            existing
            and existing.status == "complete"
            and existing.checksum == existing.published_checksum
            and not force_recheck
        ):
            return []
        return [replay]

    first_allowed = hour_key(start_hour)
    if recovery_mode == "scheduled":
        expected = hour_key(scheduled_archive_hour(scheduled_time or now, publication_lag_minutes))
        if expected > latest_finalized:
            raise ValueError("Scheduled archive hour exceeds the latest finalized archive hour")
        if expected >= first_allowed and scheduled_hour_needs_attempt(spark, target, expected, now):
            return [expected.strftime(HOUR_FORMAT)]
    elif recovery_mode != "recover":
        raise ValueError("recovery_mode must be scheduled or recover")

    recoverable = [
        row.source_hour
        for row in spark.sql(
            f"""
            SELECT source_hour
            FROM {target}.ingestion_ledger
            WHERE source = :source AND source_hour <= :last_finalized
              AND (
                    (status IN ('pending', 'failed')
                        AND (next_attempt_at IS NULL OR next_attempt_at <= current_timestamp()))
                    OR (status = 'running'
                        AND updated_at < current_timestamp() - INTERVAL 60 MINUTES
                        AND (next_attempt_at IS NULL OR next_attempt_at <= current_timestamp()))
              )
            ORDER BY source_hour
            LIMIT {limit}
        """,
            args={
                "source": SOURCE,
                "last_finalized": latest_finalized.strftime(HOUR_FORMAT),
            },
        ).collect()
    ]
    if recoverable:
        return list(dict.fromkeys(recoverable))[:limit]

    # Durable gap cursor keeps never-attempted hours recoverable after long downtime.
    cursor = gap_cursor(spark, target, start_hour)
    first = max(first_allowed, cursor)
    if first > latest_finalized:
        return []
    known = {
        row.source_hour
        for row in spark.sql(
            f"""
            SELECT source_hour FROM {target}.ingestion_ledger
            WHERE source = :source AND source_hour >= :first AND source_hour <= :last
        """,
            args={
                "source": SOURCE,
                "first": first.strftime(HOUR_FORMAT),
                "last": latest_finalized.strftime(HOUR_FORMAT),
            },
        ).collect()
    }
    eligible = []
    current = first
    while current <= latest_finalized:
        hour = current.strftime(HOUR_FORMAT)
        if hour not in known:
            eligible.append(hour)
        current += timedelta(hours=1)
    return eligible[:limit]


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


def ingest(spark, target, hour, run_id, replay=False, force_recheck=False, validation_fixture=""):
    if validation_fixture not in {"", "fail"}:
        raise ValueError("validation_fixture must be empty or fail")
    if validation_fixture == "fail" and not target.endswith(".dev"):
        raise ValueError("The controlled validation fixture is restricted to the dev schema")
    existing = spark.sql(
        f"""
        SELECT status, checksum, published_checksum, archive_path
        FROM {target}.ingestion_ledger
        WHERE source = :source AND source_hour = :hour
        LIMIT 1
        """,
        args={"source": SOURCE, "hour": hour},
    ).first()
    if (
        not replay
        and existing
        and existing.status == "complete"
        and existing.checksum is not None
        and existing.checksum != existing.published_checksum
    ):
        path = Path(existing.archive_path) if existing.archive_path else None
        expected_dir = Path("/Volumes") / target.replace(".", "/") / "archives"
        if (
            not path
            or path.parent != expected_dir
            or path.name != f"{hour}-{existing.checksum}.json.gz"
            or not path.is_file()
        ):
            raise FileNotFoundError(f"Completed archive checkpoint is missing for {hour}")
        return {
            "source_hour": hour,
            "status": "complete",
            "reused_checkpoint": True,
            "checksum": existing.checksum,
        }
    published_recheck = (
        force_recheck
        and validation_fixture != "fail"
        and existing is not None
        and existing.status == "complete"
        and existing.checksum is not None
        and existing.checksum == existing.published_checksum
    )
    if published_recheck:
        volume = Path("/Volumes") / target.replace(".", "/") / "archives"
        try:
            with session() as client:
                archive = download(client, hour, volume)
        except Exception as error:  # noqa: BLE001 - classify upstream and transport failures
            category = error_category(error)
            with pipeline_lock(spark, target, f"ingest-recheck-{hour}"):
                spark.sql(
                    f"""
                    UPDATE {target}.ingestion_ledger
                    SET error_category = :category, error_message = :message,
                        updated_at = current_timestamp()
                    WHERE source = :source AND source_hour = :hour
                    """,
                    args={
                        "source": SOURCE,
                        "hour": hour,
                        "category": category,
                        "message": str(error)[:1000],
                    },
                )
            return {
                "source_hour": hour,
                "status": "complete",
                "recheck": "unavailable",
                "error_category": category,
            }
        if archive.checksum == existing.checksum:
            return {
                "source_hour": hour,
                "status": "complete",
                "recheck": "unchanged",
                "checksum": archive.checksum,
            }
        return _record_downloaded_archive(
            spark,
            target,
            hour,
            run_id,
            archive,
            replay=True,
            published_recheck=True,
        )

    _start_attempt(spark, target, hour, run_id)
    started = time.monotonic()
    volume = Path("/Volumes") / target.replace(".", "/") / "archives"
    try:
        with session() as client:
            archive = download(client, hour, volume)
        return _write_and_complete(
            spark, target, hour, archive, started, validation_fixture=validation_fixture
        )
    except Exception as error:
        category = _record_failure(spark, target, hour, error, started)
        if category == "not_published":
            return {"source_hour": hour, "status": "pending"}
        raise


def _record_downloaded_archive(
    spark,
    target,
    hour,
    run_id,
    archive,
    replay=False,
    published_recheck=False,
):
    _start_attempt(spark, target, hour, run_id)
    started = time.monotonic()
    try:
        result = _write_and_complete(spark, target, hour, archive, started)
    except Exception as error:
        _record_failure(spark, target, hour, error, started)
        raise
    if published_recheck:
        result["recheck"] = "corrected"
    return result


def _start_attempt(spark, target, hour, run_id):
    keys = {"source": SOURCE, "hour": hour, "run_id": run_id, "url": archive_url(hour)}
    with pipeline_lock(spark, target, f"ingest-start-{hour}"):
        spark.sql(
            f"""
            MERGE INTO {target}.ingestion_ledger AS ledger
            USING (SELECT :source AS source, :hour AS source_hour) AS input
            ON ledger.source = input.source AND ledger.source_hour = input.source_hour
            WHEN MATCHED THEN UPDATE SET status = 'running', attempts = ledger.attempts + 1,
                run_id = :run_id, started_at = current_timestamp(), updated_at = current_timestamp(),
                error_category = NULL, error_message = NULL, duration_seconds = NULL,
                completed_at = NULL, next_attempt_at = NULL
            WHEN NOT MATCHED THEN INSERT
                (source, source_hour, url, status, attempts, run_id, started_at, updated_at)
            VALUES (:source, :hour, :url, 'running', 1, :run_id, current_timestamp(), current_timestamp())
        """,
            args=keys,
        )


def _record_failure(spark, target, hour, error, started):
    category = error_category(error)
    with pipeline_lock(spark, target, f"ingest-failure-{hour}"):
        spark.sql(
            f"""
            UPDATE {target}.ingestion_ledger
            SET status = :status, error_category = :category, error_message = :message,
                duration_seconds = :duration, updated_at = current_timestamp(),
                next_attempt_at = timestampadd(SECOND,
                    CAST(LEAST(3600, GREATEST(
                        CASE WHEN :category = 'rate_limited' THEN 1800 ELSE 300 END,
                        300 * POW(2, LEAST(attempts - 1, 4))
                    )) AS INT), current_timestamp())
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
    return category


def _write_and_complete(spark, target, hour, archive, started, validation_fixture=""):
    # The ingest task has a 1,200-second hard timeout. A longer lease prevents a slow
    # Delta write from expiring while its writer can still commit.
    with pipeline_lock(spark, target, f"ingest-complete-{hour}", lease_seconds=1500):
        distribution, rows, quarantined = write_bronze(spark, target, hour, archive)
        spark.sql(
            f"""
            UPDATE {target}.ingestion_ledger
            SET status = 'running', checksum = :checksum, archive_path = :path,
                compressed_bytes = :bytes, source_rows = :source_rows, bronze_rows = :bronze_rows,
                quarantine_rows = :quarantined, event_counts = from_json(:counts, 'MAP<STRING, BIGINT>'),
                updated_at = current_timestamp(), next_attempt_at = NULL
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
            },
        )
        validate_ingested(spark, target, [hour], fixture=validation_fixture)
        spark.sql(
            f"""
            UPDATE {target}.ingestion_ledger
            SET status = 'complete', completed_at = current_timestamp(),
                updated_at = current_timestamp(), duration_seconds = :duration
            WHERE source = :source AND source_hour = :hour
            """,
            args={
                "source": SOURCE,
                "hour": hour,
                "duration": time.monotonic() - started,
            },
        )
    return {
        "source_hour": hour,
        "status": "complete",
        "checksum": archive.checksum,
        "bronze_rows": rows,
        "quarantine_rows": quarantined,
    }


def validate_ingested(spark, target, selected_hours, fixture=""):
    """Inline Bronze/source reconciliation replacing the former Bronze task."""
    if fixture not in {"", "fail"}:
        raise ValueError("validation_fixture must be empty or fail")
    if fixture == "fail" and not target.endswith(".dev"):
        raise ValueError("The controlled validation fixture is restricted to the dev schema")
    validated = []
    pending = []
    process_required = False
    for hour in selected_hours:
        row = spark.sql(
            f"""
            SELECT source_hour, checksum, status, bronze_rows, quarantine_rows, archive_path,
                   published_checksum
            FROM {target}.ingestion_ledger
            WHERE source = 'opendigger' AND source_hour = :hour LIMIT 1
            """,
            args={"hour": hour},
        ).first()
        if row is None:
            continue
        if row.status == "pending":
            pending.append(row.source_hour)
            continue
        if row.status not in {"complete", "running"} or not row.checksum or not row.archive_path:
            raise ValueError(f"Ingestion ledger is not ready for validation for {row.source_hour}")
        actual = spark.sql(
            f"""
            SELECT count(*) AS bronze_rows,
                   count_if(quarantine_reason IS NOT NULL) AS quarantine_rows
            FROM {target}.bronze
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
            f"""
            SELECT count(*) AS n FROM {target}.ingestion_ledger
            WHERE source = 'opendigger' AND status = 'complete' AND checksum IS NOT NULL
              AND NOT (checksum <=> published_checksum)
            """
        )
        .first()
        .n
    )
    process_required = process_required or pending_corrections > 0
    if fixture == "fail":
        raise ValueError("Controlled ingestion validation failure fixture")
    return {
        "validated_hours": validated,
        "pending_hours": pending,
        "pending_corrections": pending_corrections,
        "process_required": process_required,
    }
