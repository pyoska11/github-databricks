"""Stable transform batch identifiers and publication preconditions."""

from __future__ import annotations

import re

BATCH_ID = re.compile(r"^batch-[A-Za-z0-9_-]{1,120}$")
HOUR_FORMAT = "%Y-%m-%d-%H"
CHECKSUM = re.compile(r"^[0-9a-f]{64}$")


def batch_id_for_run(run_id):
    value = str(run_id or "").strip()
    if not value:
        raise ValueError("A Lakeflow run ID is required to create a transform batch")
    batch = f"batch-{value}"
    if not BATCH_ID.fullmatch(batch):
        raise ValueError("Transform batch ID contains unsupported characters")
    return batch


def drop_relation(spark, fqn):
    """Remove an existing table or view so legacy views cannot block table writes."""
    try:
        spark.sql(f"DROP TABLE IF EXISTS {fqn}")
    except Exception as error:
        if "DROP_COMMAND_TYPE_MISMATCH" not in str(error):
            raise
        spark.sql(f"DROP VIEW IF EXISTS {fqn}")


def ensure_batch_state(spark, target):
    """Upgrade legacy batch items in place to the single batch/hour lifecycle relation."""
    table = f"{target}.transform_batch_items"
    columns = {field.name for field in spark.table(table).schema.fields}
    missing = []
    for name, data_type in (("status", "STRING"),):
        if name not in columns:
            missing.append(f"{name} {data_type}")
    if missing:
        spark.sql(f"ALTER TABLE {table} ADD COLUMNS ({', '.join(missing)})")
    legacy_header = f"{target}.transform_batches"
    header_exists = bool(spark.sql(f"SHOW TABLES IN {target} LIKE 'transform_batches'").collect())
    if header_exists and {"validated", "published"}.issubset(columns):
        spark.sql(f"""
                MERGE INTO {table} AS item
                USING (
                    SELECT old.batch_id, old.source_hour, header.status AS batch_status,
                           old.validated, old.published
                    FROM {table} AS old
                    LEFT JOIN {legacy_header} AS header ON header.batch_id = old.batch_id
                ) AS legacy
                ON item.batch_id = legacy.batch_id AND item.source_hour = legacy.source_hour
                WHEN MATCHED AND item.status IS NULL THEN UPDATE SET
                    item.status = CASE
                        WHEN legacy.batch_status = 'failed' THEN 'failed'
                        WHEN legacy.published THEN 'published'
                        WHEN legacy.validated THEN 'validated'
                        ELSE coalesce(legacy.batch_status, 'preparing')
                    END
            """)
    else:
        spark.sql(f"UPDATE {table} SET status = 'preparing' WHERE status IS NULL")
    missing = spark.sql(f"SELECT count(*) AS n FROM {table} WHERE status IS NULL").first()
    if missing is not None and missing.n:
        raise ValueError(f"Batch status migration is incomplete: {missing.n} rows remain NULL")
    return columns


def validate_snapshot(items, ledger_rows):
    """Return a stable list of (hour, checksum) pairs or raise on snapshot drift."""
    pairs = []
    seen = set()
    for item in items:
        hour = item["source_hour"]
        checksum = item["checksum"]
        if hour in seen:
            raise ValueError(f"Duplicate hour in transform batch: {hour}")
        seen.add(hour)
        if not CHECKSUM.fullmatch(checksum or ""):
            raise ValueError(f"Invalid checksum in transform batch for {hour}")
        pairs.append((hour, checksum))
    for hour, checksum in pairs:
        row = ledger_rows.get(hour)
        if row is None:
            raise ValueError(f"Ledger row disappeared for batch hour {hour}")
        if row.get("status") != "complete" or row.get("checksum") != checksum:
            raise ValueError(f"Ledger snapshot changed for batch hour {hour}")
    return pairs


def validate_candidate_batch(batch_rows, expected_batch):
    """Reject stale repairs when a later prepare replaced the frozen candidate scope."""
    if len(batch_rows) != 1 or batch_rows[0] != expected_batch:
        raise ValueError(f"Fixed candidate schema no longer belongs to batch {expected_batch}")
    return expected_batch


def validate_scope_snapshot(batch_items, published_rows, candidate_rows):
    """Prove the candidate scope is the frozen last-published scope plus batch items."""
    expected = {}
    batch_hours = set()
    for item in batch_items:
        hour = item["source_hour"]
        checksum = item["checksum"]
        if hour in batch_hours:
            raise ValueError(f"Duplicate batch hour in scope: {hour}")
        if not CHECKSUM.fullmatch(checksum or ""):
            raise ValueError(f"Invalid checksum in transform batch for {hour}")
        batch_hours.add(hour)
        expected[hour] = checksum
    for row in published_rows:
        hour = row["source_hour"]
        if hour in batch_hours:
            continue
        checksum = row["published_checksum"]
        if not CHECKSUM.fullmatch(checksum or ""):
            raise ValueError(f"Invalid published checksum for {hour}")
        if hour in expected:
            raise ValueError(f"Duplicate published scope hour: {hour}")
        expected[hour] = checksum
    actual = {}
    for row in candidate_rows:
        hour = row["source_hour"]
        if hour in actual:
            raise ValueError(f"Duplicate candidate scope hour: {hour}")
        checksum = row["published_checksum"]
        if not CHECKSUM.fullmatch(checksum or ""):
            raise ValueError(f"Invalid candidate scope checksum for {hour}")
        actual[hour] = checksum
    if actual != expected:
        missing = sorted(set(expected) - set(actual))
        unexpected = sorted(set(actual) - set(expected))
        changed = sorted(
            hour for hour in set(expected) & set(actual) if expected[hour] != actual[hour]
        )
        raise ValueError(
            "Candidate scope does not match the frozen batch snapshot "
            f"(missing={missing}, unexpected={unexpected}, changed={changed})"
        )
    return expected


def validate_candidate_rows(rows):
    """Defense-in-depth candidate checks retained in publish after dbt validation."""
    if not rows:
        raise ValueError("Transform batch has no candidate rows")
    reconciled = []
    seen = set()
    for row in rows:
        hour = row["source_hour"]
        checksum = row["checksum"]
        if hour in seen:
            raise ValueError(f"Duplicate hour in candidate validation: {hour}")
        seen.add(hour)
        if not CHECKSUM.fullmatch(checksum or ""):
            raise ValueError(f"Invalid checksum in candidate validation for {hour}")
        if row["ledger_status"] != "complete" or row["ledger_checksum"] != checksum:
            raise ValueError(f"Ledger snapshot changed for batch hour {hour}")
        if row["scope_checksum"] != checksum:
            raise ValueError(f"Candidate publication scope does not cover batch hour: {hour}")
        if row["leaked"]:
            raise ValueError(
                f"{row['leaked']} candidate Silver events are outside the candidate scope"
            )
        expected_silver = max((row["bronze_rows"] or 0) - (row["quarantine_rows"] or 0), 0)
        if row["observations"] > expected_silver:
            raise ValueError(f"Candidate Silver observations exceed Bronze for {hour}")
        if not row["coverage_validated"]:
            raise ValueError(f"Candidate coverage does not validate {hour}")
        if row["silver_events"] != row["gold_events"]:
            raise ValueError(f"Candidate Gold hourly metrics do not reconcile for {hour}")
        reconciled.append(
            {
                "source_hour": hour,
                "observations": row["observations"],
                "events": expected_silver,
                "silver_events": row["silver_events"],
                "gold_events": row["gold_events"],
            }
        )
    return reconciled
