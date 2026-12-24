"""Short-lived Delta lease lock shared by ledger writers."""

from __future__ import annotations

import time
import uuid
from contextlib import contextmanager

LOCK_ID = 1


def initialize_lock(spark, target):
    """Create the single-row lease table used to serialize ledger writers."""
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {target}.pipeline_lock (
            lock_id INT NOT NULL, owner STRING, acquired_at TIMESTAMP, expires_at TIMESTAMP
        ) USING DELTA
    """)
    spark.sql(f"""
        MERGE INTO {target}.pipeline_lock AS lock
        USING (SELECT {LOCK_ID} AS lock_id) AS input
        ON lock.lock_id = input.lock_id
        WHEN NOT MATCHED THEN INSERT
            (lock_id, owner, acquired_at, expires_at)
        VALUES
            ({LOCK_ID}, CAST(NULL AS STRING), CAST(NULL AS TIMESTAMP), CAST(NULL AS TIMESTAMP))
    """)
    state = spark.sql(f"""
        SELECT count(*) AS total, count_if(owner IS NULL) AS free
        FROM {target}.pipeline_lock
    """).first()
    if state is not None and state.total > 1 and state.free == state.total:
        # Recover a table seeded concurrently on first deployment; never touch an active lease.
        spark.sql(f"""
            INSERT OVERWRITE {target}.pipeline_lock
            VALUES
                ({LOCK_ID}, CAST(NULL AS STRING), CAST(NULL AS TIMESTAMP), CAST(NULL AS TIMESTAMP))
        """)


def try_acquire(spark, target, owner, lease_seconds=120):
    spark.sql(
        f"""
        MERGE INTO {target}.pipeline_lock AS lock
        USING (SELECT {LOCK_ID} AS lock_id) AS input
        ON lock.lock_id = input.lock_id
        WHEN MATCHED AND (lock.owner IS NULL OR lock.expires_at < current_timestamp())
            THEN UPDATE SET
                owner = :owner,
                acquired_at = current_timestamp(),
                expires_at = timestampadd(SECOND, CAST(:lease AS INT), current_timestamp())
        """,
        args={"owner": owner, "lease": int(lease_seconds)},
    )
    state = spark.sql(
        f"""
        SELECT count(*) AS total, count_if(owner = :owner) AS mine
        FROM {target}.pipeline_lock
        """,
        args={"owner": owner},
    ).first()
    return state is not None and state.total == 1 and state.mine == 1


def release_lock(spark, target, owner):
    spark.sql(
        f"""
        UPDATE {target}.pipeline_lock
        SET owner = NULL, acquired_at = NULL, expires_at = NULL
        WHERE lock_id = {LOCK_ID} AND owner = :owner
        """,
        args={"owner": owner},
    )


@contextmanager
def pipeline_lock(
    spark,
    target,
    owner_prefix,
    wait_seconds=60,
    lease_seconds=120,
    poll_seconds=1,
):
    """Acquire the project lease, waiting briefly for a short publication commit."""
    owner = f"{owner_prefix}-{uuid.uuid4().hex[:12]}"
    deadline = time.monotonic() + max(0, wait_seconds)
    while True:
        if try_acquire(spark, target, owner, lease_seconds=lease_seconds):
            break
        if time.monotonic() >= deadline:
            raise RuntimeError(f"Timed out waiting for the project writer lock for {owner_prefix}")
        time.sleep(poll_seconds)
    try:
        yield owner
    finally:
        release_lock(spark, target, owner)
