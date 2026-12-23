"""Stable transform batch identifiers and candidate validation transitions."""

from __future__ import annotations

import re

BATCH_ID = re.compile(r"^batch-[A-Za-z0-9_-]{1,120}$")
HOUR_FORMAT = "%Y-%m-%d-%H"


def batch_id_for_run(run_id):
    value = str(run_id or "").strip()
    if not value:
        raise ValueError("A Lakeflow run ID is required to create a transform batch")
    batch = f"batch-{value}"
    if not BATCH_ID.fullmatch(batch):
        raise ValueError("Transform batch ID contains unsupported characters")
    return batch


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
        if not re.fullmatch(r"[0-9a-f]{64}", checksum or ""):
            raise ValueError(f"Invalid checksum in transform batch for {hour}")
        pairs.append((hour, checksum))
    for hour, checksum in pairs:
        row = ledger_rows.get(hour)
        if row is None:
            raise ValueError(f"Ledger row disappeared for batch hour {hour}")
        if row.get("status") != "complete" or row.get("checksum") != checksum:
            raise ValueError(f"Ledger snapshot changed for batch hour {hour}")
    return pairs
