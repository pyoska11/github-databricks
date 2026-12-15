# /// script
# requires-python = ">=3.12"
# dependencies = ["databricks-sdk==0.176.0"]
# ///
"""Capture project ledger, Bronze fingerprints and, when present, Gold counts."""

import argparse
import json
import sys
from pathlib import Path

from databricks.sdk import WorkspaceClient

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from benchmarks.phase0.snapshot import query


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("section", nargs="?", choices=["bronze", "gold"], default="bronze")
    parser.add_argument("--target", choices=["dev", "prod"], default="dev")
    args = parser.parse_args()
    client = WorkspaceClient(profile="DEFAULT")
    statements = {
        "ledger": """
            SELECT source_hour, status, attempts, checksum, compressed_bytes, source_rows,
                   bronze_rows, quarantine_rows, event_counts, error_category, run_id,
                   round(duration_seconds, 3) AS duration_seconds
            FROM github_activity.dev.ingestion_ledger ORDER BY source_hour
        """,
        "bronze": """
            SELECT source_hour, event_type, count(*) AS rows, count(DISTINCT event_id) AS events,
                   cast(sum(cast(xxhash64(*) AS DECIMAL(38, 0))) AS STRING) AS fingerprint
            FROM github_activity.dev.bronze GROUP BY ALL ORDER BY source_hour, event_type
        """,
    }
    if args.section == "gold":
        statements.update(
            {
                "silver": """
                SELECT source_hour, count(*) AS events,
                       cast(sum(cast(xxhash64(*) AS DECIMAL(38, 0))) AS STRING) AS fingerprint
                FROM github_activity.dev.silver_events GROUP BY ALL ORDER BY source_hour
            """,
                "gold": """
                SELECT hour_utc, count(*) AS repositories, sum(events) AS events,
                       cast(sum(cast(xxhash64(*) AS DECIMAL(38, 0))) AS STRING) AS fingerprint
                FROM github_activity.dev.fact_repo_activity_hourly GROUP BY ALL ORDER BY hour_utc
            """,
                "coverage": """
                SELECT ingestion_status, validated, count(*) AS hours
                FROM github_activity.dev.mart_data_coverage GROUP BY ALL ORDER BY ingestion_status, validated
            """,
            }
        )
    print(
        json.dumps(
            {
                name: query(
                    client, sql.replace("github_activity.dev.", f"github_activity.{args.target}.")
                )
                for name, sql in statements.items()
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
