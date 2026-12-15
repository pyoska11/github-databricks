# /// script
# requires-python = ">=3.10"
# dependencies = ["databricks-sdk==0.176.0"]
# ///
"""Capture statement IDs, table sizes, counts and content fingerprints."""
import json
import time

from databricks.sdk import WorkspaceClient

WAREHOUSE = "956f28a1a104215e"
SCHEMA = "github_activity.benchmark"


def query(client, statement, **context):
    execution = client.statement_execution.execute_statement(
        warehouse_id=WAREHOUSE, statement=statement, wait_timeout="10s", **context
    )
    deadline = time.monotonic() + 120
    delay = 2
    while execution.status.state.value in {"PENDING", "RUNNING"}:
        if time.monotonic() >= deadline:
            raise TimeoutError(execution.statement_id)
        time.sleep(delay)
        delay = min(delay * 2, 10)
        execution = client.statement_execution.get_statement(execution.statement_id)
    if execution.status.state.value != "SUCCEEDED":
        raise RuntimeError(execution.as_dict())
    return {
        "statement_id": execution.statement_id,
        "rows": [dict(zip(
            [column.name for column in execution.manifest.schema.columns], row
        )) for row in (execution.result.data_array or [])],
    }


def main():
    client = WorkspaceClient(profile="DEFAULT")
    report = {}
    for table, type_column, identity in (
        ("bronze", "type", "id"),
        ("silver", "event_type", "event_id"),
        ("gold", "event_type", None),
    ):
        name = f"{SCHEMA}.{table}"
        measure = "sum(event_count)" if identity is None else f"count(distinct {identity})"
        storage = query(client, f"DESCRIBE DETAIL {name}")
        storage["rows"] = [
            {key: row[key] for key in ("numFiles", "sizeInBytes")}
            for row in storage["rows"]
        ]
        report[table] = {
            "storage": storage,
            "counts": query(client, f"""
                SELECT source_hour, {type_column} AS event_type,
                       count(*) AS rows, {measure} AS events,
                       sum(cast(xxhash64(*) AS DECIMAL(38,0))) AS fingerprint
                FROM {name}
                GROUP BY source_hour, {type_column}
                ORDER BY source_hour, event_type
            """),
        }
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
