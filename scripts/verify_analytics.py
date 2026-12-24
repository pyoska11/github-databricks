# /// script
# requires-python = ">=3.12"
# dependencies = ["databricks-sdk==0.176.0"]
# ///
"""Verify dashboard datasets and compare native Genie results to warehouse SQL."""

import argparse
import json
import re
import sys
from datetime import timedelta
from pathlib import Path

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import DatabricksError

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from benchmarks.phase0.snapshot import query


def bind_dashboard_parameters(statement, parameters):
    """Bind dashboard parameter markers to their default (unbounded) selection."""
    for parameter in parameters:
        keyword = re.escape(parameter["keyword"])
        if parameter.get("complexType") != "RANGE":
            raise ValueError(f"Unsupported dashboard parameter: {parameter}")
        statement = re.sub(rf":{keyword}\.min\b", "NULL", statement)
        statement = re.sub(rf":{keyword}\.max\b", "NULL", statement)
        statement = re.sub(rf":{keyword}\b", "NULL", statement)
    return statement


def verify_dashboard(client, dashboard_id, target):
    published = client.lakeview.get_published(dashboard_id)
    if not published.revision_create_time:
        raise RuntimeError(f"Dashboard {dashboard_id} has no published revision")
    dashboard = json.loads(client.lakeview.get(dashboard_id).serialized_dashboard)
    for dataset in dashboard["datasets"]:
        statement = bind_dashboard_parameters(
            "".join(dataset["queryLines"]), dataset.get("parameters", [])
        )
        result = query(
            client,
            statement,
            catalog="github_activity",
            schema=target,
        )
        yield {"dataset": dataset["name"], **result}


def comparable_rows(rows):
    def normalize(value):
        if isinstance(value, str) and re.fullmatch(r"\d{4}-\d{2}-\d{2}T00:00:00(?:\.0+)?Z?", value):
            return value[:10]
        return value

    return sorted([[normalize(value) for value in row] for row in rows], key=str)


def evaluate_genie(client, space_id, case_numbers, target):
    cases = json.loads((ROOT / "assets/genie_evaluation.json").read_text())
    for number, case in enumerate(cases, 1):
        if case_numbers and number not in case_numbers:
            continue
        expected = query(
            client, case["sql"].replace("github_activity.dev.", f"github_activity.{target}.")
        )
        row = {"case": number, "question": case["question"], "expected": expected}
        try:
            message = client.genie.start_conversation_and_wait(
                space_id, case["question"], timeout=timedelta(seconds=100)
            )
            row.update(conversation_id=message.conversation_id, message_id=message.id)
            row["text"] = [item.text.content for item in message.attachments or [] if item.text]
            attachments = [item for item in message.attachments or [] if item.query]
            actual_rows = []
            for attachment in attachments:
                result = client.genie.get_message_attachment_query_result(
                    space_id, message.conversation_id, message.id, attachment.attachment_id
                ).statement_response
                actual_rows.append(
                    {
                        "sql": attachment.query.query,
                        "statement_id": result.statement_id,
                        "rows": (result.result.data_array or []) if result.result else None,
                    }
                )
            row["actual"] = actual_rows
            expected_values = comparable_rows([list(value.values()) for value in expected["rows"]])
            row["exact_match"] = (
                len(actual_rows) == 1
                and actual_rows[0]["rows"] is not None
                and comparable_rows(actual_rows[0]["rows"]) == expected_values
            )
        except (DatabricksError, TimeoutError) as error:
            row["error"] = str(error)
        yield row
        if row.get("error") and ("QUOTA" in row["error"].upper() or "429" in row["error"]):
            break


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("resource", choices=["dashboard", "genie"])
    parser.add_argument("id")
    parser.add_argument("--target", choices=["dev", "prod"], default="dev")
    parser.add_argument("--case", type=int, action="append", help="Evaluate selected case numbers")
    args = parser.parse_args()
    client = WorkspaceClient(profile="DEFAULT")
    entries = (
        verify_dashboard(client, args.id, args.target)
        if args.resource == "dashboard"
        else evaluate_genie(client, args.id, args.case, args.target)
    )
    for entry in entries:
        print(json.dumps(entry), flush=True)


if __name__ == "__main__":
    main()
