"""Check the single-invocation dbt selector, test coverage, and compact bundle topology."""

from __future__ import annotations

import json
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]


def main():
    manifest = json.loads((ROOT / "dbt/target/manifest.json").read_text())
    nodes = manifest.get("nodes", {})
    models = [
        node
        for node in nodes.values()
        if node.get("resource_type") == "model"
        and node.get("package_name") == "github_activity"
        and node.get("config", {}).get("materialized") not in {"ephemeral", "disabled"}
    ]
    data_tests = [
        node
        for node in nodes.values()
        if node.get("resource_type") == "test" and node.get("package_name") == "github_activity"
    ]
    unit_tests = manifest.get("unit_tests") or {
        key: node for key, node in nodes.items() if node.get("resource_type") == "unit_test"
    }
    if len(models) != 10 or len(data_tests) < 32 or len(unit_tests) != 5:
        raise SystemExit(
            "dbt coverage regression: "
            f"models={len(models)} data_tests={len(data_tests)} unit_tests={len(unit_tests)}"
        )
    elementary_models = [
        node
        for node in nodes.values()
        if node.get("resource_type") == "model" and node.get("package_name") == "elementary"
    ]
    operations = [node for node in nodes.values() if node.get("resource_type") == "operation"]
    elementary_hook_names = {
        node.get("name") for node in operations if node.get("package_name") == "elementary"
    }
    if len(elementary_models) != 30 or not {
        "elementary-on-run-start-0",
        "elementary-on-run-end-0",
    }.issubset(elementary_hook_names):
        raise SystemExit(
            "Elementary package coverage mismatch: "
            f"models={len(elementary_models)} hooks={sorted(elementary_hook_names)}"
        )
    layers = {
        "silver": {"silver_observations", "silver_events"},
        "gold": {
            "dim_repository",
            "fact_repo_activity_hourly",
            "fact_repo_activity_daily",
            "mart_data_coverage",
            "mart_event_type_hourly",
            "mart_pipeline_health",
            "mart_pr_issue_activity",
            "mart_repo_trending",
        },
    }
    for layer, expected_names in layers.items():
        actual_names = {
            node["name"]
            for node in models
            if Path(node["original_file_path"]).parent.as_posix() == f"models/{layer}"
        }
        if actual_names != expected_names:
            raise SystemExit(f"Medallion layout mismatch for {layer}: {sorted(actual_names)}")
    if list((ROOT / "dbt/models").glob("*.sql")):
        raise SystemExit("Model SQL files must live under models/silver or models/gold")

    bundle = yaml.safe_load((ROOT / "resources/job.yml").read_text())
    jobs = bundle["resources"]["jobs"]
    tasks = [task for job in jobs.values() for task in job["tasks"]]
    if len(jobs) != 3 or len(tasks) != 6:
        raise SystemExit(f"Expected 3 jobs / 6 native tasks, found {len(jobs)} / {len(tasks)}")
    dbt_tasks = [task for task in tasks if "dbt_task" in task]
    if len(dbt_tasks) != 1:
        raise SystemExit(f"Expected one native dbt task, found {len(dbt_tasks)}")
    dbt_task = dbt_tasks[0]
    commands = dbt_task["dbt_task"]["commands"]
    if (
        len(commands) != 2
        or commands[0] != "dbt deps"
        or not commands[1].startswith("dbt build ")
        or "--select" in commands[1]
        or "--exclude package:elementary" not in commands[1]
    ):
        raise SystemExit("Expected locked dependency resolution then one business dbt build")
    command = commands[1]
    for expected in (
        "coverage_start",
        "archive_publication_lag_minutes",
        "source_schema",
        "batch_id",
        "validation_fixture",
    ):
        if expected not in command:
            raise SystemExit(f"dbt build command is missing var {expected}")
    if dbt_task["dbt_task"]["schema"] != "${var.candidate_schema}":
        raise SystemExit("dbt task must build the isolated candidate schema")
    print(
        f"dbt coverage OK: {len(models)} models, {len(data_tests)} data tests, "
        f"{len(unit_tests)} unit tests; compact bundle topology OK: 3 jobs, {len(tasks)} tasks, "
        f"1 native dbt build invocation; Elementary: {len(elementary_models)} package models, "
        "standard start/end hooks"
    )


if __name__ == "__main__":
    main()
