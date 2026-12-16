"""Render model-level Lakeflow tasks from the parsed dbt dependency manifest."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
START = "        # BEGIN GENERATED DBT TASKS\n"
END = "        # END GENERATED DBT TASKS\n"
PUBLISH_START = "            # BEGIN GENERATED PUBLISH DEPENDENCIES\n"
PUBLISH_END = "            # END GENERATED PUBLISH DEPENDENCIES\n"


def render_tasks(manifest: dict) -> list[dict]:
    models = {
        node_id: node
        for node_id, node in manifest["nodes"].items()
        if node.get("resource_type") == "model"
        and node.get("config", {}).get("materialized") not in {"ephemeral", "disabled"}
    }
    by_name = {node["name"]: node_id for node_id, node in models.items()}
    model_parents = {}
    for node in models.values():
        model_parents[node["name"]] = {
            manifest["nodes"][dependency]["name"]
            for dependency in node.get("depends_on", {}).get("nodes", [])
            if dependency in models
        }
    model_order = topological_order(model_parents)
    rank = {name: index for index, name in enumerate(model_order)}

    data_tests: dict[str, list[str]] = {name: [] for name in by_name}
    test_parents: dict[str, set[str]] = {name: set() for name in by_name}
    for node in manifest["nodes"].values():
        if node.get("resource_type") != "test":
            continue
        parents = {
            manifest["nodes"][dep]["name"]
            for dep in node.get("depends_on", {}).get("nodes", [])
            if dep in models
        }
        if not parents:
            raise ValueError(f"Data test has no dbt model parent: {node['name']}")
        if len(parents) > 1 and not node.get("original_file_path", "").startswith("tests/"):
            raise ValueError(
                f"Cross-model generic test must be a singular SQL test for precise selection: {node['name']}"
            )
        owner = max(parents, key=lambda name: (rank[name], name))
        if node.get("original_file_path", "").startswith("tests/"):
            data_tests[owner].append(node["original_file_path"])
            test_parents[owner].update(parents - {owner})

    unit_tests: dict[str, list[str]] = {name: [] for name in by_name}
    for test in manifest.get("unit_tests", {}).values():
        model = test["model"]
        if model not in unit_tests:
            raise ValueError(f"Unit test refers to an unmaterialized model: {test['name']}")
        unit_tests[model].append(test["name"])

    tasks: list[dict] = []
    for model in model_order:
        if unit_tests[model]:
            selector = " ".join(
                f"test_type:unit,test_name:{name}" for name in sorted(unit_tests[model])
            )
            tasks.append(
                dbt_task(
                    f"unit_{model}",
                    f'dbt test --select {selector} --vars \'{{"coverage_start":"${{var.start_hour}}"}}\'',
                    [],
                    timeout=240,
                )
            )

        run_dependencies = {f"test_{parent}" for parent in model_parents[model]}
        if unit_tests[model]:
            run_dependencies.add(f"unit_{model}")
        if any(
            dependency not in models
            for dependency in models[by_name[model]].get("depends_on", {}).get("nodes", [])
        ):
            run_dependencies.add("bronze_validation")
        tasks.append(
            dbt_task(
                f"run_{model}",
                f'dbt run --select {model} --vars \'{{"coverage_start":"${{var.start_hour}}"}}\'',
                sorted(run_dependencies),
                timeout=360,
            )
        )

        selectors = [model, *[f"path:{path}" for path in sorted(set(data_tests[model]))]]
        command = (
            f"dbt test --select {' '.join(selectors)} --exclude test_type:unit "
            f'--indirect-selection cautious --vars \'{{"coverage_start":"${{var.start_hour}}"}}\''
        )
        test_dependencies = {f"run_{model}"}
        test_dependencies.update(f"test_{parent}" for parent in test_parents[model])
        tasks.append(dbt_task(f"test_{model}", command, sorted(test_dependencies), timeout=360))

    return tasks


def topological_order(parents: dict[str, set[str]]) -> list[str]:
    pending = {name: set(upstream) for name, upstream in parents.items()}
    ordered: list[str] = []
    while pending:
        ready = sorted(name for name, deps in pending.items() if not deps)
        if not ready:
            raise ValueError("dbt model dependency graph contains a cycle")
        ordered.extend(ready)
        for name in ready:
            pending.pop(name)
        for deps in pending.values():
            deps.difference_update(ready)
    return ordered


def dbt_task(task_key: str, command: str, dependencies: list[str], timeout: int) -> dict:
    task = {
        "task_key": task_key,
        "disable_auto_optimization": True,
        "max_retries": 0,
        "timeout_seconds": timeout,
        "environment_key": "dbt",
        "dbt_task": {
            "source": "WORKSPACE",
            "project_directory": "../dbt",
            "warehouse_id": "${var.warehouse_id}",
            "catalog": "${var.catalog}",
            "schema": "${bundle.target}",
            "commands": [command],
        },
    }
    if dependencies:
        task["depends_on"] = [{"task_key": dependency} for dependency in dependencies]
    return task


def update_resource(manifest_path: Path, resource_path: Path, check: bool = False) -> bool:
    manifest = json.loads(manifest_path.read_text())
    tasks = render_tasks(manifest)
    content = resource_path.read_text()
    generated = yaml.safe_dump(tasks, sort_keys=False, indent=2, width=1200).rstrip()
    generated = "".join(f"        {line}\n" for line in generated.splitlines())
    content = replace_section(content, START, END, generated)
    publish_dependencies = sorted(
        {task["task_key"] for task in tasks if task["task_key"].startswith("test_")}
    )
    generated_publish = "".join(
        f"            - task_key: {task_key}\n" for task_key in publish_dependencies
    )
    updated = replace_section(content, PUBLISH_START, PUBLISH_END, generated_publish)
    if check:
        return content == updated
    resource_path.write_text(updated)
    return True


def replace_section(content: str, start_marker: str, end_marker: str, replacement: str) -> str:
    start = content.index(start_marker) + len(start_marker)
    end = content.index(end_marker, start)
    return content[:start] + replacement + content[end:]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--manifest", type=Path, default=ROOT / "dbt/target/manifest.json")
    parser.add_argument("--resource", type=Path, default=ROOT / "resources/job.yml")
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    current = update_resource(args.manifest, args.resource, check=args.check)
    if args.check and not current:
        raise SystemExit("resources/job.yml is stale; run scripts/generate_job_tasks.py")
    action = "match" if args.check else "updated from"
    print(f"Lakeflow task definitions {action} {args.manifest}")


if __name__ == "__main__":
    main()
