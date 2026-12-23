"""Render compact per-model Lakeflow dbt build tasks from the parsed manifest."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
START = "        # BEGIN GENERATED DBT TASKS\n"
END = "        # END GENERATED DBT TASKS\n"
VALIDATION_START = "            # BEGIN GENERATED VALIDATION DEPENDENCIES\n"
VALIDATION_END = "            # END GENERATED VALIDATION DEPENDENCIES\n"


def render_tasks(manifest: dict) -> list[dict]:
    nodes = manifest["nodes"]
    models = {
        node_id: node
        for node_id, node in nodes.items()
        if node.get("resource_type") == "model"
        and node.get("config", {}).get("materialized") not in {"ephemeral", "disabled"}
    }
    model_parents = {
        node["name"]: materialized_parents(node_id, nodes, models)
        for node_id, node in models.items()
    }
    model_order = topological_order(model_parents)
    reduced_parents = transitive_reduction(model_parents)

    cross_tests = []
    model_tests = {model: [] for model in model_order}
    assigned_tests: set[str] = set()
    for test in nodes.values():
        if test.get("resource_type") != "test":
            continue
        parents = {
            nodes[dependency]["name"]
            for dependency in test.get("depends_on", {}).get("nodes", [])
            if dependency in models
        }
        if not parents:
            raise ValueError(f"Data test has no materialized model parent: {test['name']}")
        if len(parents) == 1:
            selector = (
                f"path:{test['original_file_path']}"
                if test.get("original_file_path", "").startswith("tests/")
                else f"test_name:{test['name']}"
            )
            if selector in assigned_tests:
                raise ValueError(f"Ambiguous model test selector: {selector}")
            assigned_tests.add(selector)
            model_tests[next(iter(parents))].append(selector)
            continue  # Source-referencing singular SQL tests need explicit selection.
        if test.get("original_file_path", "").startswith("tests/"):
            selector = f"path:{test['original_file_path']}"
        else:
            selector = f"test_name:{test['name']}"
        if selector in assigned_tests:
            raise ValueError(f"Ambiguous cross-model test selector: {selector}")
        assigned_tests.add(selector)
        cross_tests.append((selector, parents))

    tasks = []
    roots = {name for name, parents in reduced_parents.items() if not parents}
    for model in model_order:
        dependencies = [f"build_{parent}" for parent in sorted(reduced_parents[model])]
        if model in roots:
            dependencies.append("transform_gate")
        tasks.append(
            dbt_task(
                task_key=f"build_{model}",
                command=(
                    f"dbt build --select {model} {' '.join(sorted(model_tests[model]))} "
                    "--indirect-selection cautious "
                    f'--vars \'{{"coverage_start":"${{var.start_hour}}",'
                    f'"archive_publication_lag_minutes":${{var.archive_publication_lag_minutes}},'
                    f'"source_schema":"${{bundle.target}}"}}\''
                ),
                dependencies=sorted(dependencies),
                timeout=540,
            )
        )

    if cross_tests:
        cross_parents = set().union(*(parents for _, parents in cross_tests))
        minimal_cross_parents = remove_redundant_parents(cross_parents, model_parents)
        selectors = " ".join(selector for selector, _ in sorted(cross_tests))
        dependencies = [f"build_{name}" for name in sorted(minimal_cross_parents)]
        dependencies.append("transform_gate")
        tasks.append(
            dbt_task(
                task_key="cross_model_validation",
                command=(
                    f"dbt test --select {selectors} --indirect-selection cautious "
                    f'--vars \'{{"coverage_start":"${{var.start_hour}}",'
                    f'"archive_publication_lag_minutes":${{var.archive_publication_lag_minutes}},'
                    f'"source_schema":"${{bundle.target}}"}}\''
                ),
                dependencies=dependencies,
                timeout=540,
            )
        )

    return tasks


def materialized_parents(node_id: str, nodes: dict, models: dict) -> set[str]:
    """Resolve refs through ephemeral models to their materialized ancestors."""
    result = set()
    pending = list(nodes[node_id].get("depends_on", {}).get("nodes", []))
    visited = set()
    while pending:
        dependency = pending.pop()
        if dependency in visited or dependency not in nodes:
            continue
        visited.add(dependency)
        if dependency in models:
            result.add(nodes[dependency]["name"])
        elif nodes[dependency].get("resource_type") == "model":
            pending.extend(nodes[dependency].get("depends_on", {}).get("nodes", []))
    return result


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


def ancestor_map(parents: dict[str, set[str]]) -> dict[str, set[str]]:
    ancestors = {}
    for model in topological_order(parents):
        ancestors[model] = set(parents[model])
        for parent in parents[model]:
            ancestors[model].update(ancestors[parent])
    return ancestors


def remove_redundant_parents(parents: set[str], graph: dict[str, set[str]]) -> set[str]:
    ancestors = ancestor_map(graph)
    return {
        parent
        for parent in parents
        if not any(parent in ancestors[other] for other in parents if other != parent)
    }


def transitive_reduction(parents: dict[str, set[str]]) -> dict[str, set[str]]:
    return {
        model: remove_redundant_parents(upstream, parents) for model, upstream in parents.items()
    }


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
            "schema": "${var.candidate_schema}",
            "commands": [command],
        },
    }
    if dependencies:
        task["depends_on"] = [
            {"task_key": dependency, "outcome": "true"}
            if dependency == "transform_gate"
            else {"task_key": dependency}
            for dependency in dependencies
        ]
    return task


def update_resource(manifest_path: Path, resource_path: Path, check: bool = False) -> bool:
    manifest = json.loads(manifest_path.read_text())
    tasks = render_tasks(manifest)
    content = resource_path.read_text()
    generated = yaml.safe_dump(tasks, sort_keys=False, indent=2, width=1200).rstrip()
    generated = "".join(f"        {line}\n" for line in generated.splitlines())
    content = replace_section(content, START, END, generated)

    model_parents = {
        node["name"]: materialized_parents(node_id, manifest["nodes"], model_nodes(manifest))
        for node_id, node in model_nodes(manifest).items()
    }
    reduced = transitive_reduction(model_parents)
    validation_dependencies = sorted(
        f"build_{name}"
        for name, parents in reduced.items()
        if not any(name in p for p in reduced.values())
    )
    if any(task["task_key"] == "cross_model_validation" for task in tasks):
        validation_dependencies.append("cross_model_validation")
    generated_validation = "".join(
        f"            - task_key: {task_key}\n" for task_key in sorted(validation_dependencies)
    )
    updated = replace_section(content, VALIDATION_START, VALIDATION_END, generated_validation)
    if check:
        return resource_path.read_text() == updated
    resource_path.write_text(updated)
    return True


def model_nodes(manifest: dict) -> dict:
    return {
        node_id: node
        for node_id, node in manifest["nodes"].items()
        if node.get("resource_type") == "model"
        and node.get("config", {}).get("materialized") not in {"ephemeral", "disabled"}
    }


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
