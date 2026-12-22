import json
from pathlib import Path

import yaml
from generate_job_tasks import render_tasks, topological_order, transitive_reduction

ROOT = Path(__file__).resolve().parents[1]


def load_job():
    bundle = yaml.safe_load((ROOT / "resources/job.yml").read_text())
    return bundle["resources"]["jobs"]["github_activity"]


def manifest():
    return json.loads((ROOT / "dbt/target/manifest.json").read_text())


def test_generated_tasks_match_manifest_and_use_one_build_per_model():
    job_tasks = load_job()["tasks"]
    generated = [
        task for task in job_tasks if task["task_key"].startswith(("build_", "cross_model_"))
    ]
    assert generated == render_tasks(manifest())
    builds = [task for task in generated if task["task_key"].startswith("build_")]
    models = [
        node
        for node in manifest()["nodes"].values()
        if node.get("resource_type") == "model"
        and node.get("config", {}).get("materialized") not in {"ephemeral", "disabled"}
    ]
    assert len(builds) == len(models) == 10
    assert all(
        len(task["dbt_task"]["commands"]) == 1
        and task["dbt_task"]["commands"][0].startswith("dbt build --select ")
        for task in builds
    )
    assert not any(task["task_key"].startswith(("run_", "test_", "unit_")) for task in job_tasks)

    commands = [task["dbt_task"]["commands"][0] for task in generated]
    for test in manifest()["nodes"].values():
        if test.get("resource_type") != "test":
            continue
        selector = (
            f"path:{test['original_file_path']}"
            if test.get("original_file_path", "").startswith("tests/")
            else f"test_name:{test['name']}"
        )
        assert sum(selector in command for command in commands) == 1


def test_cross_model_tests_run_once_after_referenced_models_and_publish_is_terminal():
    tasks = {task["task_key"]: task for task in load_job()["tasks"]}
    generated = render_tasks(manifest())
    cross = [task for task in generated if task["task_key"] == "cross_model_validation"]
    assert len(cross) == 1
    command = cross[0]["dbt_task"]["commands"][0]
    refs = set()
    selectors = []
    for test in manifest()["nodes"].values():
        if test.get("resource_type") != "test":
            continue
        parents = [
            manifest()["nodes"][parent]["name"]
            for parent in test.get("depends_on", {}).get("nodes", [])
            if parent in manifest()["nodes"]
            and manifest()["nodes"][parent].get("resource_type") == "model"
            and manifest()["nodes"][parent].get("config", {}).get("materialized")
            not in {"ephemeral", "disabled"}
        ]
        if len(set(parents)) > 1:
            selector = (
                f"path:{test['original_file_path']}"
                if test.get("original_file_path", "").startswith("tests/")
                else f"test_name:{test['name']}"
            )
            selectors.append(selector)
            refs.update(parents)
    assert len(selectors) == len(set(selectors))
    assert all(command.count(selector) == 1 for selector in selectors)
    cross_deps = {dep["task_key"] for dep in cross[0].get("depends_on", [])}
    assert "work_gate" in cross_deps

    graph = {
        key: {dep["task_key"] for dep in task.get("depends_on", [])} for key, task in tasks.items()
    }
    topological_order(graph)
    reachable = {}
    for key in tasks:
        reachable[key] = set(graph[key])
        for parent in graph[key]:
            reachable[key].update(reachable.get(parent, set()))
    assert all(f"build_{name}" in reachable["cross_model_validation"] for name in refs)
    publish = graph["publish"]
    model_keys = {key for key in tasks if key.startswith("build_")}
    leaves = {
        key
        for key in model_keys
        if not any(key in parents for name, parents in graph.items() if name in model_keys)
    }
    assert publish == leaves | {"cross_model_validation"}
    assert all(
        f"build_{name}" in reachable[f"build_{child}"]
        for child, parents in _model_edges(manifest()).items()
        for name in parents
    )


def _model_edges(parsed):
    nodes = parsed["nodes"]
    model_ids = {
        key
        for key, node in nodes.items()
        if node.get("resource_type") == "model"
        and node.get("config", {}).get("materialized") not in {"ephemeral", "disabled"}
    }
    from generate_job_tasks import materialized_parents

    return {
        nodes[key]["name"]: materialized_parents(key, nodes, {x: nodes[x] for x in model_ids})
        for key in model_ids
    }


def test_transitive_reduction_preserves_reachability_and_removes_redundant_edges():
    graph = {"a": set(), "b": {"a"}, "c": {"a"}, "d": {"a", "b", "c"}}
    reduced = transitive_reduction(graph)
    assert reduced["d"] == {"b", "c"}
    assert topological_order(reduced) == ["a", "b", "c", "d"]


def test_job_uses_bounded_schedule_and_paused_prod():
    bundle = yaml.safe_load((ROOT / "databricks.yml").read_text())
    assert bundle["variables"]["schedule_cron"]["default"] == "0 0 4 * * ?"
    assert bundle["variables"]["schedule_state"]["default"] == "PAUSED"
    assert bundle["variables"]["archive_publication_lag_minutes"]["default"] == "50"
    assert bundle["variables"]["max_hours"]["default"] == "1"
    assert bundle["targets"]["dev"]["variables"]["schedule_cron"] == "0 50 0,6,12,18 * * ?"
    assert bundle["targets"]["dev"]["variables"]["schedule_state"] == "UNPAUSED"
    job = load_job()
    assert job["max_concurrent_runs"] == 1
    assert bundle["targets"]["prod"]["variables"]["schedule_cron"] == "0 0 4 * * ?"
    assert bundle["targets"]["prod"]["variables"]["schedule_state"] == "PAUSED"
