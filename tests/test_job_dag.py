import json
from pathlib import Path

import yaml
from generate_job_tasks import render_tasks, topological_order

ROOT = Path(__file__).resolve().parents[1]


def load_job():
    bundle = yaml.safe_load((ROOT / "resources/job.yml").read_text())
    return bundle["resources"]["jobs"]["github_activity"]


def test_generated_tasks_match_current_dbt_manifest():
    manifest = json.loads((ROOT / "dbt/target/manifest.json").read_text())
    job = load_job()
    generated = [
        task for task in job["tasks"] if task["task_key"].startswith(("run_", "test_", "unit_"))
    ]
    assert generated == render_tasks(manifest)


def test_model_runs_wait_for_model_validation_and_tests_are_nonempty():
    job = load_job()
    tasks = {task["task_key"]: task for task in job["tasks"]}
    manifest = json.loads((ROOT / "dbt/target/manifest.json").read_text())
    models = {
        node_id: node
        for node_id, node in manifest["nodes"].items()
        if node.get("resource_type") == "model"
        and node.get("config", {}).get("materialized") not in {"ephemeral", "disabled"}
    }
    names = {node["name"]: node_id for node_id, node in models.items()}
    for model, node_id in names.items():
        run = tasks[f"run_{model}"]
        test = tasks[f"test_{model}"]
        run_command = run["dbt_task"]["commands"]
        test_command = test["dbt_task"]["commands"]
        assert len(run_command) == len(test_command) == 1
        assert run_command[0].startswith(f"dbt run --select {model} ")
        assert "--indirect-selection cautious" in test_command[0]
        assert "--exclude test_type:unit" in test_command[0]
        assert test_command[0].startswith("dbt test --select ")
        assert {d["task_key"] for d in test.get("depends_on", [])} >= {f"run_{model}"}
        for dependency in models[node_id].get("depends_on", {}).get("nodes", []):
            if dependency in models:
                upstream = models[dependency]["name"]
                assert f"test_{upstream}" in {d["task_key"] for d in run.get("depends_on", [])}


def test_dbt_test_nodes_and_unit_tests_are_each_selected_once():
    tasks = [
        task for task in load_job()["tasks"] if task["task_key"].startswith(("test_", "unit_"))
    ]
    commands = [task["dbt_task"]["commands"][0] for task in tasks]
    manifest = json.loads((ROOT / "dbt/target/manifest.json").read_text())
    for test in manifest["nodes"].values():
        if test.get("resource_type") == "test" and test.get("original_file_path", "").startswith(
            "tests/"
        ):
            selector = f"path:{test['original_file_path']}"
            assert sum(selector in command for command in commands) == 1
    for test in manifest.get("unit_tests", {}).values():
        selector = f"test_type:unit,test_name:{test['name']}"
        assert sum(selector in command for command in commands) == 1


def test_task_dependencies_are_acyclic_and_publish_waits_for_all_models():
    tasks = {task["task_key"]: task for task in load_job()["tasks"]}
    dependencies = {
        key: {item["task_key"] for item in task.get("depends_on", [])}
        for key, task in tasks.items()
    }
    assert all(parent in tasks for parents in dependencies.values() for parent in parents)
    topological_order(dependencies)
    publish_dependencies = dependencies["publish"]
    assert publish_dependencies == {key for key in tasks if key.startswith("test_")}
