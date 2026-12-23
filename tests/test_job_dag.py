import json
from pathlib import Path

import yaml
from generate_job_tasks import render_tasks, topological_order, transitive_reduction

ROOT = Path(__file__).resolve().parents[1]


def load_jobs():
    bundle = yaml.safe_load((ROOT / "resources/job.yml").read_text())
    return bundle["resources"]["jobs"]


def load_transform_job():
    return load_jobs()["github_activity_transform"]


def manifest():
    return json.loads((ROOT / "dbt/target/manifest.json").read_text())


def test_generated_tasks_match_manifest_and_use_one_build_per_model():
    job_tasks = load_transform_job()["tasks"]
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
        and task["dbt_task"]["schema"] == "${var.candidate_schema}"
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


def test_cross_model_tests_run_once_after_referenced_models_and_validation_binds_publish():
    tasks = {task["task_key"]: task for task in load_transform_job()["tasks"]}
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
    assert "transform_gate" in cross_deps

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
    model_keys = {key for key in tasks if key.startswith("build_")}
    leaves = {
        key
        for key in model_keys
        if not any(key in parents for name, parents in graph.items() if name in model_keys)
    }
    assert graph["validate_candidate"] == leaves | {"cross_model_validation"}
    assert graph["publish"] == {"validate_candidate"}
    assert all(
        f"build_{name}" in reachable[f"build_{child}"]
        for child, parents in _model_edges(manifest()).items()
        for name in parents
    )
    assert all("transform_gate" in reachable[f"build_{name}"] for name in _model_edges(manifest()))
    assert {"publish"} <= reachable["refresh_published_models"]
    assert "publish" in reachable["retention"]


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


def test_jobs_use_hourly_ingest_separate_transform_and_paused_prod():
    bundle = yaml.safe_load((ROOT / "databricks.yml").read_text())
    variables = bundle["variables"]
    assert variables["schedule_cron_ingest"]["default"] == "0 50 * * * ?"
    assert variables["schedule_cron_transform"]["default"] == "0 15 0,4,8,12,16,20 * * ?"
    assert variables["schedule_state_ingest"]["default"] == "PAUSED"
    assert variables["schedule_state_transform"]["default"] == "PAUSED"
    assert variables["archive_publication_lag_minutes"]["default"] == "60"
    assert variables["max_hours"]["default"] == "1"
    dev = bundle["targets"]["dev"]["variables"]
    assert dev["schedule_cron_ingest"] == "0 50 * * * ?"
    assert dev["schedule_state_ingest"] == "UNPAUSED"
    assert dev["schedule_state_transform"] == "UNPAUSED"
    assert dev["candidate_schema"] == "dev_candidate"
    prod = bundle["targets"]["prod"]["variables"]
    assert prod["schedule_cron_ingest"] == "0 50 * * * ?"
    assert prod["schedule_state_ingest"] == "PAUSED"
    assert prod["schedule_state_transform"] == "PAUSED"
    assert prod["candidate_schema"] == "prod_candidate"

    jobs = load_jobs()
    ingest_job = jobs["github_activity"]
    transform_job = jobs["github_activity_transform"]
    assert ingest_job["max_concurrent_runs"] == 1
    assert transform_job["max_concurrent_runs"] == 1
    ingest_keys = [task["task_key"] for task in ingest_job["tasks"]]
    assert ingest_keys == ["schedule_guard", "ingest", "bronze_validation"]
    assert all("dbt_task" not in task for task in ingest_job["tasks"])
    parameters = {param["name"]: param["default"] for param in ingest_job["parameters"]}
    assert "publication_lag_minutes" not in parameters
    assert "publication_lag_minutes" not in {param["name"] for param in transform_job["parameters"]}
    ingest_task = ingest_job["tasks"][1]
    assert (
        ingest_task["notebook_task"]["base_parameters"]["publication_lag_minutes"]
        == "${var.archive_publication_lag_minutes}"
    )
    for task in transform_job["tasks"]:
        if "dbt_task" in task:
            for command in task["dbt_task"]["commands"]:
                assert "${var.archive_publication_lag_minutes}" in command
                assert "source_schema" in command


def test_candidate_and_publish_scripts_are_batch_scoped():
    publish = (ROOT / "notebooks/publish.py").read_text()
    assert 'batch_id = dbutils.widgets.get("batch_id")' in publish
    assert "NOT (checksum <=> published_checksum)" not in publish.split("UPDATE")[0]
    assert "transform_batch_items" in publish
    assert "validated = true" in publish
    validate = (ROOT / "notebooks/validate_candidate.py").read_text()
    assert "candidate_schema" in validate
    assert "transform_batch_items" in validate
    prepare = (ROOT / "notebooks/prepare_batch.py").read_text()
    assert "CREATE OR REPLACE TABLE" in prepare and "CLONE" in prepare
    assert "publication_scope" in prepare
