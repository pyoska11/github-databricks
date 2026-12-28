from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]


def load_jobs():
    bundle = yaml.safe_load((ROOT / "resources/job.yml").read_text())
    return bundle["resources"]["jobs"]


def test_compact_workflow_has_three_jobs_and_six_native_tasks():
    jobs = load_jobs()
    assert list(jobs) == [
        "github_activity",
        "github_activity_transform",
        "github_activity_maintenance",
    ]
    assert [task["task_key"] for task in jobs["github_activity"]["tasks"]] == ["ingest"]
    assert [task["task_key"] for task in jobs["github_activity_transform"]["tasks"]] == [
        "prepare_batch",
        "transform_gate",
        "dbt_build",
        "publish",
    ]
    assert [task["task_key"] for task in jobs["github_activity_maintenance"]["tasks"]] == [
        "retention"
    ]
    assert sum(len(job["tasks"]) for job in jobs.values()) == 6
    for job in jobs.values():
        assert job["max_concurrent_runs"] == 1


def test_transform_uses_one_business_dbt_build_and_blocks_publish_on_failure():
    tasks = {task["task_key"]: task for task in load_jobs()["github_activity_transform"]["tasks"]}
    gate = tasks["transform_gate"]
    assert gate["depends_on"] == [{"task_key": "prepare_batch"}]
    assert gate["condition_task"]["op"] == "EQUAL_TO"
    assert gate["condition_task"]["left"] == "{{tasks.prepare_batch.values.has_work}}"
    assert gate["condition_task"]["right"] == "true"

    dbt = tasks["dbt_build"]
    assert dbt["depends_on"] == [{"task_key": "transform_gate", "outcome": "true"}]
    assert dbt["dbt_task"]["schema"] == "${var.candidate_schema}"
    assert dbt["dbt_task"]["catalog"] == "${var.catalog}"
    assert dbt["dbt_task"]["warehouse_id"] == "${var.warehouse_id}"
    commands = dbt["dbt_task"]["commands"]
    assert commands[0] == "dbt deps"
    assert len(commands) == 2
    command = commands[1]
    assert command.startswith("dbt build ")
    assert "--exclude package:elementary" in command
    for expected in (
        "coverage_start",
        "archive_publication_lag_minutes",
        '"source_schema":"${bundle.target}"',
        "batch_id",
        "tasks.prepare_batch.values.batch_id",
        "validation_fixture",
    ):
        assert expected in command
    assert tasks["publish"]["depends_on"] == [{"task_key": "dbt_build"}]
    publish = tasks["publish"]["notebook_task"]["base_parameters"]
    assert publish["batch_id"] == "{{tasks.prepare_batch.values.batch_id}}"
    assert "environment_key" not in tasks["publish"]
    assert dbt["environment_key"] == "dbt"


def test_elementary_is_pinned_to_a_separate_metadata_schema_with_end_hook():
    package = yaml.safe_load((ROOT / "dbt/packages.yml").read_text())
    assert package["packages"] == [{"package": "elementary-data/elementary", "version": "0.26.1"}]
    project = yaml.safe_load((ROOT / "dbt/dbt_project.yml").read_text())
    assert project["on-run-start"] == ["{{ assert_candidate_batch() }}"]
    assert project["models"]["elementary"]["+schema"] == "elementary"
    profiles = yaml.safe_load((ROOT / "dbt/profiles.yml.example").read_text())
    assert profiles["elementary"]["outputs"]["dev"]["schema"] == "dev_candidate_elementary"
    assert profiles["elementary"]["outputs"]["prod"]["schema"] == "prod_candidate_elementary"


def test_maintenance_is_separate_low_frequency_preview_job_with_capacity():
    jobs = load_jobs()
    maintenance = jobs["github_activity_maintenance"]
    parameters = {item["name"]: item["default"] for item in maintenance["parameters"]}
    assert parameters["retention_mode"] == "preview"
    max_retire = int(parameters["max_retire_hours"])
    assert max_retire >= 24 * 7
    assert max_retire > 24
    retain = maintenance["tasks"][0]["notebook_task"]["base_parameters"]
    assert retain["retention_mode"] == "{{job.parameters.retention_mode}}"
    assert retain["max_retire_hours"] == "{{job.parameters.max_retire_hours}}"
    assert "retention" not in {
        task["task_key"] for task in jobs["github_activity_transform"]["tasks"]
    }


def test_bundle_schedules_match_paused_dev_and_activated_prod_cadence():
    bundle = yaml.safe_load((ROOT / "databricks.yml").read_text())
    variables = bundle["variables"]
    assert variables["schedule_cron_ingest"]["default"] == "0 50 * * * ?"
    assert variables["schedule_cron_transform"]["default"] == "0 15 0,4,8,12,16,20 * * ?"
    assert variables["schedule_cron_maintenance"]["default"] == "0 30 2 * * ?"
    for state in ("ingest", "transform", "maintenance"):
        assert variables[f"schedule_state_{state}"]["default"] == "PAUSED"
    dev = bundle["targets"]["dev"]["variables"]
    assert dev["schedule_state_ingest"] == "PAUSED"
    assert dev["schedule_state_transform"] == "PAUSED"
    assert dev["schedule_state_maintenance"] == "PAUSED"
    assert dev["candidate_schema"] == "dev_candidate"
    prod = bundle["targets"]["prod"]["variables"]
    assert prod["schedule_state_ingest"] == "UNPAUSED"
    assert prod["schedule_state_transform"] == "UNPAUSED"
    assert prod["schedule_state_maintenance"] == "PAUSED"
    assert prod["candidate_schema"] == "prod_candidate"

    jobs = load_jobs()
    ingest_params = {
        item["name"]: item["default"] for item in jobs["github_activity"]["parameters"]
    }
    assert "publication_lag_minutes" not in ingest_params
    ingest_task = jobs["github_activity"]["tasks"][0]["notebook_task"]["base_parameters"]
    assert ingest_task["publication_lag_minutes"] == "${var.archive_publication_lag_minutes}"
    assert ingest_task["job_id"] == "{{job.id}}"
    assert ingest_task["trigger_type"] == "{{job.trigger.type}}"


def test_obsolete_generator_and_validation_tasks_are_removed():
    assert not (ROOT / "scripts/generate_job_tasks.py").exists()
    for obsolete in (
        "notebooks/schedule_guard.py",
        "notebooks/validate_bronze.py",
        "notebooks/validate_candidate.py",
    ):
        assert not (ROOT / obsolete).exists()
    jobs = load_jobs()
    keys = {task["task_key"] for job in jobs.values() for task in job["tasks"]}
    assert not keys & {
        "schedule_guard",
        "bronze_validation",
        "validate_candidate",
        "refresh_published_models",
        "cross_model_validation",
    }


def test_compact_notebooks_preserve_inline_safeguards_and_frozen_candidate_contract():
    ingest = (ROOT / "notebooks/ingest.py").read_text()
    assert "enforce_schedule_guard(" in ingest
    assert "validate_ingested(" in ingest
    prepare = (ROOT / "notebooks/prepare_batch.py").read_text()
    assert "enforce_schedule_guard(" in prepare
    assert "candidate_owner" not in prepare
    assert "ensure_batch_state(spark, target)" in prepare
    assert "drop_relation(" in prepare
    assert "CREATE OR REPLACE TABLE {candidate}.publication_scope AS" in prepare
    assert ".batch_items" not in prepare
    assert "CREATE OR REPLACE VIEW {candidate}.publication_scope" not in prepare
    assert "pipeline_lock(" in prepare
    publish = (ROOT / "notebooks/publish.py").read_text()
    assert "pipeline_lock(" in publish
    assert "validate_candidate_batch(" in publish
    assert "validate_scope_snapshot(" in publish
    assert "validate_candidate_rows(" in publish
    assert publish.index("pipeline_lock(") < publish.index("MERGE INTO {target}.ingestion_ledger")
    retain = (ROOT / "notebooks/retain.py").read_text()
    assert "pipeline_lock(" in retain
    assert "item.status IN ('preparing', 'validated')" in retain
    bundle = yaml.safe_load((ROOT / "resources/job.yml").read_text())
    maintenance = bundle["resources"]["jobs"]["github_activity_maintenance"]
    defaults = {item["name"]: item["default"] for item in maintenance["parameters"]}
    assert defaults["retention_mode"] == "preview"
    assert (ROOT / "dbt/models/silver/silver_observations.sql").exists()
    assert (ROOT / "dbt/models/silver/silver_events.sql").exists()
    assert (ROOT / "dbt/models/gold/mart_data_coverage.sql").exists()
    assert not list((ROOT / "dbt/models").glob("*.sql"))
