# Databricks notebook source
# ruff: noqa: F821
import json
import sys
from pathlib import Path

import requests

sys.path.insert(0, str(Path.cwd().parent / "src"))

from github_activity.guard import action_for_trigger, should_pause_schedule

for name, default in {
    "job_id": "",
    "trigger_type": "",
    "threshold": "3",
    "dry_run": "false",
}.items():
    dbutils.widgets.text(name, default)


def _context_value(getter):
    try:
        value = getter()
        value = value.get() if hasattr(value, "get") else value
        return str(value) if value else None
    except Exception:  # noqa: BLE001 - optional runtime context fields differ by compute
        return None


import os

context = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
job_id = dbutils.widgets.get("job_id").strip()
if not job_id:
    job_id = _context_value(context.jobId) or ""
trigger_type = dbutils.widgets.get("trigger_type").strip()
threshold = int(dbutils.widgets.get("threshold"))
dry_run = dbutils.widgets.get("dry_run").lower() == "true"
host = None
for candidate in (
    _context_value(context.apiUrl),
    _context_value(context.browserHostName),
    _context_value(lambda: spark.conf.get("spark.databricks.workspaceUrl", None)),
    os.environ.get("DATABRICKS_HOST"),
):
    if candidate:
        host = candidate.rstrip("/")
        break
if not host:
    raise RuntimeError("Unable to resolve the Databricks workspace host for the schedule guard")
if not host.startswith("http"):
    host = f"https://{host}"
token = (
    _context_value(context.apiToken)
    or os.environ.get("DATABRICKS_TOKEN")
    or os.environ.get("DATABRICKS_OAUTH_TOKEN")
)
if not token:
    raise RuntimeError("Unable to resolve a Databricks API token for the schedule guard")
headers = {"Authorization": f"Bearer {token}"}
response = requests.get(
    f"{host}/api/2.2/jobs/runs/list",
    params={"job_id": job_id, "limit": 15},
    headers=headers,
    timeout=30,
)
response.raise_for_status()
runs = response.json().get("runs", [])
decision = should_pause_schedule(runs, threshold=threshold, limit=15)
action = action_for_trigger(trigger_type, decision)
payload = {
    "job_id": job_id,
    "trigger_type": trigger_type,
    "dry_run": dry_run,
    "consecutive_failures": decision["consecutive_failures"],
    "threshold": threshold,
    "pause": action["pause"],
    "bypass": action["bypass"],
    "recent_runs": decision["recent_runs"],
}
if action["pause"]:
    job = requests.get(
        f"{host}/api/2.2/jobs/get",
        params={"job_id": job_id},
        headers=headers,
        timeout=30,
    )
    job.raise_for_status()
    schedule = (job.json().get("settings") or {}).get("schedule") or {}
    if not dry_run:
        update = requests.post(
            f"{host}/api/2.2/jobs/update",
            headers=headers,
            json={
                "job_id": int(job_id),
                "new_settings": {
                    "schedule": {
                        "quartz_cron_expression": schedule.get("quartz_cron_expression"),
                        "timezone_id": schedule.get("timezone_id", "UTC"),
                        "pause_status": "PAUSED",
                    }
                },
            },
            timeout=30,
        )
        update.raise_for_status()
        payload["schedule_paused"] = True
    if not dry_run:
        raise RuntimeError(
            f"Circuit breaker paused job {job_id} after "
            f"{decision['consecutive_failures']} consecutive failed runs"
        )
dbutils.notebook.exit(json.dumps(payload))
