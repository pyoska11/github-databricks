"""Circuit breaker decisions and inline enforcement for scheduled jobs."""

from __future__ import annotations

import os

import requests

TERMINAL_LIFECYCLE = {"TERMINATED"}


def completed_runs(runs, limit=10):
    """Return completed job runs ordered newest first for breaker evaluation."""
    completed = []
    for run in runs:
        status = run.get("status") or {}
        if status.get("lifecycle_state") not in TERMINAL_LIFECYCLE:
            continue
        completed.append(run)
        if len(completed) >= limit:
            break
    return completed


def consecutive_deterministic_failures(runs, limit=10):
    """Count consecutive terminal FAILED runs from the newest completed run."""
    failures = 0
    for run in completed_runs(runs, limit=limit):
        result = (run.get("status") or {}).get("result_state")
        if result == "FAILED":
            failures += 1
            continue
        break
    return failures


def should_pause_schedule(runs, threshold=3, limit=10):
    if not 2 <= threshold <= 5:
        raise ValueError("Failure threshold must be between 2 and 5 consecutive runs")
    recent = completed_runs(runs, limit=limit)
    failures = consecutive_deterministic_failures(recent, limit=limit)
    evidence = [
        {
            "run_id": run.get("run_id"),
            "result_state": (run.get("status") or {}).get("result_state"),
            "trigger": run.get("trigger"),
        }
        for run in recent[: max(threshold, 3)]
    ]
    return {
        "pause": failures >= threshold,
        "consecutive_failures": failures,
        "threshold": threshold,
        "recent_runs": evidence,
    }


def action_for_trigger(trigger_type, decision):
    """Manual/repair executions are allowed to recover a paused schedule."""
    trigger = (trigger_type or "").upper()
    if trigger != "PERIODIC":
        return {
            "pause": False,
            "bypass": True,
            "trigger_type": trigger,
            "decision": decision,
        }
    return {
        "pause": decision["pause"],
        "bypass": False,
        "trigger_type": trigger,
        "decision": decision,
    }


def _context_value(getter):
    try:
        value = getter()
        value = value.get() if hasattr(value, "get") else value
        return str(value) if value else None
    except Exception:  # noqa: BLE001 - optional runtime context fields differ by compute
        return None


def enforce_schedule_guard(
    dbutils,
    spark,
    job_id="",
    trigger_type="",
    threshold=3,
    dry_run=False,
    http=requests,
    wait_seconds=30,
):
    """Pause a periodic job schedule after repeated failures; bypass manual repairs.

    Runs inline at the start of scheduled tasks so no separate guard task is needed.
    """
    threshold = int(threshold)
    context = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
    resolved_job_id = (job_id or "").strip() or (_context_value(lambda: context.jobId()) or "")
    if not resolved_job_id:
        raise RuntimeError("Unable to resolve the job ID for the schedule guard")
    resolved_trigger = (trigger_type or "").strip() or (
        _context_value(lambda: context.triggerType()) or ""
    )
    host = None
    for candidate in (
        _context_value(lambda: context.apiUrl()),
        _context_value(lambda: context.browserHostName()),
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
        _context_value(lambda: context.apiToken())
        or os.environ.get("DATABRICKS_TOKEN")
        or os.environ.get("DATABRICKS_OAUTH_TOKEN")
    )
    if not token:
        raise RuntimeError("Unable to resolve a Databricks API token for the schedule guard")
    headers = {"Authorization": f"Bearer {token}"}
    response = http.get(
        f"{host}/api/2.2/jobs/runs/list",
        params={"job_id": resolved_job_id, "limit": 15},
        headers=headers,
        timeout=30,
    )
    response.raise_for_status()
    runs = response.json().get("runs", [])
    decision = should_pause_schedule(runs, threshold=threshold, limit=15)
    action = action_for_trigger(resolved_trigger, decision)
    payload = {
        "job_id": resolved_job_id,
        "trigger_type": resolved_trigger,
        "dry_run": bool(dry_run),
        "consecutive_failures": decision["consecutive_failures"],
        "threshold": threshold,
        "pause": action["pause"],
        "bypass": action["bypass"],
        "recent_runs": decision["recent_runs"],
    }
    if action["pause"]:
        job = http.get(
            f"{host}/api/2.2/jobs/get",
            params={"job_id": resolved_job_id},
            headers=headers,
            timeout=30,
        )
        job.raise_for_status()
        schedule = (job.json().get("settings") or {}).get("schedule") or {}
        if not dry_run:
            update = http.post(
                f"{host}/api/2.2/jobs/update",
                headers=headers,
                json={
                    "job_id": int(resolved_job_id),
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
                f"Circuit breaker paused job {resolved_job_id} after "
                f"{decision['consecutive_failures']} consecutive failed runs"
            )
    return payload
