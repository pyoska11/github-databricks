"""Circuit breaker decisions for repeatedly failing scheduled jobs."""

from __future__ import annotations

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
