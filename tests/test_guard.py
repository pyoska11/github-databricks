import pytest

from github_activity.guard import action_for_trigger, should_pause_schedule


def run(run_id, state, lifecycle="TERMINATED"):
    return {"run_id": run_id, "status": {"lifecycle_state": lifecycle, "result_state": state}}


def test_circuit_breaker_pauses_after_three_consecutive_failed_runs():
    runs = [run(4, "FAILED"), run(3, "FAILED"), run(2, "FAILED"), run(1, "SUCCESS")]
    decision = should_pause_schedule(runs, threshold=3)
    assert decision["pause"] is True
    assert decision["consecutive_failures"] == 3


def test_circuit_breaker_resets_after_success_or_running_run():
    runs = [
        run(5, None, lifecycle="RUNNING"),
        run(4, "FAILED"),
        run(3, "FAILED"),
        run(2, "SUCCESS"),
    ]
    decision = should_pause_schedule(runs, threshold=2)
    assert decision["pause"] is True
    assert decision["consecutive_failures"] == 2
    reset = [run(4, "SUCCESS"), run(3, "FAILED"), run(2, "FAILED")]
    assert should_pause_schedule(reset, threshold=2)["pause"] is False


def test_manual_repair_bypasses_schedule_pause():
    decision = {"pause": True, "consecutive_failures": 3, "threshold": 3, "recent_runs": []}
    assert action_for_trigger("PERIODIC", decision)["pause"] is True
    assert action_for_trigger("ONE_TIME", decision)["pause"] is False
    assert action_for_trigger("ONE_TIME", decision)["bypass"] is True


def test_circuit_breaker_threshold_bounds():
    with pytest.raises(ValueError, match="2 and 5"):
        should_pause_schedule([], threshold=1)
    with pytest.raises(ValueError, match="2 and 5"):
        should_pause_schedule([], threshold=6)
