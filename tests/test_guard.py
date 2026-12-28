import pytest

from github_activity.guard import (
    action_for_trigger,
    enforce_schedule_guard,
    should_pause_schedule,
)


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


class Wrapped:
    def __init__(self, value):
        self.value = value

    def get(self):
        return self.value


class FakeContext:
    def jobId(self):
        return Wrapped("123")

    def triggerType(self):
        return Wrapped("PERIODIC")

    def apiUrl(self):
        return Wrapped("https://workspace.example.com")

    def apiToken(self):
        return Wrapped("secret")


class FakeDbutils:
    def __init__(self):
        context = FakeContext()
        notebook = type("Notebook", (), {"getContext": lambda self: context})()
        get_dbutils = type("GetDbutils", (), {"notebook": lambda self: notebook})()
        entry = type("Entry", (), {"getDbutils": lambda self: get_dbutils})()
        self.notebook = type("NotebookNs", (), {"entry_point": entry})()


class Response:
    def __init__(self, payload=None):
        self.payload = payload or {}

    def raise_for_status(self):
        return None

    def json(self):
        return self.payload


class FakeHttp:
    def __init__(self, runs):
        self.runs = runs
        self.gets = []
        self.posts = []

    def get(self, url, params=None, headers=None, timeout=None):
        self.gets.append((url, params))
        if url.endswith("/runs/list"):
            return Response({"runs": self.runs})
        return Response(
            {
                "settings": {
                    "schedule": {
                        "quartz_cron_expression": "0 50 * * * ?",
                        "timezone_id": "UTC",
                        "pause_status": "UNPAUSED",
                    }
                }
            }
        )

    def post(self, url, headers=None, json=None, timeout=None):
        self.posts.append((url, json))
        return Response()


def test_inline_guard_pauses_periodic_schedule_after_three_failures():
    runs = [run(3, "FAILED"), run(2, "FAILED"), run(1, "FAILED")]
    http = FakeHttp(runs)
    with pytest.raises(RuntimeError, match="Circuit breaker paused job 123"):
        enforce_schedule_guard(
            FakeDbutils(),
            type("Spark", (), {"conf": type("Conf", (), {"get": lambda *_: None})()})(),
            http=http,
        )
    assert http.gets[0][0].endswith("/api/2.2/jobs/runs/list")
    assert http.gets[1][0].endswith("/api/2.2/jobs/get")
    assert http.posts == [
        (
            "https://workspace.example.com/api/2.2/jobs/update",
            {
                "job_id": 123,
                "new_settings": {
                    "schedule": {
                        "quartz_cron_expression": "0 50 * * * ?",
                        "timezone_id": "UTC",
                        "pause_status": "PAUSED",
                    }
                },
            },
        )
    ]


def test_inline_guard_bypasses_manual_repair_and_preserves_schedule():
    http = FakeHttp([run(3, "FAILED"), run(2, "FAILED"), run(1, "FAILED")])
    payload = enforce_schedule_guard(
        FakeDbutils(),
        type("Spark", (), {"conf": type("Conf", (), {"get": lambda *_: None})()})(),
        trigger_type="ONE_TIME",
        http=http,
    )
    assert payload["bypass"] is True
    assert payload["pause"] is False
    assert len(http.gets) == 1
    assert http.posts == []


def test_inline_guard_dry_run_reports_pause_without_mutating_job():
    http = FakeHttp([run(3, "FAILED"), run(2, "FAILED"), run(1, "FAILED")])
    payload = enforce_schedule_guard(
        FakeDbutils(),
        type("Spark", (), {"conf": type("Conf", (), {"get": lambda *_: None})()})(),
        dry_run=True,
        http=http,
    )
    assert payload["pause"] is True
    assert "schedule_paused" not in payload
    assert http.posts == []
