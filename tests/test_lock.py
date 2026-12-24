import pytest

from github_activity import lock as lock_module
from github_activity.lock import pipeline_lock, release_lock, try_acquire


class Result:
    def __init__(self, row):
        self.row = row

    def first(self):
        return self.row


class Spark:
    def __init__(self, state=None):
        self.state = state
        self.statements = []
        self.args = []

    def sql(self, statement, args=None):
        self.statements.append(statement)
        self.args.append(args)
        if "SELECT count(*) AS total, count_if(owner = :owner) AS mine" in statement:
            return Result(self.state)
        return Result(None)


def test_try_acquire_only_updates_free_or_expired_lease_and_verifies_owner():
    spark = Spark(state=type("State", (), {"total": 1, "mine": 1})())
    assert try_acquire(spark, "github_activity.dev", "owner-a", lease_seconds=45) is True
    merge = spark.statements[0]
    assert "WHEN MATCHED AND (lock.owner IS NULL OR lock.expires_at < current_timestamp())" in merge
    assert "timestampadd(SECOND, CAST(:lease AS INT), current_timestamp())" in merge
    assert spark.args[0] == {"owner": "owner-a", "lease": 45}
    assert spark.args[1] == {"owner": "owner-a"}

    busy = Spark(state=type("State", (), {"total": 1, "mine": 0})())
    assert try_acquire(busy, "github_activity.dev", "owner-b") is False

    duplicate = Spark(state=type("State", (), {"total": 2, "mine": 1})())
    assert try_acquire(duplicate, "github_activity.dev", "owner-c") is False


def test_release_only_clears_own_owner():
    spark = Spark()
    release_lock(spark, "github_activity.dev", "owner-a")
    assert "WHERE lock_id = 1 AND owner = :owner" in spark.statements[0]
    assert spark.args[0] == {"owner": "owner-a"}


def test_pipeline_lock_retries_until_acquired_and_releases_on_exception(monkeypatch):
    attempts = []
    releases = []

    def try_acquire(spark, target, owner, lease_seconds=120):
        attempts.append((owner, lease_seconds))
        return len(attempts) == 2

    monkeypatch.setattr(lock_module, "try_acquire", try_acquire)
    monkeypatch.setattr(
        lock_module, "release_lock", lambda spark, target, owner: releases.append(owner)
    )
    monkeypatch.setattr(lock_module.time, "sleep", lambda _: None)

    with (
        pytest.raises(RuntimeError, match="boom"),
        pipeline_lock(
            Spark(),
            "github_activity.dev",
            "publish-batch",
            wait_seconds=10,
            lease_seconds=300,
        ) as owner,
    ):
        assert owner.startswith("publish-batch-")
        assert len(attempts) == 2
        raise RuntimeError("boom")
    assert releases == [attempts[-1][0]]
    assert all(lease == 300 for _, lease in attempts)


def test_pipeline_lock_times_out_when_lease_stays_busy(monkeypatch):
    times = iter([0.0, 0.0, 5.0, 5.0])
    monkeypatch.setattr(lock_module, "try_acquire", lambda *args, **kwargs: False)
    monkeypatch.setattr(lock_module, "release_lock", lambda *args, **kwargs: None)
    monkeypatch.setattr(lock_module.time, "monotonic", lambda: next(times))
    monkeypatch.setattr(lock_module.time, "sleep", lambda _: None)
    with (
        pytest.raises(RuntimeError, match="Timed out waiting for the project writer lock"),
        pipeline_lock(Spark(), "github_activity.dev", "prepare-batch", wait_seconds=1),
    ):
        pass
