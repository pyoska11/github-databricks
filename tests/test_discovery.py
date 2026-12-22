from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

from github_activity.ingest import discover, scheduled_archive_hour


class Result:
    def __init__(self, rows):
        self.rows = rows

    def collect(self):
        return self.rows

    def first(self):
        return self.rows[0] if self.rows else None


class Spark:
    def __init__(self, recoverable=(), known=(), scheduled=None):
        self.recoverable = recoverable
        self.known = known
        self.scheduled = scheduled
        self.statements = []

    def sql(self, statement, args):
        self.statements.append((statement, args))
        if "SELECT status, checksum" in statement:
            return Result([self.scheduled] if self.scheduled else [])
        rows = self.recoverable if "status IN" in statement else self.known
        return Result([SimpleNamespace(source_hour=hour) for hour in rows])


NOW = datetime(2026, 12, 15, 12, 55, tzinfo=UTC)


def test_stable_schedule_trigger_selects_archive_after_fifty_minute_lag():
    assert scheduled_archive_hour("2026-12-15T15:50:00Z", 50) == "2026-12-15-14"
    assert scheduled_archive_hour("2026-12-15T15:50:00.000", 50) == "2026-12-15-14"
    assert discover(
        Spark(),
        "github_activity.dev",
        "2026-12-15-00",
        12,
        1,
        "",
        NOW,
        scheduled_time="2026-12-15T15:50:00Z",
        publication_lag_minutes=50,
    ) == ["2026-12-15-14"]


def test_scheduled_run_skips_published_hour_and_recovers_oldest_durable_gap():
    spark = Spark(
        recoverable=["2026-12-10-01", "2026-12-14-08"],
        scheduled=SimpleNamespace(
            status="complete",
            checksum="abc",
            published_checksum="abc",
            next_attempt_at=None,
        ),
    )
    assert discover(
        spark,
        "github_activity.dev",
        "2026-12-10-00",
        12,
        1,
        "",
        NOW,
        scheduled_time="2026-12-15T15:50:00Z",
    ) == ["2026-12-10-01"]
    assert len(spark.statements) == 2


def test_scheduled_run_falls_back_to_missing_hour_inside_bounded_window():
    spark = Spark(
        known=["2026-12-15-10", "2026-12-15-11"],
        scheduled=SimpleNamespace(
            status="complete",
            checksum="abc",
            published_checksum="abc",
            next_attempt_at=None,
        ),
    )
    assert discover(
        spark,
        "github_activity.dev",
        "2026-12-15-00",
        3,
        1,
        "",
        NOW,
        scheduled_time="2026-12-15T15:50:00Z",
    ) == ["2026-12-15-09"]


def test_scheduled_run_defers_pending_hour_until_backoff_expires():
    spark = Spark(
        known=["2026-12-15-11"],
        scheduled=SimpleNamespace(
            status="pending",
            checksum=None,
            published_checksum=None,
            next_attempt_at=datetime(2026, 12, 15, 13, 0),
        ),
    )
    assert (
        discover(
            spark,
            "github_activity.dev",
            "2026-12-10-00",
            1,
            1,
            "",
            NOW,
            scheduled_time="2026-12-15T15:50:00Z",
        )
        == []
    )


def test_recovery_prioritizes_durable_old_pending_gap_outside_lookback():
    spark = Spark(recoverable=["2026-12-10-01", "2026-12-14-08"])
    hours = discover(
        spark,
        "github_activity.dev",
        "2026-12-15-00",
        12,
        1,
        "",
        NOW,
        recovery_mode="recover",
    )
    assert hours == ["2026-12-10-01"]
    assert len(spark.statements) == 1


def test_recovery_discovers_only_one_missing_hour_inside_bounded_window():
    spark = Spark(known=["2026-12-15-08", "2026-12-15-10"])
    hours = discover(
        spark,
        "github_activity.dev",
        "2026-12-15-00",
        4,
        1,
        "",
        NOW,
        recovery_mode="recover",
    )
    assert hours == ["2026-12-15-09"]


def test_explicit_replay_requires_finalized_hour():
    with pytest.raises(ValueError, match="finalized"):
        discover(Spark(), "github_activity.dev", "2026-12-15-00", 12, 1, "2026-12-15-12", NOW)


def test_discovery_keeps_the_one_archive_cap():
    with pytest.raises(ValueError, match="one archive per run"):
        discover(Spark(), "github_activity.dev", "2026-12-15-00", 12, 2, "", NOW)
