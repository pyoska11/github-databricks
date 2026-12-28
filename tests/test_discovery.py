from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

from github_activity.ingest import coverage_summary, discover, scheduled_archive_hour


class Result:
    def __init__(self, rows):
        self.rows = rows

    def collect(self):
        return self.rows

    def first(self):
        return self.rows[0] if self.rows else None


class Spark:
    def __init__(self, recoverable=(), scheduled=None, missing=None, replay=None):
        self.recoverable = recoverable
        self.scheduled = scheduled
        self.missing = missing
        self.replay = replay
        self.statements = []

    def sql(self, statement, args):
        self.statements.append((statement, args))
        if "SELECT status, checksum, published_checksum FROM" in statement:
            return Result([self.replay] if self.replay else [])
        if "SELECT status, checksum, published_checksum, next_attempt_at" in statement:
            return Result([self.scheduled] if self.scheduled else [])
        if "status IN" in statement:
            return Result([SimpleNamespace(source_hour=hour) for hour in self.recoverable])
        if "LEFT ANTI JOIN" in statement:
            return Result([SimpleNamespace(source_hour=self.missing)] if self.missing else [])
        return Result([])


NOW = datetime(2026, 12, 15, 15, 55, tzinfo=UTC)
PUBLISHED = SimpleNamespace(
    status="complete",
    checksum="abc",
    published_checksum="abc",
    next_attempt_at=None,
)


def test_stable_schedule_trigger_prioritizes_newest_hour_before_recovery():
    assert scheduled_archive_hour("2026-12-15T15:50:00Z", 60) == "2026-12-15-13"
    assert scheduled_archive_hour("2026-12-15T15:50:00.000", 60) == "2026-12-15-13"
    spark = Spark(recoverable=["2026-12-10-01"], missing="2026-12-10-00")
    assert discover(
        spark,
        "github_activity.dev",
        "2026-12-10-00",
        12,
        1,
        "",
        NOW,
        scheduled_time="2026-12-15T15:50:00Z",
        publication_lag_minutes=60,
    ) == ["2026-12-15-13"]
    assert len(spark.statements) == 1


def test_published_scheduled_hour_falls_back_to_due_ledger_recovery():
    spark = Spark(
        recoverable=["2026-12-10-01", "2026-12-14-08"],
        scheduled=PUBLISHED,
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


def test_gap_recovery_derives_first_missing_hour_from_bounded_project_window():
    spark = Spark(scheduled=PUBLISHED, missing="2026-12-15-09")
    assert discover(
        spark,
        "github_activity.dev",
        "2026-12-15-00",
        1,
        1,
        "",
        NOW,
        scheduled_time="2026-12-15T15:50:00Z",
    ) == ["2026-12-15-09"]
    statement, args = spark.statements[-1]
    assert "sequence(" in statement and "LEFT ANTI JOIN" in statement
    assert args["first"] == "2026-12-15-00"
    assert args["last"] == "2026-12-15-13"
    assert "ingestion_gap_state" not in statement


def test_gap_scan_is_bounded_by_configured_start_hour_and_latest_finalized():
    spark = Spark(missing="2026-12-15-10")
    assert discover(
        spark,
        "github_activity.dev",
        "2026-12-15-10",
        12,
        1,
        "",
        NOW,
        recovery_mode="recover",
    ) == ["2026-12-15-10"]
    _, args = spark.statements[-1]
    assert args == {"source": "opendigger", "first": "2026-12-15-10", "last": "2026-12-15-13"}


def test_due_pending_recovery_prioritizes_oldest_row_outside_recent_window():
    spark = Spark(recoverable=["2026-12-10-01", "2026-12-14-08"])
    assert discover(
        spark,
        "github_activity.dev",
        "2026-12-15-00",
        1,
        1,
        "",
        NOW,
        recovery_mode="recover",
    ) == ["2026-12-10-01"]
    assert len(spark.statements) == 1


def test_pending_scheduled_hour_waits_for_backoff_before_gap_recovery():
    spark = Spark(
        recoverable=[],
        missing=None,
        scheduled=SimpleNamespace(
            status="pending",
            checksum=None,
            published_checksum=None,
            next_attempt_at=datetime(2026, 12, 15, 16, 30),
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


def test_explicit_replay_is_noop_for_published_hour_and_force_recheck_redownloads():
    spark = Spark(replay=PUBLISHED)
    args = ("github_activity.dev", "2026-12-15-00", 12, 1, "2026-12-15-10", NOW)
    assert discover(spark, *args) == []
    assert discover(Spark(replay=PUBLISHED), *args, force_recheck=True) == ["2026-12-15-10"]


def test_explicit_replay_requires_finalized_hour():
    with pytest.raises(ValueError, match="finalized"):
        discover(Spark(), "github_activity.dev", "2026-12-15-00", 12, 1, "2026-12-15-15", NOW)


def test_scheduled_expected_hour_must_not_exceed_latest_finalized_hour():
    with pytest.raises(ValueError, match="exceeds"):
        discover(
            Spark(),
            "github_activity.dev",
            "2026-12-15-00",
            12,
            1,
            "",
            NOW,
            scheduled_time="2026-12-15T16:50:00Z",
        )


def test_discovery_keeps_the_one_archive_cap():
    with pytest.raises(ValueError, match="one archive per run"):
        discover(Spark(), "github_activity.dev", "2026-12-15-00", 12, 2, "", NOW)


def test_coverage_summary_separates_published_pending_and_awaiting_hours():
    spark = Spark()
    spark.sql = lambda statement, args: Result(
        [
            SimpleNamespace(
                source_hour="2026-12-15-07",
                status="complete",
                checksum="a",
                published_checksum="a",
            ),
            SimpleNamespace(
                source_hour="2026-12-15-08",
                status="pending",
                checksum=None,
                published_checksum=None,
            ),
            SimpleNamespace(
                source_hour="2026-12-15-09",
                status="complete",
                checksum="b",
                published_checksum=None,
            ),
        ]
    )
    assert coverage_summary(
        spark,
        "github_activity.dev",
        "2026-12-15-07",
        datetime(2026, 12, 15, 10, tzinfo=UTC),
    ) == {
        "expected_hours": 4,
        "published_hours": 1,
        "missing_hours": 1,
        "pending_hours": 1,
        "failed_hours": 0,
        "awaiting_publication_hours": 1,
        "backlog_hours": 3,
        "availability": 0.25,
    }
