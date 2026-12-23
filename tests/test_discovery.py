from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

from github_activity.ingest import (
    coverage_summary,
    discover,
    next_gap_cursor,
    scheduled_archive_hour,
)


class Result:
    def __init__(self, rows):
        self.rows = rows

    def collect(self):
        return self.rows

    def first(self):
        return self.rows[0] if self.rows else None


class Spark:
    def __init__(self, recoverable=(), known=(), scheduled=None, cursor=None, replay=None):
        self.recoverable = recoverable
        self.known = known
        self.scheduled = scheduled
        self.cursor = cursor
        self.replay = replay
        self.statements = []

    def sql(self, statement, args):
        self.statements.append((statement, args))
        if "SELECT cursor_hour" in statement:
            return Result([SimpleNamespace(cursor_hour=self.cursor)] if self.cursor else [])
        if "SELECT status, checksum, published_checksum FROM" in statement:
            return Result([self.replay] if self.replay else [])
        if "SELECT status, checksum, published_checksum, next_attempt_at" in statement:
            return Result([self.scheduled] if self.scheduled else [])
        if "status IN" in statement:
            return Result([SimpleNamespace(source_hour=hour) for hour in self.recoverable])
        if "SELECT source_hour FROM" in statement:
            return Result([SimpleNamespace(source_hour=hour) for hour in self.known])
        return Result([])


NOW = datetime(2026, 12, 15, 15, 55, tzinfo=UTC)
PUBLISHED = SimpleNamespace(
    status="complete",
    checksum="abc",
    published_checksum="abc",
    next_attempt_at=None,
)


def test_stable_schedule_trigger_selects_latest_available_archive():
    assert scheduled_archive_hour("2026-12-15T15:50:00Z", 60) == "2026-12-15-13"
    assert scheduled_archive_hour("2026-12-15T15:50:00.000", 60) == "2026-12-15-13"
    assert discover(
        Spark(cursor="2026-12-15-00"),
        "github_activity.dev",
        "2026-12-15-00",
        12,
        1,
        "",
        NOW,
        scheduled_time="2026-12-15T15:50:00Z",
        publication_lag_minutes=60,
    ) == ["2026-12-15-13"]


def test_scheduled_run_skips_published_hour_and_recovers_oldest_durable_gap():
    spark = Spark(
        recoverable=["2026-12-10-01", "2026-12-14-08"],
        scheduled=PUBLISHED,
        cursor="2026-12-10-00",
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


def test_scheduled_run_falls_back_to_missing_hour_from_durable_cursor():
    spark = Spark(
        known=["2026-12-15-08", "2026-12-15-10", "2026-12-15-11"],
        scheduled=PUBLISHED,
        cursor="2026-12-15-08",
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


def test_durable_cursor_recovers_never_attempted_gap_outside_lookback():
    spark = Spark(
        known=["2026-12-15-05", "2026-12-15-06"],
        scheduled=PUBLISHED,
        cursor="2026-12-15-04",
    )
    assert discover(
        spark,
        "github_activity.dev",
        "2026-12-15-00",
        1,
        1,
        "",
        NOW,
        scheduled_time="2026-12-15T15:50:00Z",
    ) == ["2026-12-15-04"]


def test_scheduled_run_defers_pending_hour_until_backoff_expires():
    spark = Spark(
        known=["2026-12-15-14"],
        cursor="2026-12-15-14",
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


def test_recovery_prioritizes_durable_old_pending_gap_outside_lookback():
    spark = Spark(recoverable=["2026-12-10-01", "2026-12-14-08"], cursor="2026-12-15-00")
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
    spark = Spark(known=["2026-12-15-08", "2026-12-15-10"], cursor="2026-12-15-08")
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


def test_explicit_replay_is_noop_for_published_hour_and_force_recheck_redownloads():
    spark = Spark(replay=PUBLISHED)
    args = ("github_activity.dev", "2026-12-15-00", 12, 1, "2026-12-15-10", NOW)
    assert discover(spark, *args) == []
    forced = Spark(replay=PUBLISHED)
    assert discover(forced, *args, force_recheck=True) == ["2026-12-15-10"]


def test_explicit_replay_requires_finalized_hour():
    with pytest.raises(ValueError, match="finalized"):
        discover(Spark(), "github_activity.dev", "2026-12-15-00", 12, 1, "2026-12-15-15", NOW)


def test_scheduled_expected_hour_must_not_exceed_latest_finalized_hour():
    with pytest.raises(ValueError, match="exceeds"):
        discover(
            Spark(cursor="2026-12-15-00"),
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


def test_next_gap_cursor_persists_oldest_never_attempted_hour():
    latest = datetime(2026, 12, 15, 11, tzinfo=UTC)
    assert next_gap_cursor(
        "2026-12-15-03", "2026-12-15-00", latest, {"2026-12-15-03", "2026-12-15-04"}
    ) == datetime(2026, 12, 15, 5, tzinfo=UTC)
    assert next_gap_cursor(
        "2026-12-15-10",
        "2026-12-15-00",
        latest,
        {"2026-12-15-10", "2026-12-15-11"},
    ) == datetime(2026, 12, 15, 12, tzinfo=UTC)
    assert next_gap_cursor(
        "2026-12-15-11", "2026-12-15-00", latest, {"2026-12-15-11"}
    ) == latest + timedelta(hours=1)


def test_coverage_summary_separates_published_pending_and_awaiting_hours():
    spark = Spark()
    spark.sql = lambda statement, args: Result(
        [
            SimpleNamespace(
                source_hour="2026-12-15-07",
                status="complete",
                checksum="a" * 64,
                published_checksum="a" * 64,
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
                checksum="b" * 64,
                published_checksum=None,
            ),
        ]
    )
    summary = coverage_summary(
        spark,
        "github_activity.dev",
        "2026-12-15-07",
        datetime(2026, 12, 15, 10, tzinfo=UTC),
    )
    assert summary == {
        "expected_hours": 4,
        "published_hours": 1,
        "missing_hours": 1,
        "pending_hours": 1,
        "failed_hours": 0,
        "awaiting_publication_hours": 1,
        "backlog_hours": 3,
        "availability": 0.25,
    }
