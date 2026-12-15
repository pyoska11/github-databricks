from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

from github_activity.ingest import discover


class Result:
    def __init__(self, rows):
        self.rows = rows

    def collect(self):
        return self.rows


class Spark:
    def __init__(self, recoverable=(), known=()):
        self.recoverable = recoverable
        self.known = known
        self.statements = []

    def sql(self, statement, args):
        self.statements.append((statement, args))
        rows = self.recoverable if "status IN" in statement else self.known
        return Result([SimpleNamespace(source_hour=hour) for hour in rows])


NOW = datetime(2026, 12, 15, 12, 21, tzinfo=UTC)


def test_discovery_recovers_oldest_durable_gap_outside_recent_lookback():
    spark = Spark(recoverable=["2026-12-10-01", "2026-12-14-08"])
    hours = discover(spark, "github_activity.dev", "2026-12-15-00", 12, 1, "", NOW)
    assert hours == ["2026-12-10-01"]
    assert len(spark.statements) == 2


@pytest.mark.parametrize(
    ("now", "expected"),
    [
        (datetime(2026, 12, 15, 12, 19, tzinfo=UTC), []),
        (datetime(2026, 12, 15, 12, 20, tzinfo=UTC), ["2026-12-15-11"]),
    ],
)
def test_discovery_observes_twenty_minute_publication_delay(now, expected):
    spark = Spark()
    hours = discover(spark, "github_activity.dev", "2026-12-15-11", 12, 1, "", now)
    assert hours == expected


def test_discovery_keeps_the_benchmark_one_archive_cap():
    with pytest.raises(ValueError, match="one archive per run"):
        discover(Spark(), "github_activity.dev", "2026-12-15-00", 12, 2, "", NOW)
