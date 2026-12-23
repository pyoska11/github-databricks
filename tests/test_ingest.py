from types import SimpleNamespace

import pytest
import requests

from github_activity.archive import Archive
from github_activity.ingest import ingest, initialize


class Result:
    def __init__(self, rows):
        self.rows = rows

    def first(self):
        return self.rows[0] if self.rows else None

    def collect(self):
        return self.rows


class Schema:
    def __init__(self, names):
        self.fields = [SimpleNamespace(name=name) for name in names]


class Spark:
    def __init__(self, columns=(), row=None):
        self.columns = list(columns)
        self.row = row
        self.statements = []
        self.calls = []

    def sql(self, statement, args=None, *_args, **_kwargs):
        self.statements.append(statement)
        self.calls.append((statement, args))
        if "SELECT status, checksum, published_checksum, archive_path" in statement:
            return Result([self.row] if self.row else [])
        return Result([])

    def table(self, _):
        return SimpleNamespace(schema=Schema(self.columns))


def test_initialize_adds_backoff_column_only_when_missing():
    spark = Spark(["source", "source_hour", "status"])
    initialize(spark, "github_activity.dev")
    alters = [statement for statement in spark.statements if "ALTER TABLE" in statement]
    assert alters == [
        "ALTER TABLE github_activity.dev.ingestion_ledger ADD COLUMNS (next_attempt_at TIMESTAMP)"
    ]


def test_initialize_keeps_existing_ledger_schema_and_creates_batch_views():
    spark = Spark(["source", "source_hour", "status", "next_attempt_at"])
    initialize(spark, "github_activity.dev")
    joined = "\n".join(spark.statements)
    assert not any("ALTER TABLE" in statement for statement in spark.statements)
    assert "transform_batches" in joined
    assert "transform_batch_items" in joined
    assert "ingestion_gap_state" in joined
    assert "publication_scope" in joined
    assert "batch_items" in joined


class Session:
    def __enter__(self):
        return object()

    def __exit__(self, *_args):
        return False


def published_row(tmp_path, checksum):
    return SimpleNamespace(
        status="complete",
        checksum=checksum,
        published_checksum=checksum,
        archive_path=str(tmp_path / f"2026-12-15-07-{checksum}.json.gz"),
    )


def archive(tmp_path, checksum):
    return Archive(
        "https://gharchive.open-digger.net/2026-12-15-7.json.gz",
        tmp_path / f"2026-12-15-07-{checksum}.json.gz",
        checksum,
        10,
        1,
    )


def prepare_recheck(monkeypatch, tmp_path, checksum, download):
    spark = Spark(row=published_row(tmp_path, checksum))
    monkeypatch.setattr("github_activity.ingest.session", lambda: Session())
    monkeypatch.setattr("github_activity.ingest.download", download)
    return spark


def test_force_recheck_unchanged_checksum_is_noop(monkeypatch, tmp_path):
    checksum = "a" * 64
    spark = prepare_recheck(monkeypatch, tmp_path, checksum, lambda *_: archive(tmp_path, checksum))
    monkeypatch.setattr(
        "github_activity.ingest._write_and_complete",
        lambda *_: pytest.fail("unchanged checksum must not rewrite Bronze"),
    )
    result = ingest(spark, "github_activity.dev", "2026-12-15-07", "run", force_recheck=True)
    assert result == {
        "source_hour": "2026-12-15-07",
        "status": "complete",
        "recheck": "unchanged",
        "checksum": checksum,
    }
    assert not any("UPDATE" in statement for statement in spark.statements)


def test_force_recheck_changed_checksum_records_correction(monkeypatch, tmp_path):
    old = "a" * 64
    new = "b" * 64
    spark = prepare_recheck(monkeypatch, tmp_path, old, lambda *_: archive(tmp_path, new))
    recorded = {}

    def record(*args, **kwargs):
        recorded.update(
            hour=args[2],
            run_id=args[3],
            checksum=args[4].checksum,
            replay=kwargs["replay"],
            published_recheck=kwargs["published_recheck"],
        )
        return {
            "source_hour": args[2],
            "status": "complete",
            "checksum": args[4].checksum,
            "recheck": "corrected",
        }

    monkeypatch.setattr("github_activity.ingest._record_downloaded_archive", record)
    result = ingest(spark, "github_activity.dev", "2026-12-15-07", "run", force_recheck=True)
    assert result["recheck"] == "corrected"
    assert result["checksum"] == new
    assert recorded == {
        "hour": "2026-12-15-07",
        "run_id": "run",
        "checksum": new,
        "replay": True,
        "published_recheck": True,
    }


def test_force_recheck_unavailable_archive_is_not_marked_ingested(monkeypatch, tmp_path):
    old = "a" * 64
    spark = prepare_recheck(monkeypatch, tmp_path, old, lambda *_: None)

    def missing(*_args):
        raise requests.HTTPError(response=SimpleNamespace(status_code=404))

    monkeypatch.setattr("github_activity.ingest.download", missing)
    result = ingest(spark, "github_activity.dev", "2026-12-15-07", "run", force_recheck=True)
    assert result == {
        "source_hour": "2026-12-15-07",
        "status": "complete",
        "recheck": "unavailable",
        "error_category": "not_published",
    }
    updates = [statement for statement in spark.statements if "UPDATE" in statement]
    assert len(updates) == 1 and "error_category" in updates[0]
