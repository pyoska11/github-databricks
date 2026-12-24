from contextlib import nullcontext as null_lock
from types import SimpleNamespace

import pytest
import requests

from github_activity import ingest as ingest_module
from github_activity.archive import Archive
from github_activity.ingest import (
    _start_attempt,
    _write_and_complete,
    ingest,
    initialize,
    validate_ingested,
)


@pytest.fixture(autouse=True)
def bypass_delta_lock(monkeypatch):
    monkeypatch.setattr(ingest_module, "pipeline_lock", lambda *args, **kwargs: null_lock())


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
    ledger = next(
        statement
        for statement in spark.statements
        if "CREATE TABLE IF NOT EXISTS github_activity.dev.ingestion_ledger" in statement
    )
    assert all(removed not in ledger for removed in ("url STRING", "error_message", "started_at"))


@pytest.mark.parametrize(
    "columns,expects_url",
    [
        (["source", "source_hour", "status", "attempts", "run_id"], False),
        (["source", "source_hour", "url", "status", "attempts", "run_id"], True),
    ],
)
def test_start_attempt_supports_compact_and_legacy_ledger(columns, expects_url):
    spark = Spark(columns)
    _start_attempt(spark, "github_activity.dev", "2026-12-15-07", "123")
    statement, args = spark.calls[-1]
    assert ("url" in args) is expects_url
    assert ("source_hour, url," in statement) is expects_url
    if expects_url:
        assert args["url"].endswith("2026-12-15-7.json.gz")


def test_initialize_keeps_existing_ledger_schema_and_preserves_visible_published_scope():
    spark = Spark(["source", "source_hour", "status", "next_attempt_at"])
    initialize(spark, "github_activity.dev")
    joined = "\n".join(spark.statements)
    assert not any("ALTER TABLE" in statement for statement in spark.statements)
    for table in (
        "transform_batch_items",
        "publication_scope",
        "pipeline_lock",
    ):
        assert table in joined
    scope = next(statement for statement in spark.statements if "publication_scope" in statement)
    assert "CREATE VIEW IF NOT EXISTS" in scope
    assert "published_checksum IS NOT NULL" in scope
    assert "status = 'complete'" not in scope
    assert "false AS is_batch_item" in scope
    assert not any("ingestion_gap_state" in statement for statement in spark.statements)
    assert not any("transform_batches" in statement for statement in spark.statements)
    assert not any(".batch_items" in statement for statement in spark.statements)


def test_ingest_validation_failure_keeps_ledger_ineligible_and_uses_full_task_lease(
    monkeypatch, tmp_path
):
    leases = []

    class IngestSpark:
        def __init__(self):
            self.statements = []

        def sql(self, statement, args=None):
            self.statements.append(statement)
            if "SELECT source_hour, checksum, status" in statement:
                return Result(
                    [
                        SimpleNamespace(
                            source_hour="2026-12-15-07",
                            status="running",
                            checksum="a" * 64,
                            bronze_rows=12,
                            quarantine_rows=2,
                            archive_path="/Volumes/github_activity/dev/archives/archive.json.gz",
                            published_checksum=None,
                        )
                    ]
                )
            if "count(*) AS bronze_rows" in statement:
                return Result([SimpleNamespace(bronze_rows=12, quarantine_rows=2)])
            if "SELECT count(*) AS n" in statement:
                return Result([SimpleNamespace(n=0)])
            return Result([])

    from contextlib import contextmanager

    @contextmanager
    def lock(_spark, _target, _owner, **kwargs):
        leases.append(kwargs["lease_seconds"])
        yield "owner"

    spark = IngestSpark()
    monkeypatch.setattr(ingest_module, "pipeline_lock", lock)
    monkeypatch.setattr(ingest_module, "write_bronze", lambda *_: ({"WatchEvent": 12}, 12, 2))

    with pytest.raises(ValueError, match="Controlled ingestion validation failure"):
        _write_and_complete(
            spark,
            "github_activity.dev",
            "2026-12-15-07",
            archive(tmp_path, "a" * 64),
            0.0,
            validation_fixture="fail",
        )

    assert leases == [1500]
    assert not any("SET status = 'complete'" in statement for statement in spark.statements)
    assert any("SET status = 'running'" in statement for statement in spark.statements)
    assert any("count(*) AS bronze_rows" in statement for statement in spark.statements)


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


def test_controlled_validation_fixture_reprocesses_published_hour(monkeypatch, tmp_path):
    checksum = "a" * 64
    spark = prepare_recheck(monkeypatch, tmp_path, checksum, lambda *_: archive(tmp_path, checksum))
    called = {}

    def write(*args, **kwargs):
        called["hour"] = args[2]
        called["validation_fixture"] = kwargs["validation_fixture"]
        return {"source_hour": args[2], "status": "failed"}

    monkeypatch.setattr("github_activity.ingest._write_and_complete", write)
    result = ingest(
        spark,
        "github_activity.dev",
        "2026-12-15-07",
        "run",
        replay=True,
        force_recheck=True,
        validation_fixture="fail",
    )
    assert result["status"] == "failed"
    assert called == {"hour": "2026-12-15-07", "validation_fixture": "fail"}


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
    updates = [
        statement
        for statement in spark.statements
        if "UPDATE" in statement and "ingestion_ledger" in statement
    ]
    assert len(updates) == 1 and "error_category" in updates[0]


class ValidationSpark:
    def __init__(self, ledger_row, bronze_row, pending_corrections=0):
        self.ledger_row = ledger_row
        self.bronze_row = bronze_row
        self.pending_corrections = pending_corrections

    def sql(self, statement, args=None):
        if "FROM github_activity.dev.ingestion_ledger" in statement and "bronze_rows" in statement:
            return Result([self.ledger_row])
        if "FROM github_activity.dev.bronze" in statement:
            return Result([self.bronze_row])
        if "pending_corrections" in statement or "count(*) AS n" in statement:
            return Result([SimpleNamespace(n=self.pending_corrections)])
        raise AssertionError(statement)


def ledger_row(**overrides):
    row = {
        "source_hour": "2026-12-15-08",
        "checksum": "b" * 64,
        "status": "complete",
        "bronze_rows": 12,
        "quarantine_rows": 2,
        "archive_path": "/Volumes/github_activity/dev/archives/2026-12-15-08-x.json.gz",
        "published_checksum": "a" * 64,
    }
    row.update(overrides)
    return SimpleNamespace(**row)


def test_inline_bronze_validation_reconciles_pending_and_corrections():
    spark = ValidationSpark(
        ledger_row(),
        SimpleNamespace(bronze_rows=12, quarantine_rows=2),
        pending_corrections=1,
    )
    result = validate_ingested(spark, "github_activity.dev", ["2026-12-15-08"])
    assert result == {
        "validated_hours": ["2026-12-15-08"],
        "pending_hours": [],
        "pending_corrections": 1,
        "process_required": True,
    }
    pending = ValidationSpark(
        ledger_row(status="pending", checksum=None, archive_path=None),
        SimpleNamespace(bronze_rows=0, quarantine_rows=0),
        pending_corrections=0,
    )
    assert validate_ingested(pending, "github_activity.dev", ["2026-12-15-08"]) == {
        "validated_hours": [],
        "pending_hours": ["2026-12-15-08"],
        "pending_corrections": 0,
        "process_required": False,
    }


def test_inline_bronze_validation_fails_closed_on_count_mismatch_and_fixture():
    spark = ValidationSpark(
        ledger_row(),
        SimpleNamespace(bronze_rows=11, quarantine_rows=2),
    )
    with pytest.raises(ValueError, match="do not reconcile"):
        validate_ingested(spark, "github_activity.dev", ["2026-12-15-08"])
    good = ValidationSpark(
        ledger_row(),
        SimpleNamespace(bronze_rows=12, quarantine_rows=2),
    )
    with pytest.raises(ValueError, match="Controlled ingestion validation failure"):
        validate_ingested(good, "github_activity.dev", ["2026-12-15-08"], fixture="fail")
    with pytest.raises(ValueError, match="restricted to the dev schema"):
        validate_ingested(good, "github_activity.prod", ["2026-12-15-08"], fixture="fail")
