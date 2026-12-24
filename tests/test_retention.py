import json
import runpy
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from github_activity import lock as lock_module

NOTEBOOK = Path(__file__).resolve().parents[1] / "notebooks" / "retain.py"
HOUR = "2026-12-01-04"
CHECKSUM = "a" * 64


class Result:
    def __init__(self, rows):
        self.rows = rows

    def collect(self):
        return self.rows

    def first(self):
        return self.rows[0] if self.rows else None


def run_notebook(
    tmp_path,
    monkeypatch,
    mode,
    archive_already_deleted=False,
    revalidation_eligible=True,
    param_overrides=None,
):
    base = tmp_path / "Volumes"
    volume = base / "github_activity" / "dev" / "archives"
    volume.mkdir(parents=True, exist_ok=True)
    archive = volume / f"{HOUR}-{CHECKSUM}.json.gz"
    obsolete = volume / f"{HOUR}-{'b' * 64}.json.gz"
    unrelated = volume / "2026-12-01-05-note.json.gz"
    for path in (archive, obsolete, unrelated):
        path.touch()
    if archive_already_deleted:
        archive.unlink()

    statements = []
    lock_initialized = []
    lock_calls = []

    class Spark:
        def __init__(self):
            self.conf = Mock()

        def sql(self, statement, args=None):
            statements.append((statement, args))
            if (
                "SELECT ledger.source_hour, ledger.checksum, ledger.archive_path, ledger.bronze_rows"
                in statement
            ):
                return Result(
                    [
                        SimpleNamespace(
                            source_hour=HOUR,
                            checksum=CHECKSUM,
                            archive_path=str(archive),
                            bronze_rows=12,
                        )
                    ]
                )
            if "SELECT ledger.source_hour\n" in statement and "LIMIT 1" in statement:
                return Result([SimpleNamespace(source_hour=HOUR)] if revalidation_eligible else [])
            return Result([])

    def initialize_lock(spark, target):
        lock_initialized.append(target)

    def try_acquire(spark, target, owner, lease_seconds=120):
        lock_calls.append(("acquire", owner, lease_seconds))
        return True

    def release_lock(spark, target, owner):
        lock_calls.append(("release", owner))

    monkeypatch.setattr(lock_module, "initialize_lock", initialize_lock)
    monkeypatch.setattr(lock_module, "try_acquire", try_acquire)
    monkeypatch.setattr(lock_module, "release_lock", release_lock)

    spark = Spark()
    dbutils = Mock()
    params = {
        "catalog": "github_activity",
        "schema": "dev",
        "retention_mode": mode,
        "max_retire_hours": "200",
        "run_id": "123",
    }
    params.update(param_overrides or {})
    dbutils.widgets.get.side_effect = params.__getitem__
    with monkeypatch.context() as patch:
        original_path = Path

        def patched_path(value):
            if str(value) == "/Volumes":
                return base
            return original_path(value)

        patched_path.cwd = original_path.cwd
        patch.setattr("pathlib.Path", patched_path)
        runpy.run_path(str(NOTEBOOK), init_globals={"dbutils": dbutils, "spark": spark})

    result = json.loads(dbutils.notebook.exit.call_args.args[0])
    return result, statements, lock_initialized, lock_calls, archive, obsolete, unrelated


def test_retention_previews_by_default_without_changing_files_or_tables(tmp_path, monkeypatch):
    result, statements, lock_initialized, lock_calls, archive, obsolete, unrelated = run_notebook(
        tmp_path, monkeypatch, "preview"
    )
    assert result["mode"] == "preview"
    assert result["eligible_hours"] == [HOUR]
    assert result["eligible_bronze_rows"] == 12
    assert result["retired_hours"] == []
    assert result["max_retire_hours"] == 200
    assert len(statements) == 1
    assert "LIMIT 200" in statements[0][0]
    assert "NOT EXISTS" in statements[0][0]
    assert "batch.status IN ('preparing', 'validated')" in statements[0][0]
    assert not lock_initialized and not lock_calls
    assert archive.exists() and obsolete.exists() and unrelated.exists()


def test_retention_apply_deletes_exact_archive_under_lock_and_preserves_other_versions(
    tmp_path, monkeypatch
):
    result, statements, lock_initialized, lock_calls, archive, obsolete, unrelated = run_notebook(
        tmp_path, monkeypatch, "apply"
    )
    assert lock_initialized == ["github_activity.dev"]
    assert [call[0] for call in lock_calls] == ["acquire", "release"]
    assert lock_calls[0][1].startswith("retention-123-2026-12-01-04-")
    assert not archive.exists()
    assert obsolete.exists()
    assert unrelated.exists()
    sql = "\n".join(statement for statement, _ in statements)
    assert "DELETE FROM github_activity.dev.bronze" in sql
    assert "UPDATE github_activity.dev.ingestion_ledger" in sql
    assert "archive_path = NULL" in sql
    assert result["retired_hours"] == [HOUR]
    assert result["skipped_hours"] == []


def test_retention_apply_resumes_after_archive_deletion_interruption(tmp_path, monkeypatch):
    result, statements, _, lock_calls, archive, obsolete, unrelated = run_notebook(
        tmp_path, monkeypatch, "apply", archive_already_deleted=True
    )
    assert not archive.exists()
    assert obsolete.exists()
    assert unrelated.exists()
    assert result["retired_hours"] == [HOUR]
    assert [call[0] for call in lock_calls] == ["acquire", "release"]
    sql = "\n".join(statement for statement, _ in statements)
    assert "DELETE FROM github_activity.dev.bronze" in sql


def test_retention_skips_row_that_became_ineligible_before_lock(tmp_path, monkeypatch):
    result, statements, _, lock_calls, archive, obsolete, unrelated = run_notebook(
        tmp_path, monkeypatch, "apply", revalidation_eligible=False
    )
    assert result["eligible_hours"] == [HOUR]
    assert result["retired_hours"] == []
    assert result["skipped_hours"] == [HOUR]
    assert [call[0] for call in lock_calls] == ["acquire", "release"]
    assert archive.exists() and obsolete.exists() and unrelated.exists()
    sql = "\n".join(statement for statement, _ in statements)
    assert "DELETE FROM github_activity.dev.bronze" not in sql


@pytest.mark.parametrize(
    "overrides,match",
    [
        ({"retention_mode": "delete"}, "Expected the project catalog"),
        ({"schema": "prod_candidate"}, "Expected the project catalog"),
        ({"max_retire_hours": "1001"}, "Expected the project catalog"),
    ],
)
def test_retention_rejects_invalid_configuration(tmp_path, monkeypatch, overrides, match):
    with pytest.raises(ValueError, match=match):
        run_notebook(tmp_path, monkeypatch, "apply", param_overrides=overrides)
