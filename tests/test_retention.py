import json
import runpy
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

NOTEBOOK = Path(__file__).resolve().parents[1] / "notebooks" / "retain.py"
HOUR = "2026-12-01-04"
CHECKSUM = "a" * 64


def run_notebook(tmp_path, mode, archive_already_deleted=False):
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

    spark = Mock()
    spark.sql.return_value.collect.return_value = [
        SimpleNamespace(
            source_hour=HOUR, checksum=CHECKSUM, archive_path=str(archive), bronze_rows=12
        )
    ]
    dbutils = Mock()
    params = {
        "catalog": "github_activity",
        "schema": "dev",
        "retention_mode": mode,
        "max_retire_hours": "100",
    }
    dbutils.widgets.get.side_effect = params.__getitem__
    with patch("pathlib.Path", return_value=base):
        runpy.run_path(str(NOTEBOOK), init_globals={"dbutils": dbutils, "spark": spark})

    result = json.loads(dbutils.notebook.exit.call_args.args[0])
    return result, spark, archive, obsolete, unrelated


@pytest.mark.parametrize("mode", ["preview", "apply"])
def test_retention_stays_within_verified_source_hour(tmp_path, mode):
    result, spark, archive, obsolete, unrelated = run_notebook(tmp_path, mode)
    assert result["eligible_hours"] == [HOUR]
    assert result["eligible_bronze_rows"] == 12
    assert result["max_retire_hours"] == 100
    assert "LIMIT 100" in spark.sql.call_args_list[0].args[0]
    assert unrelated.exists()
    if mode == "preview":
        assert spark.sql.call_count == 1
        assert archive.exists() and obsolete.exists()
        assert result["retired_hours"] == []
    else:
        assert not archive.exists() and not obsolete.exists()
        statements = spark.sql.call_args_list
        assert "DELETE FROM github_activity.dev.bronze" in statements[1].args[0]
        assert "UPDATE github_activity.dev.ingestion_ledger" in statements[2].args[0]
        assert result["retired_hours"] == [HOUR]


def test_retention_apply_resumes_after_archive_deletion_interruption(tmp_path):
    result, spark, archive, obsolete, unrelated = run_notebook(
        tmp_path, "apply", archive_already_deleted=True
    )
    assert not archive.exists()
    assert not obsolete.exists()
    assert unrelated.exists()
    assert result["retired_hours"] == [HOUR]
    assert "DELETE FROM github_activity.dev.bronze" in spark.sql.call_args_list[1].args[0]
