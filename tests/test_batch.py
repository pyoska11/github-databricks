import pytest

from github_activity.batch import batch_id_for_run, validate_snapshot


def checksum(letter):
    return letter * 64


def test_batch_id_is_stable_for_run_id():
    assert batch_id_for_run("12345") == "batch-12345"
    with pytest.raises(ValueError, match="run ID"):
        batch_id_for_run("")


def test_snapshot_validation_accepts_matching_hours_and_detects_drift():
    items = [
        {"source_hour": "2026-12-15-07", "checksum": checksum("a")},
        {"source_hour": "2026-12-15-08", "checksum": checksum("b")},
    ]
    ledger = {
        "2026-12-15-07": {"status": "complete", "checksum": checksum("a")},
        "2026-12-15-08": {"status": "complete", "checksum": checksum("b")},
    }
    assert validate_snapshot(items, ledger) == [
        ("2026-12-15-07", checksum("a")),
        ("2026-12-15-08", checksum("b")),
    ]
    ledger["2026-12-15-08"]["checksum"] = checksum("c")
    with pytest.raises(ValueError, match="snapshot changed"):
        validate_snapshot(items, ledger)


def test_snapshot_validation_rejects_duplicate_hours_and_invalid_checksums():
    with pytest.raises(ValueError, match="Duplicate hour"):
        validate_snapshot(
            [
                {"source_hour": "2026-12-15-07", "checksum": checksum("a")},
                {"source_hour": "2026-12-15-07", "checksum": checksum("b")},
            ],
            {"2026-12-15-07": {"status": "complete", "checksum": checksum("a")}},
        )
    with pytest.raises(ValueError, match="Invalid checksum"):
        validate_snapshot(
            [{"source_hour": "2026-12-15-07", "checksum": "bad"}],
            {"2026-12-15-07": {"status": "complete", "checksum": "bad"}},
        )


def test_snapshot_accepts_multiple_hours_and_published_checksum_correction():
    old = checksum("a")
    corrected = checksum("b")
    items = [
        {"source_hour": "2026-12-15-07", "checksum": corrected},
        {"source_hour": "2026-12-15-08", "checksum": checksum("c")},
    ]
    ledger = {
        "2026-12-15-07": {
            "status": "complete",
            "checksum": corrected,
            "published_checksum": old,
        },
        "2026-12-15-08": {
            "status": "complete",
            "checksum": checksum("c"),
            "published_checksum": None,
        },
    }
    assert validate_snapshot(items, ledger) == [
        ("2026-12-15-07", corrected),
        ("2026-12-15-08", checksum("c")),
    ]
