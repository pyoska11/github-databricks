import pytest

from github_activity.batch import (
    batch_id_for_run,
    drop_relation,
    ensure_batch_state,
    validate_candidate_batch,
    validate_candidate_rows,
    validate_scope_snapshot,
    validate_snapshot,
)


def checksum(letter):
    return letter * 64


def test_drop_relation_removes_stale_views_before_table_replacement():
    statements = []

    class Spark:
        def sql(self, statement):
            statements.append(statement)
            if statement.startswith("DROP TABLE") and len(statements) == 1:
                raise RuntimeError(
                    "[DROP_COMMAND_TYPE_MISMATCH] Cannot drop a view with DROP TABLE."
                )

    drop_relation(Spark(), "github_activity.dev_candidate.batch_items")
    assert statements == [
        "DROP TABLE IF EXISTS github_activity.dev_candidate.batch_items",
        "DROP VIEW IF EXISTS github_activity.dev_candidate.batch_items",
    ]


def test_batch_id_is_stable_for_run_id():
    assert batch_id_for_run("12345") == "batch-12345"
    with pytest.raises(ValueError, match="run ID"):
        batch_id_for_run("")


def test_batch_state_backfill_resumes_after_status_column_was_added():
    statements = []
    status_added = False
    backfill_failed = True

    class Result:
        def collect(self):
            return [object()]

        def first(self):
            return type("Row", (), {"n": 0})()

    class Schema:
        def __init__(self):
            self.fields = [
                type("Field", (), {"name": name})()
                for name in (
                    "batch_id",
                    "source_hour",
                    "checksum",
                    "validated",
                    "published",
                    "created_at",
                    *(("status",) if status_added else ()),
                )
            ]

    class Spark:
        def table(self, _):
            return type("Table", (), {"schema": Schema()})()

        def sql(self, statement):
            nonlocal status_added, backfill_failed
            statements.append(statement)
            if statement.startswith("ALTER TABLE"):
                status_added = True
            if statement.startswith("UPDATE") and backfill_failed:
                backfill_failed = False
                raise RuntimeError("simulated interrupted backfill")
            return Result()

    spark = Spark()
    with pytest.raises(RuntimeError, match="interrupted"):
        ensure_batch_state(spark, "github_activity.dev")
    columns = ensure_batch_state(spark, "github_activity.dev")
    assert "status" in columns
    assert sum("ADD COLUMNS (status STRING)" in statement for statement in statements) == 1
    assert sum(statement.startswith("UPDATE") for statement in statements) == 2
    assert all(
        "WHERE status IS NULL" in statement
        for statement in statements
        if statement.startswith("UPDATE")
    )
    assert any("WHEN published THEN 'published'" in statement for statement in statements)
    assert any("WHEN validated THEN 'validated'" in statement for statement in statements)


def test_new_batch_state_needs_no_legacy_schema_migration():
    class Schema:
        def __init__(self):
            self.fields = [
                type("Field", (), {"name": name})()
                for name in ("batch_id", "source_hour", "checksum", "status", "created_at")
            ]

    class Spark:
        def table(self, _):
            return type("Table", (), {"schema": Schema()})()

        def sql(self, statement):
            if statement.startswith("SELECT count(*)"):
                return type("Result", (), {"first": lambda self: type("Row", (), {"n": 0})()})()
            assert statement.startswith("UPDATE") and "WHERE status IS NULL" in statement

    assert ensure_batch_state(Spark(), "github_activity.dev") == {
        "batch_id",
        "source_hour",
        "checksum",
        "status",
        "created_at",
    }


def test_batch_state_backfill_can_resume_after_status_column_already_exists():
    statements = []

    class Result:
        def collect(self):
            return [object()]

        def first(self):
            return type("Row", (), {"n": 0})()

    class Schema:
        def __init__(self):
            self.fields = [
                type("Field", (), {"name": name})()
                for name in (
                    "batch_id",
                    "source_hour",
                    "checksum",
                    "status",
                    "created_at",
                    "validated",
                    "published",
                )
            ]

    class Spark:
        def table(self, _):
            return type("Table", (), {"schema": Schema()})()

        def sql(self, statement):
            statements.append(statement)
            return Result()

    ensure_batch_state(Spark(), "github_activity.dev")
    assert any("WHERE status IS NULL" in statement for statement in statements)
    assert not any("ADD COLUMNS" in statement for statement in statements)
    assert not any("transform_batches" in statement for statement in statements)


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


def test_candidate_scope_rejects_stale_repair_after_later_prepare():
    assert validate_candidate_batch(["batch-2"], "batch-2") == "batch-2"
    with pytest.raises(ValueError, match="no longer belongs"):
        validate_candidate_batch(["batch-3"], "batch-2")
    with pytest.raises(ValueError, match="no longer belongs"):
        validate_candidate_batch([None], "batch-2")


def test_scope_snapshot_freezes_prior_published_scope_and_batch_items():
    batch = [
        {"source_hour": "2026-12-15-08", "checksum": checksum("b")},
    ]
    published = [
        {"source_hour": "2026-12-15-07", "published_checksum": checksum("a")},
        {"source_hour": "2026-12-15-08", "published_checksum": checksum("0")},
    ]
    candidate = [
        {"source_hour": "2026-12-15-07", "published_checksum": checksum("a")},
        {"source_hour": "2026-12-15-08", "published_checksum": checksum("b")},
    ]
    assert validate_scope_snapshot(batch, published, candidate) == {
        "2026-12-15-07": checksum("a"),
        "2026-12-15-08": checksum("b"),
    }
    stale = [
        {"source_hour": "2026-12-15-07", "published_checksum": checksum("a")},
        {"source_hour": "2026-12-15-08", "published_checksum": checksum("0")},
    ]
    with pytest.raises(ValueError, match="frozen batch snapshot"):
        validate_scope_snapshot(batch, published, stale)


def validation_row(**overrides):
    row = {
        "source_hour": "2026-12-15-08",
        "checksum": checksum("b"),
        "ledger_status": "complete",
        "ledger_checksum": checksum("b"),
        "scope_checksum": checksum("b"),
        "leaked": 0,
        "observations": 10,
        "bronze_rows": 12,
        "quarantine_rows": 2,
        "coverage_validated": True,
        "silver_events": 9,
        "gold_events": 9,
    }
    row.update(overrides)
    return row


def test_candidate_rows_accept_valid_batch_and_reject_failed_or_stale_checks():
    assert validate_candidate_rows([validation_row()]) == [
        {
            "source_hour": "2026-12-15-08",
            "observations": 10,
            "events": 10,
            "silver_events": 9,
            "gold_events": 9,
        }
    ]
    cases = [
        ({"ledger_status": "running"}, "Ledger snapshot changed"),
        ({"ledger_checksum": checksum("c")}, "Ledger snapshot changed"),
        ({"scope_checksum": checksum("a")}, "scope does not cover"),
        ({"leaked": 1}, "outside the candidate scope"),
        ({"observations": 11}, "observations exceed Bronze"),
        ({"coverage_validated": False}, "coverage does not validate"),
        ({"gold_events": 8}, "do not reconcile"),
    ]
    for overrides, message in cases:
        with pytest.raises(ValueError, match=message):
            validate_candidate_rows([validation_row(**overrides)])
    with pytest.raises(ValueError, match="no candidate rows"):
        validate_candidate_rows([])
