from types import SimpleNamespace

from github_activity.ingest import initialize


class Schema:
    def __init__(self, names):
        self.fields = [SimpleNamespace(name=name) for name in names]


class Spark:
    def __init__(self, columns):
        self.columns = columns
        self.statements = []

    def sql(self, statement):
        self.statements.append(statement)

    def table(self, _):
        return SimpleNamespace(schema=Schema(self.columns))


def test_initialize_adds_backoff_column_only_when_missing():
    spark = Spark(["source", "source_hour", "status"])
    initialize(spark, "github_activity.dev")
    alters = [statement for statement in spark.statements if "ALTER TABLE" in statement]
    assert alters == [
        "ALTER TABLE github_activity.dev.ingestion_ledger ADD COLUMNS (next_attempt_at TIMESTAMP)"
    ]


def test_initialize_keeps_existing_ledger_schema_unchanged():
    spark = Spark(["source", "source_hour", "status", "next_attempt_at"])
    initialize(spark, "github_activity.dev")
    assert not any("ALTER TABLE" in statement for statement in spark.statements)
