import json
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]


def test_genie_coverage_status_uses_lowercase_missing_value():
    config = yaml.safe_load((ROOT / "resources/analytics.yml").read_text())
    space = json.loads(
        config["targets"]["dev"]["resources"]["genie_spaces"]["github_activity"]["serialized_space"]
    )

    coverage = next(
        table
        for table in space["data_sources"]["tables"]
        if table["identifier"].endswith(".mart_data_coverage")
    )
    status_description = next(
        column["description"][0]
        for column in coverage["column_configs"]
        if column["column_name"] == "ingestion_status"
    )
    instruction = " ".join(
        item for group in space["instructions"]["text_instructions"] for item in group["content"]
    )
    examples = space["instructions"]["example_question_sqls"]
    missing_example = next(
        item for item in examples if "lowercase value 'missing'" in item["question"][0]
    )

    assert "Exact values are lowercase strings" in status_description
    assert "mart_data_coverage includes expected hours with no ingestion ledger row" in instruction
    assert "ingestion_status = 'missing'" in missing_example["sql"][0]
