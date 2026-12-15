import json
import os
from typing import Any, Dict

import pytest

import dlt
from dlt.common.schema.utils import new_table, normalize_table_identifiers

HELPERS_CASES_PATH = os.path.join(os.path.dirname(__file__), "cases")


def load_json_case(name: str) -> Dict[str, Any]:
    with open(os.path.join(HELPERS_CASES_PATH, name + ".json"), "rb") as f:
        return json.load(f)


@pytest.fixture
def example_schema() -> dlt.Schema:
    """Schema shared by dbml, graphviz, and mermaid helper tests."""
    return dlt.Schema.from_dict(load_json_case("schemas/fruit_with_ref.schema"))


@pytest.fixture
def upper_case_schema() -> dlt.Schema:
    """Schema with upper case naming and a table with the dlt prefix that is not built-in."""
    schema = dlt.Schema(
        "upper_case",
        normalizers={"names": "tests.common.cases.normalizers.sql_upper", "json": None},
    )
    for table in (
        new_table(
            "orders",
            columns=[
                {"name": "id", "data_type": "bigint"},
                {"name": "_dlt_load_id", "data_type": "text"},
            ],
            resource="orders",
        ),
        new_table(
            "_dlt_checks",
            columns=[{"name": "check_name", "data_type": "text"}],
            resource="_dlt_checks",
        ),
    ):
        schema.update_table(normalize_table_identifiers(table, schema.naming))
    return schema
