from typing import List, Tuple

import dlt
import pytest

from tests.load.utils import count_job_types


# source and target share one duckdb file, so the transformation is loaded as a model job
QUERIES = {
    "union_all": "SELECT id, name FROM items UNION ALL SELECT 0 AS id, 'UNKNOWN' AS name",
    "cte_union_all": (
        "WITH n AS (SELECT id, name FROM items) SELECT id, name FROM n UNION ALL SELECT 0,"
        " 'UNKNOWN'"
    ),
    "union_distinct": "SELECT id, name FROM items UNION SELECT id, name FROM items",
    "intersect": "SELECT id, name FROM items INTERSECT SELECT 1 AS id, 'a' AS name",
    "except": "SELECT id, name FROM items EXCEPT SELECT 2 AS id, 'b' AS name",
}

EXPECTED = {
    "union_all": [(0, "UNKNOWN"), (1, "a"), (2, "b")],
    "cte_union_all": [(0, "UNKNOWN"), (1, "a"), (2, "b")],
    "union_distinct": [(1, "a"), (2, "b")],
    "intersect": [(1, "a")],
    "except": [(1, "a")],
}


def _rows(pipeline: dlt.Pipeline, table_name: str) -> List[Tuple[int, str]]:
    return sorted(pipeline.dataset().table(table_name).select("id", "name").fetchall())


@pytest.mark.parametrize("case", list(QUERIES))
def test_transformation_with_top_level_set_operation(tmp_path, case: str) -> None:
    creds = f"duckdb:///{tmp_path}/shared.duckdb"
    source = dlt.pipeline(
        "union_src_" + case,
        destination=dlt.destinations.duckdb(creds),
        dataset_name="union_raw",
        dev_mode=True,
    )
    source.run([{"id": 1, "name": "a"}, {"id": 2, "name": "b"}], table_name="items")

    query = QUERIES[case]

    @dlt.hub.transformation(name="items_" + case, write_disposition="replace")
    def items_set_op(dataset: dlt.Dataset):
        yield dataset(query)

    target = dlt.pipeline(
        "union_target_" + case,
        destination=dlt.destinations.duckdb(creds),
        dataset_name="union_cdm",
        dev_mode=True,
    )
    target.run(items_set_op(source.dataset()))

    # the query went through the model normalizer, not the in-process materialization
    assert count_job_types(target) == {"items_" + case: {"model": 1}}
    assert _rows(target, "items_" + case) == EXPECTED[case]
