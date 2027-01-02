import pytest

import dlt

from tests.dataset.utils import read_query_cases, shop_tables, sort_rows
from tests.load.utils import DestinationTestConfiguration, destinations_configs
from tests.pipeline.utils import ModelResource


@pytest.mark.essential
@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, supports_file_format="model"),
    ids=lambda x: x.name,
)
def test_common_queries(destination_config: DestinationTestConfiguration) -> None:
    """Queries from `tests/dataset/cases/queries/common.sql` are read and loaded as models."""
    pipeline = destination_config.setup_pipeline("common_queries", dev_mode=True)
    pipeline.run(shop_tables(), **destination_config.run_kwargs)
    dataset = pipeline.dataset()
    cases = read_query_cases("common")
    relations = {f"copy_{case.name}": dataset(case.sql) for case in cases}

    for case, relation in zip(cases, relations.values()):
        assert sort_rows(relation.fetchall()) == sort_rows(case.rows), case.name

    pipeline.run(
        [
            dlt.resource([relation], name=table_name, _impl_cls=ModelResource)
            for table_name, relation in relations.items()
        ],
        loader_file_format="model",
        table_format=destination_config.run_kwargs["table_format"],
    )
    for case, (table_name, relation) in zip(cases, relations.items()):
        copied = pipeline.dataset().table(table_name).select(*relation.columns)
        assert sort_rows(copied.fetchall()) == sort_rows(case.rows), case.name
