import os
import shutil
from typing import Iterator, Any
import pytest
import threading
import tempfile
import pathlib

import dlt
import requests
from dlt.common import sleep
from dlt.common.runners import Venv
from dlt.common.schema.schema import Schema
from dlt.common.typing import StrAny, TDataItems
from dlt.common.utils import uniq_id
from dlt.helpers.dbt import create_venv
from dlt.helpers.dbt.exceptions import DBTProcessingError, PrerequisitesException
from dlt.sources.helpers.requests import client

from tests.pipeline.utils import select_data
from tests.load.utils import destinations_configs, DestinationTestConfiguration
from tests.utils import ACTIVE_SQL_DESTINATIONS, get_test_storage_root

# uncomment add motherduck tests
# NOTE: the tests are passing but we disable them due to frequent ATTACH DATABASE timeouts
# ACTIVE_DESTINATIONS += ["motherduck"]

TESTS_LOAD_DIR = pathlib.Path(__file__).parent.parent
DBT_CHESS_PACKAGE_PATH: str = str(TESTS_LOAD_DIR / "cases/dbt_chess")


@pytest.fixture(scope="module")
def dbt_venv() -> Iterator[Venv]:
    # context manager will delete venv at the end
    # yield Venv.restore_current()
    # NOTE: we limit the max version of dbt to the latest supported by all adapters.
    # dbt-sqlserver and dbt-fabric lag behind dbt-core releases (currently max 1.9.x)
    dbt_configs = set(
        c.destination_type
        for c in destinations_configs(default_sql_configs=True, supports_dbt=True)
    )
    with create_venv(tempfile.mkdtemp(), list(dbt_configs), dbt_version="<1.10") as venv:
        yield venv


@pytest.fixture
def chess_package_path() -> str:
    """A copy of the chess package for the test: `dbt deps` of tests on other workers would replace
    its packages while the test runs"""
    return shutil.copytree(
        DBT_CHESS_PACKAGE_PATH, os.path.join(get_test_storage_root(), "dbt_chess_" + uniq_id())
    )


@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, supports_dbt=True),
    ids=lambda x: x.name,
)
def test_run_jaffle_package(
    destination_config: DestinationTestConfiguration, dbt_venv: Venv
) -> None:
    if destination_config.destination_type == "athena":
        pytest.skip(
            "dbt-athena requires database to be created and we don't do it in case of Jaffle"
        )
    if destination_config.destination_type == "clickhouse":
        pytest.skip(
            "ClickHouse names the `customer_id` column of Jaffle's `customers` model"
            " `customers.customer_id`: the model selects it from two joins without an alias"
        )
    pipeline = destination_config.setup_pipeline("jaffle_jaffle", dev_mode=True)
    # get runner, pass the env from fixture
    dbt = dlt.dbt.package(pipeline, "https://github.com/dbt-labs/jaffle_shop.git", venv=dbt_venv)
    # no default schema
    assert pipeline.default_schema_name is None
    # inject default schema otherwise dataset is not deleted
    pipeline._inject_schema(Schema("default"))
    # run the package (clone/pull repo, deps, seed, source tests, run)
    models = dbt.run_all()
    # all models were executed
    assert len(models) == 5
    assert all(r.status == "success" for r in models)
    # test the models
    tests = dbt.test()
    assert len(tests) == 20
    assert all(r.status == "pass" for r in tests)

    # get and display dataframe with customers
    qual_name = pipeline.sql_client().make_qualified_table_name
    customers = select_data(
        pipeline, f"SELECT * FROM {qual_name('customers')}", _execute_raw_query=True
    )
    assert len(customers) == 100
    orders = select_data(pipeline, f"SELECT * FROM {qual_name('orders')}", _execute_raw_query=True)
    assert len(orders) == 99


@dlt.source
def chess(
    chess_url: str = dlt.config.value,
    title: str = "GM",
    max_players: int = 2,
    year: int = 2022,
    month: int = 10,
):
    def _get_data_with_retry(path: str) -> StrAny:
        r = client.get(f"{chess_url}{path}")
        return r.json()

    @dlt.resource(write_disposition="replace")
    def players() -> Iterator[TDataItems]:
        # return players one by one, you could also return a list
        # that would be faster but we want to pass players item by item to the transformer
        yield from _get_data_with_retry(f"titled/{title}")["players"][:max_players]

    # this resource takes data from players and returns profiles
    # it uses `paralellized` flag to enable parallel run in thread pool.
    @dlt.transformer(data_from=players, write_disposition="replace", parallelized=True)
    def players_profiles(username: Any) -> TDataItems:
        print(f"getting {username} profile via thread {threading.current_thread().name}")
        sleep(1)  # add some latency to show parallel runs
        return _get_data_with_retry(f"player/{username}")

    # this resource takes data from players and returns games for the last month
    # if not specified otherwise
    @dlt.transformer(data_from=players, write_disposition="append")
    def players_games(username: Any) -> Iterator[TDataItems]:
        # https://api.chess.com/pub/player/{username}/games/{YYYY}/{MM}
        path = f"player/{username}/games/{year:04d}/{month:02d}"
        try:
            yield _get_data_with_retry(path)["games"]
        except requests.HTTPError as exc:
            # we allow players to not have games for some months
            if not exc.response.status_code == 404:
                raise exc

    return players(), players_profiles, players_games


@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, supports_dbt=True),
    ids=lambda x: x.name,
)
def test_run_chess_dbt(
    destination_config: DestinationTestConfiguration, dbt_venv: Venv, chess_package_path: str
) -> None:
    if destination_config.destination_type in ("mssql", "fabric"):
        pytest.skip(
            "mssql/fabric require non standard SQL syntax and we do not have specialized dbt"
            " package for it"
        )

    # provide chess url via environ
    os.environ["CHESS_URL"] = "https://api.chess.com/pub/"

    pipeline = destination_config.setup_pipeline(
        "chess_games", dataset_name="chess_dbt_test", dev_mode=True
    )
    assert pipeline.default_schema_name is None
    # get the runner for the "dbt_transform" package
    transforms = dlt.dbt.package(pipeline, chess_package_path, venv=dbt_venv)
    assert pipeline.default_schema_name is None
    # there's no data so the source tests will fail
    with pytest.raises(PrerequisitesException):
        transforms.run_all(source_tests_selector="source:*")
    # load data
    info = pipeline.run(chess(max_players=5, month=9), **destination_config.run_kwargs)
    print(info)
    assert pipeline.schema_names == ["chess"]
    # run all the steps (deps -> seed -> source tests -> run)
    # request all the source tests
    transforms.run_all(source_tests_selector="source:*")
    # run all the tests
    transforms.test()
    load_ids = select_data(
        pipeline,
        "SELECT load_id, schema_name, status FROM _dlt_loads ORDER BY status",
        _execute_raw_query=True,
    )
    assert len(load_ids) == 2
    view_player_games = select_data(
        pipeline, "SELECT * FROM view_player_games ORDER BY username, uuid", _execute_raw_query=True
    )
    assert len(view_player_games) > 0
    # run again
    transforms.run()
    # no new load ids - no new data in view table
    new_load_ids = select_data(
        pipeline,
        "SELECT load_id, schema_name, status FROM _dlt_loads ORDER BY status",
        _execute_raw_query=True,
    )
    new_view_player_games = select_data(
        pipeline, "SELECT * FROM view_player_games ORDER BY username, uuid", _execute_raw_query=True
    )
    assert load_ids == new_load_ids
    assert view_player_games == new_view_player_games


@pytest.mark.parametrize(
    "destination_config",
    destinations_configs(default_sql_configs=True, supports_dbt=True),
    ids=lambda x: x.name,
)
def test_run_chess_dbt_to_other_dataset(
    destination_config: DestinationTestConfiguration, dbt_venv: Venv, chess_package_path: str
) -> None:
    if destination_config.destination_type in ("mssql", "fabric"):
        pytest.skip(
            "mssql/fabric require non standard SQL syntax and we do not have specialized dbt"
            " package for it"
        )

    # provide chess url via environ
    os.environ["CHESS_URL"] = "https://api.chess.com/pub/"

    pipeline = destination_config.setup_pipeline(
        "chess_games", dataset_name="chess_dbt_test", dev_mode=True
    )
    # load each schema in separate dataset
    pipeline.config.use_single_dataset = False
    # assert pipeline.default_schema_name is None
    # get the runner for the "dbt_transform" package
    transforms = dlt.dbt.package(pipeline, chess_package_path, venv=dbt_venv)
    # assert pipeline.default_schema_name is None
    # load data
    info = pipeline.run(chess(max_players=5, month=9), **destination_config.run_kwargs)
    print(info)
    assert pipeline.schema_names == ["chess"]
    # store transformations in alternative dataset
    test_suffix = "alt"
    # inject the schema for test_suffix. due to use_single_dataset = False, we are able to create a sql client for it and the dataset
    # will clean up automatically
    pipeline._inject_schema(Schema(test_suffix))
    transforms.run_all(destination_dataset_name=info.dataset_name + "_" + test_suffix)
    # run all the tests on original dataset which will fail
    with pytest.raises(DBTProcessingError):
        transforms.test()
    # run tests on destination dataset where transformations actually are
    transforms.test(destination_dataset_name=info.dataset_name + "_" + test_suffix)
    # get load ids from the source dataset
    load_ids = select_data(
        pipeline, "SELECT load_id, schema_name, status FROM _dlt_loads ORDER BY status"
    )
    assert len(load_ids) == 1
    # status is 0, no more entries
    assert load_ids[0][2] == 0
    # get from destination dataset
    load_ids = select_data(
        pipeline,
        "SELECT load_id, schema_name, status FROM _dlt_loads ORDER BY status",
        schema_name=test_suffix,
        dataset_name=info.dataset_name + "_" + test_suffix,
    )
    # TODO: the package is not finished, both results should be here
    assert len(load_ids) == 1
    # status is 1, no more entries
    assert load_ids[0][2] == 1
