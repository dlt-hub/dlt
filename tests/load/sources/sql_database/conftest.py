from typing import Iterator, Any

import pytest

import dlt
from dlt.common.libs.sql_alchemy import sa
from dlt.sources.credentials import ConnectionStringCredentials
from tests.load.sources.sql_database.oracle_source import OracleSourceDB

try:
    from tests.load.sources.sql_database.postgres_source import PostgresSourceDB
    from tests.load.sources.sql_database.mssql_source import MSSQLSourceDB
except ModuleNotFoundError:
    PostgresSourceDB = Any  # type: ignore
    MSSQLSourceDB = Any  # type: ignore


@pytest.fixture(autouse=True)
def dispose_engines():
    yield
    import gc

    # will collect and dispose all hanging engines
    gc.collect()


def _create_postgres_db(**kwargs) -> Iterator[PostgresSourceDB]:
    credentials = dlt.secrets.get(
        "destination.postgres.credentials", expected_type=ConnectionStringCredentials
    )

    db = PostgresSourceDB(credentials, **kwargs)
    db.create_schema()
    try:
        db.create_tables()
        db.insert_data()
        yield db
    finally:
        db.drop_schema()


MSSQL_CONNECTION_URLS = {
    "pyodbc": (
        "mssql+pyodbc://sa:Strong%21Passw0rd@localhost:1433/master"
        "?driver=ODBC+Driver+18+for+SQL+Server&TrustServerCertificate=yes"
    ),
    "mssqlpython": (
        "mssql+mssqlpython://sa:Strong%21Passw0rd@localhost:1433/master?TrustServerCertificate=yes"
    ),
}


def _create_mssql_db(driver: str = "pyodbc", **kwargs: Any) -> Iterator[MSSQLSourceDB]:
    connection_url = MSSQL_CONNECTION_URLS[driver]
    credentials = ConnectionStringCredentials(connection_url)
    db = MSSQLSourceDB(credentials)
    db.create_database()
    db.create_schema()
    try:
        nullable = kwargs.get("nullable", True)

        db.create_tables(nullable)
        db.generate_users()
        yield db
    finally:
        pass


def _create_oracle_db(**kwargs: Any) -> Iterator[OracleSourceDB]:
    credentials = dlt.secrets.get(
        "destination.oracle.credentials", expected_type=ConnectionStringCredentials
    )
    db = OracleSourceDB(credentials)
    db.create_schema()
    try:
        nullable = kwargs.get("nullable", True)
        db.create_tables(nullable)
        db.generate_users()
        yield db
    finally:
        db.drop_tables()


@pytest.fixture(scope="function", params=["pyodbc", "mssqlpython"])
def mssql_driver(request: pytest.FixtureRequest) -> str:
    if request.param == "mssqlpython":
        pytest.importorskip("mssql_python")
        try:
            sa.engine.make_url("mssql+mssqlpython://").get_dialect()
        except sa.exc.NoSuchModuleError:
            pytest.skip("mssql+mssqlpython dialect requires SQLAlchemy 2.1")
    return request.param


@pytest.fixture(scope="function")
def mssql_db(request: pytest.FixtureRequest, mssql_driver: str) -> Iterator[MSSQLSourceDB]:
    kwargs = getattr(request, "param", {})
    yield from _create_mssql_db(mssql_driver, **kwargs)


@pytest.fixture(scope="function")
def mssql_db_with_decimals(mssql_db: MSSQLSourceDB) -> MSSQLSourceDB:
    mssql_db.create_decimals_table()
    return mssql_db


@pytest.fixture(scope="package")
def oracle_db(request: pytest.FixtureRequest) -> Iterator[OracleSourceDB]:
    kwargs = getattr(request, "param", {})
    yield from _create_oracle_db(**kwargs)


@pytest.fixture(scope="package")
def postgres_db(request: pytest.FixtureRequest) -> Iterator[PostgresSourceDB]:
    # Without unsupported types so we can test full schema load with connector-x
    yield from _create_postgres_db(with_unsupported_types=False)


@pytest.fixture(scope="package")
def postgres_db_unsupported_types(
    request: pytest.FixtureRequest,
) -> Iterator[PostgresSourceDB]:
    yield from _create_postgres_db(with_unsupported_types=True)
