from types import SimpleNamespace
from typing import Any, Dict, Generator, Iterator, List, Optional, Type
from uuid import UUID

import pytest

pytest.importorskip("sqlalchemy")

from dlt.common.libs.pyarrow import pyarrow as pa
from dlt.common.libs.sql_alchemy import sa
from dlt.common.schema.typing import TTableSchemaColumns
from dlt.sources.sql_database import (
    BaseTableLoader,
    NativeArrowNotAvailable,
    NativeArrowReader,
    TableLoader,
    helpers,
    register_native_arrow_reader,
)
from dlt.sources.sql_database.helpers import ConnectorXTableLoader
from dlt.sources.sql_database.native_arrow import (
    NATIVE_ARROW_READER_REGISTRY,
    ConnectorXArrowReader,
    MssqlPythonArrowReader,
    get_native_arrow_reader_class,
)
from dlt.sources.sql_database.oracle_arrow import OracleArrowReader

from tests.utils import capture_dlt_logger


class FakeReader(NativeArrowReader):
    """Reads the query in batches of one row with other types than rows have."""

    queries: List[str] = []
    received: List[Dict[str, Any]] = []
    refuse_after: Optional[int] = None
    closed = 0

    def read_batches(
        self, query: Any, backend_kwargs: Dict[str, Any]
    ) -> Generator[Any, None, None]:
        cls = type(self)
        cls.queries.append(str(query))
        cls.received.append(backend_kwargs)
        try:
            with self.loader.engine.connect() as conn:
                for idx, row in enumerate(conn.execute(query).fetchall()):
                    if idx == self.refuse_after:
                        raise NativeArrowNotAvailable("refused")
                    yield pa.table({"id": pa.array([row[0]], pa.int8())})
        finally:
            cls.closed += 1


@pytest.fixture
def fake_reader(monkeypatch: pytest.MonkeyPatch) -> Iterator[Type[FakeReader]]:
    class Reader(FakeReader):
        queries: List[str] = []
        received: List[Dict[str, Any]] = []

    monkeypatch.setitem(NATIVE_ARROW_READER_REGISTRY, "sqlite", Reader)
    yield Reader


@pytest.fixture
def sqlite_table() -> Any:
    engine = sa.create_engine("sqlite://")
    metadata = sa.MetaData()
    table = sa.Table("items", metadata, sa.Column("id", sa.Integer, primary_key=True))
    metadata.create_all(engine)
    with engine.begin() as conn:
        conn.execute(table.insert(), [{"id": i} for i in range(1, 5)])
    return engine, table


def make_loader(
    loader_class: Type[BaseTableLoader], sqlite_table: Any, backend: str = "pyarrow"
) -> BaseTableLoader:
    engine, table = sqlite_table
    columns: TTableSchemaColumns = {"id": {"name": "id", "data_type": "bigint"}}
    return loader_class(engine, backend, table, columns)  # type: ignore[arg-type]


def load_ids(loader: BaseTableLoader, **backend_kwargs: Any) -> List[List[int]]:
    """Ids of each batch, a batch of the fake reader has one row."""
    return [batch["id"].to_pylist() for batch in loader.load_rows(backend_kwargs)]


NATIVE_IDS = [[1], [2], [3], [4]]
ROW_IDS = [[1, 2, 3, 4]]


def make_engine_stub(name: str, driver: str) -> Any:
    return SimpleNamespace(dialect=SimpleNamespace(name=name, driver=driver))


@pytest.mark.parametrize(
    "name,driver,reader_class,enabled",
    [
        ("mssql", "mssqlpython", MssqlPythonArrowReader, True),
        ("oracle", "oracledb", OracleArrowReader, False),
        ("mssql", "pyodbc", None, None),
        ("oracle", "cx_oracle", None, None),
        ("postgresql", "psycopg2", None, None),
    ],
    ids=["mssql-python", "oracledb", "mssql-pyodbc", "oracle-cx_oracle", "postgres-psycopg2"],
)
def test_built_in_readers(
    name: str, driver: str, reader_class: Type[NativeArrowReader], enabled: bool
) -> None:
    found = get_native_arrow_reader_class(make_engine_stub(name, driver))

    assert found is reader_class
    if found:
        assert found.enabled_by_default is enabled


def test_register_reader(fake_reader: Type[FakeReader], monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "dlt.sources.sql_database.native_arrow.NATIVE_ARROW_READER_REGISTRY",
        dict(NATIVE_ARROW_READER_REGISTRY),
    )

    class OtherReader(FakeReader):
        pass

    # a dialect handles all drivers, a dialect with a driver comes first
    register_native_arrow_reader("postgresql", fake_reader)
    register_native_arrow_reader("postgresql+asyncpg", OtherReader)
    assert get_native_arrow_reader_class(make_engine_stub("postgresql", "psycopg2")) is fake_reader
    assert get_native_arrow_reader_class(make_engine_stub("postgresql", "asyncpg")) is OtherReader
    # built-in readers can be replaced
    register_native_arrow_reader("oracle+oracledb", fake_reader)
    assert get_native_arrow_reader_class(make_engine_stub("oracle", "oracledb")) is fake_reader

    with pytest.raises(ValueError, match="Must be a subclass of `NativeArrowReader`"):
        register_native_arrow_reader("postgresql", TableLoader)  # type: ignore[arg-type]


def test_reader_must_implement_read_batches(sqlite_table: Any) -> None:
    class Incomplete(NativeArrowReader):
        pass

    with pytest.raises(TypeError, match="read_batches"):
        Incomplete(make_loader(TableLoader, sqlite_table))  # type: ignore[abstract]


@pytest.mark.parametrize(
    "enabled_by_default,native_arrow,is_native",
    [
        (True, None, True),
        (True, True, True),
        (True, False, False),
        (False, None, False),
        (False, True, True),
        (False, False, False),
    ],
    ids=[
        "on-by-default",
        "on-by-default-enabled",
        "on-by-default-disabled",
        "opt-in",
        "opt-in-enabled",
        "opt-in-disabled",
    ],
)
def test_native_arrow_switch(
    enabled_by_default: bool,
    native_arrow: Optional[bool],
    is_native: bool,
    fake_reader: Type[FakeReader],
    sqlite_table: Any,
) -> None:
    fake_reader.enabled_by_default = enabled_by_default
    switch = {} if native_arrow is None else {"native_arrow": native_arrow}
    loader = make_loader(TableLoader, sqlite_table)

    batches = list(loader.load_rows({"tz": "UTC", **switch}))

    assert [batch["id"].to_pylist() for batch in batches] == (NATIVE_IDS if is_native else ROW_IDS)
    # the reader returned int8, batches have the hinted type
    assert {batch.schema.field("id").type for batch in batches} == {pa.int64()}
    # the switch is not for the reader
    assert fake_reader.received == ([{"tz": "UTC"}] if is_native else [])


@pytest.mark.parametrize("backend", ["sqlalchemy", "pandas"])
def test_other_backends_load_rows(
    fake_reader: Type[FakeReader], sqlite_table: Any, backend: str
) -> None:
    pytest.importorskip("pandas")
    items = list(make_loader(TableLoader, sqlite_table, backend).load_rows({"native_arrow": True}))

    assert fake_reader.queries == []
    assert len(items) == 1


@pytest.mark.parametrize(
    "backend_kwargs,warnings",
    [({}, 0), ({"native_arrow": True}, 1), ({"native_arrow": False}, 0)],
    ids=["default", "enabled", "disabled"],
)
@pytest.mark.parametrize("has_reader", [True, False], ids=["query-refused", "no-reader"])
def test_warns_when_enabled_reader_is_not_used(
    has_reader: bool,
    backend_kwargs: Dict[str, Any],
    warnings: int,
    fake_reader: Type[FakeReader],
    sqlite_table: Any,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    fake_reader.refuse_after = 0
    if not has_reader:
        monkeypatch.delitem(NATIVE_ARROW_READER_REGISTRY, "sqlite")

    with capture_dlt_logger(caplog):
        ids = load_ids(make_loader(TableLoader, sqlite_table), **backend_kwargs)

    assert ids == ROW_IDS
    messages = [record.getMessage() for record in caplog.records]
    assert len(messages) == warnings
    assert all("table `items`" in message for message in messages)


def test_column_without_hint_keeps_driver_type(
    fake_reader: Type[FakeReader], sqlite_table: Any
) -> None:
    loader = make_loader(TableLoader, sqlite_table)
    loader.columns = {"id": {"name": "id"}}

    assert {batch.schema.field("id").type for batch in loader.load_rows()} == {pa.int8()}


@pytest.mark.skipif(not hasattr(pa, "uuid"), reason="pyarrow has no arrow.uuid extension")
@pytest.mark.parametrize("hint", [{"data_type": "text"}, {}], ids=["text", "no-hint"])
def test_uuids_of_reader_are_text(
    hint: Dict[str, Any], sqlite_table: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    id_ = UUID("6f9619ff-8b86-d011-b42d-00c04fc964ff")

    class UuidReader(NativeArrowReader):
        def read_batches(
            self, query: Any, backend_kwargs: Dict[str, Any]
        ) -> Generator[Any, None, None]:
            storage = pa.array([id_.bytes, None], pa.binary(16))
            yield pa.table({"id": pa.ExtensionArray.from_storage(pa.uuid(), storage)})

    monkeypatch.setitem(NATIVE_ARROW_READER_REGISTRY, "sqlite", UuidReader)
    loader = make_loader(TableLoader, sqlite_table)
    loader.columns = {"id": {"name": "id", **hint}}  # type: ignore[typeddict-item]

    batch = next(iter(loader.load_rows()))

    assert batch.schema.field("id").type == pa.string()
    assert batch["id"].to_pylist() == [str(id_), None]


def test_refused_query_loads_rows(fake_reader: Type[FakeReader], sqlite_table: Any) -> None:
    fake_reader.refuse_after = 0

    assert load_ids(make_loader(TableLoader, sqlite_table)) == ROW_IDS
    assert len(fake_reader.queries) == 1


def test_refusal_after_first_batch_does_not_repeat_rows(
    fake_reader: Type[FakeReader], sqlite_table: Any
) -> None:
    fake_reader.refuse_after = 2
    batches = make_loader(TableLoader, sqlite_table).load_rows()

    assert [next(batches)["id"].to_pylist(), next(batches)["id"].to_pylist()] == [[1], [2]]
    with pytest.raises(NativeArrowNotAvailable, match="refused"):
        next(batches)


def test_stopped_load_closes_reader(fake_reader: Type[FakeReader], sqlite_table: Any) -> None:
    batches: Any = make_loader(TableLoader, sqlite_table).load_rows()
    next(batches)
    assert fake_reader.closed == 0

    batches.close()

    assert fake_reader.closed == 1


def test_derived_loader_inherits_reader(fake_reader: Type[FakeReader], sqlite_table: Any) -> None:
    class FilteredLoader(TableLoader):
        def make_query(self) -> Any:
            return self._make_query().where(self.table.c.id > 2)

    assert load_ids(make_loader(FilteredLoader, sqlite_table)) == [[3], [4]]
    assert len(fake_reader.queries) == 1


@pytest.mark.parametrize(
    "backend_kwargs,expected",
    [({}, NATIVE_IDS), ({"native_arrow": False}, [[1, 2], [3, 4]])],
    ids=["default", "disabled"],
)
def test_derived_loader_controls_execution(
    fake_reader: Type[FakeReader],
    sqlite_table: Any,
    backend_kwargs: Dict[str, Any],
    expected: List[List[int]],
) -> None:
    class PaginatedLoader(TableLoader):
        def _load_rows(self, query: Any, backend_kwargs: Dict[str, Any]) -> Iterator[Any]:
            for offset in (0, 2):
                yield from super()._load_rows(query.limit(2).offset(offset), backend_kwargs)

    # each page is loaded like any other query
    assert load_ids(make_loader(PaginatedLoader, sqlite_table), **backend_kwargs) == expected
    assert len(fake_reader.queries) == (2 if expected is NATIVE_IDS else 0)

    class RowLoader(TableLoader):
        def _load_rows(self, query: Any, backend_kwargs: Dict[str, Any]) -> Iterator[Any]:
            with self.engine.connect() as conn:
                yield from self._convert_result(conn.execute(query), backend_kwargs)

    fake_reader.queries.clear()
    assert load_ids(make_loader(RowLoader, sqlite_table), **backend_kwargs) == ROW_IDS
    assert fake_reader.queries == []


@pytest.mark.parametrize("backend_kwargs", [{}, {"native_arrow": True}], ids=["default", "enabled"])
def test_derived_loader_that_converts_results_gets_rows(
    fake_reader: Type[FakeReader], sqlite_table: Any, backend_kwargs: Dict[str, Any]
) -> None:
    class MaskingLoader(TableLoader):
        def _convert_result(self, result: Any, backend_kwargs: Dict[str, Any]) -> Iterator[Any]:
            for table in super()._convert_result(result, backend_kwargs):
                yield table.set_column(0, "id", pa.array([0] * table.num_rows))

    # tables from the driver would not be masked
    assert load_ids(make_loader(MaskingLoader, sqlite_table), **backend_kwargs) == [[0, 0, 0, 0]]
    assert fake_reader.queries == []


def test_derived_loader_overrides_reader(fake_reader: Type[FakeReader], sqlite_table: Any) -> None:
    class OwnReader(FakeReader):
        queries: List[str] = []

        def convert_batch(self, table: Any, backend_kwargs: Dict[str, Any]) -> Any:
            return table

    class OwnReaderLoader(TableLoader):
        def get_native_arrow_reader_class(self) -> Optional[Type[NativeArrowReader]]:
            return OwnReader

    batches = list(make_loader(OwnReaderLoader, sqlite_table).load_rows())
    assert len(OwnReader.queries) == 1
    # this reader keeps the types of the driver
    assert batches[0].schema.field("id").type == pa.int8()

    class NoReaderLoader(TableLoader):
        def get_native_arrow_reader_class(self) -> Optional[Type[NativeArrowReader]]:
            return None

    assert load_ids(make_loader(NoReaderLoader, sqlite_table), native_arrow=True) == ROW_IDS
    assert fake_reader.queries == []


def test_base_loader_dispatches_to_reader(fake_reader: Type[FakeReader], sqlite_table: Any) -> None:
    class CustomLoader(BaseTableLoader):
        def load_rows(self, backend_kwargs: Dict[str, Any] = None) -> Iterator[Any]:
            is_loaded = yield from self._load_native_arrow(self.make_query(), backend_kwargs or {})
            assert is_loaded

    assert load_ids(make_loader(CustomLoader, sqlite_table)) == NATIVE_IDS


@pytest.mark.parametrize("native_arrow", [True, False])
def test_connectorx_loader_ignores_switch(
    native_arrow: bool, sqlite_table: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    received: List[Dict[str, Any]] = []

    def read_batches(
        self: ConnectorXArrowReader, query: Any, backend_kwargs: Dict[str, Any]
    ) -> Generator[Any, None, None]:
        received.append(backend_kwargs)
        yield pa.table({"id": pa.array([1], pa.int8())})

    monkeypatch.setattr(ConnectorXArrowReader, "read_batches", read_batches)
    loader = make_loader(ConnectorXTableLoader, sqlite_table, "connectorx")
    batches = list(loader.load_rows({"return_type": "arrow", "native_arrow": native_arrow}))

    assert received == [{"return_type": "arrow"}]
    # connectorx keeps its own types
    assert batches[0].schema.field("id").type == pa.int8()


@pytest.mark.parametrize(
    "url,has_psycopg2,drivername",
    [
        ("postgresql://u:p%40%2Fs@h:5432/d?sslmode=require", True, "postgresql+psycopg2"),
        ("postgresql://u:p%40%2Fs@h:5432/d?sslmode=require", False, "postgresql"),
        ("postgresql+psycopg://u:p@h/d", True, "postgresql+psycopg"),
        ("mysql://u:p@h/d", True, "mysql"),
    ],
    ids=["psycopg2-installed", "psycopg2-missing", "explicit-driver", "other-dialect"],
)
def test_default_postgres_driver(
    url: str, has_psycopg2: bool, drivername: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(helpers, "find_spec", lambda _: object() if has_psycopg2 else None)
    original = sa.engine.make_url(url)

    adapted = helpers._set_default_postgres_driver(original)

    assert adapted.drivername == drivername
    assert adapted.set(drivername=original.drivername) == original
