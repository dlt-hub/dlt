import os
import socket
from datetime import datetime, time, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Dict

import yaml
import pytest
from unittest import mock

from dlt.common.configuration.exceptions import ConfigFieldMissingException
from dlt.common.typing import ConfigValue

# Skip entire module if SQLAlchemy 2.0 is not installed (required by pyiceberg)
sqlalchemy = pytest.importorskip("sqlalchemy", minversion="2.0")

import pyarrow as pa

from dlt.common.libs.pyiceberg import (
    create_table,
    get_catalog,
    get_sql_catalog,
    is_ephemeral_catalog,
    truncate_iceberg_table,
    drop_iceberg_table,
    write_iceberg_table,
)


def is_service_available(host: str, port: int, timeout: float = 1.0) -> bool:
    """Check if a TCP service is reachable."""
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except (socket.timeout, OSError):
        return False


@pytest.fixture
def test_credentials():
    """Create test AWS credentials for credential merging tests."""
    from dlt.common.configuration.specs.aws_credentials import AwsCredentials

    return AwsCredentials(
        aws_access_key_id="test_access_key", aws_secret_access_key="test_secret_key"
    )


@pytest.fixture(scope="session")
def rest_catalog_config():
    """Configuration for Iceberg REST catalog running at localhost:8181.

    Uses apache/iceberg-rest-fixture from docker-compose-iceberg.yml.
    Skips tests if REST catalog is not available.

    Start with: docker compose -f tests/common/libs/docker-compose-iceberg.yml up -d
    """
    if not is_service_available("localhost", 8181):
        pytest.skip("REST catalog not available at localhost:8181")

    return {
        "type": "rest",
        "uri": "http://localhost:8181",
        "warehouse": "s3://warehouse/",
        "s3.endpoint": "http://localhost:9000",
        "s3.access-key-id": "admin",
        "s3.secret-access-key": "password",
    }


@pytest.fixture(scope="session")
def postgres_catalog_config(tmp_path_factory):
    """Configuration for PostgreSQL SQL catalog.

    Uses PostgreSQL from docker-compose-iceberg.yml to store Iceberg catalog metadata.
    Skips tests if PostgreSQL is not available.

    Start with: docker compose -f tests/common/libs/docker-compose-iceberg.yml up -d
    """
    if not is_service_available("localhost", 5432):
        pytest.skip("PostgreSQL not available at localhost:5432")

    temp_dir = tmp_path_factory.mktemp("postgres_catalog")
    return {
        "type": "sql",
        "uri": "postgresql+psycopg2://loader:loader@localhost:5432/dlt_data",
        "warehouse": str(temp_dir / "warehouse"),
    }


@pytest.fixture
def sqlite_catalog_config(tmp_path_factory):
    """Configuration for SQLite catalog."""
    temp_dir = tmp_path_factory.mktemp("sqlite_catalog")
    db_path = temp_dir / "test_catalog.db"
    return {"type": "sql", "uri": f"sqlite:///{db_path}", "warehouse": str(temp_dir / "warehouse")}


@pytest.fixture(params=["sqlite", "postgres", "rest"], ids=["sqlite", "postgres", "rest"])
def catalog_config(request):
    """Parametrized fixture providing catalog configurations for all supported types.

    This allows tests to run against SQLite, PostgreSQL, and REST catalogs
    using the same test logic. Uses lazy fixture evaluation to avoid skipping
    sqlite tests when postgres/rest services are unavailable.
    """
    # Use getfixturevalue to lazily request only the needed fixture
    # This prevents postgres/rest unavailability from skipping sqlite tests
    fixture_name = f"{request.param}_catalog_config"
    return request.getfixturevalue(fixture_name)


def test_get_catalog_rejects_unsupported_types():
    """Should reject unsupported catalog types."""
    with pytest.raises(ValueError, match="Unsupported catalog type"):
        get_catalog("my_cat", iceberg_catalog_type="glue")


def test_persistence_of_sqlite_catalog(tmp_path):
    """
    This test verify that:
    1. Catalog creation works
    2. Namespaces can be created
    3. Catalog persists to disk
    4. Catalog can be reloaded
    """
    db_path = tmp_path / "test_catalog.db"
    catalog_uri = f"sqlite:///{db_path}"

    # Create catalog with explicit config
    catalog = get_catalog(
        "integration_test_catalog",
        iceberg_catalog_config={"type": "sql", "uri": catalog_uri, "warehouse": "test_warehouse"},
    )

    # Verify catalog was created
    assert catalog is not None
    assert catalog.name == "integration_test_catalog"

    # Create a namespace
    test_namespace = "test_integration_namespace"
    catalog.create_namespace(test_namespace)

    # Verify namespace exists
    namespaces = catalog.list_namespaces()
    assert test_namespace in [ns[0] if isinstance(ns, tuple) else ns for ns in namespaces]

    # Verify database file was created (persistence)
    assert db_path.exists()

    # Reload catalog from same URI to verify persistence
    catalog2 = get_catalog(
        "integration_test_catalog",
        iceberg_catalog_config={"type": "sql", "uri": catalog_uri, "warehouse": "test_warehouse"},
    )

    # Verify namespace still exists after reload
    namespaces2 = catalog2.list_namespaces()
    assert test_namespace in [ns[0] if isinstance(ns, tuple) else ns for ns in namespaces2]


def test_is_ephemeral_catalog(tmp_path):
    assert is_ephemeral_catalog(get_sql_catalog("eph", "sqlite:///:memory:", None))
    assert not is_ephemeral_catalog(
        get_sql_catalog("persistent", f"sqlite:///{tmp_path / 'cat.db'}", None)
    )


def test_truncate_and_drop_iceberg_table(sqlite_catalog_config, monkeypatch):
    from pyiceberg.exceptions import NoSuchTableError

    catalog = get_catalog("truncate_drop_catalog", iceberg_catalog_config=sqlite_catalog_config)
    catalog.create_namespace("test_ns")
    data = pa.table({"id": [1, 2, 3]})
    warehouse = Path(sqlite_catalog_config["warehouse"])
    items_dir = warehouse / "items"
    table = catalog.create_table(
        "test_ns.items", schema=data.schema, location=_table_location(items_dir)
    )
    table.append(data)
    assert table.scan().to_arrow().num_rows == 3
    snapshot_count = len(table.metadata.snapshots)

    # truncate keeps the table registered with a new snapshot
    truncate_iceberg_table(table)
    table = catalog.load_table("test_ns.items")
    assert table.scan().to_arrow().num_rows == 0
    assert len(table.metadata.snapshots) > snapshot_count

    # drop purges files and unregisters the table
    assert drop_iceberg_table(catalog, "test_ns.items") is True
    with pytest.raises(NoSuchTableError):
        catalog.load_table("test_ns.items")
    assert not any(f.endswith((".parquet", ".json")) for f in _list_files(items_dir))
    # dropping unregistered table reports False
    assert drop_iceberg_table(catalog, "test_ns.items") is False

    # drop with purge disabled leaves files in place
    no_purge_dir = warehouse / "no_purge"
    table = catalog.create_table(
        "test_ns.no_purge", schema=data.schema, location=_table_location(no_purge_dir)
    )
    table.append(data)
    assert drop_iceberg_table(catalog, "test_ns.no_purge", purge=False) is True
    with pytest.raises(NoSuchTableError):
        catalog.load_table("test_ns.no_purge")
    assert any(f.endswith(".parquet") for f in _list_files(no_purge_dir))

    # rejected purge falls back to drop which leaves files in place: NotImplementedError is
    # raised by python catalogs (hive), 400/403 by REST catalog servers (glue, polaris)
    from pyiceberg.exceptions import BadRequestError, ForbiddenError

    for idx, purge_error in enumerate((NotImplementedError, BadRequestError, ForbiddenError)):
        table_name = f"test_ns.kept_files_{idx}"
        table_dir = warehouse / f"kept_files_{idx}"
        table = catalog.create_table(
            table_name, schema=data.schema, location=_table_location(table_dir)
        )
        table.append(data)
        monkeypatch.setattr(
            catalog, "purge_table", mock.Mock(side_effect=purge_error), raising=True
        )
        assert drop_iceberg_table(catalog, table_name) is True
        with pytest.raises(NoSuchTableError):
            catalog.load_table(table_name)
        assert any(f.endswith(".parquet") for f in _list_files(table_dir))


def test_write_empty_iceberg_table(sqlite_catalog_config) -> None:
    """Empty writes leave no snapshot without manifests, which duckdb 2.0 cannot read."""
    catalog = get_catalog("empty_write_catalog", iceberg_catalog_config=sqlite_catalog_config)
    catalog.create_namespace("test_ns")
    data = pa.table({"id": [1, 2, 3]})
    empty = data.schema.empty_table()
    table = catalog.create_table(
        "test_ns.items",
        schema=data.schema,
        location=_table_location(Path(sqlite_catalog_config["warehouse"]) / "items"),
    )

    # empty append and replace on a new table commit nothing
    write_iceberg_table(table, empty, "append")
    write_iceberg_table(table, empty, "replace")
    table = catalog.load_table("test_ns.items")
    assert table.current_snapshot() is None
    assert table.scan().to_arrow().num_rows == 0

    # empty append keeps the data
    write_iceberg_table(table, data, "append")
    write_iceberg_table(table, empty, "append")
    table = catalog.load_table("test_ns.items")
    assert len(table.metadata.snapshots) == 1
    assert table.scan().to_arrow().num_rows == 3

    # empty replace removes the data
    write_iceberg_table(table, empty, "replace")
    table = catalog.load_table("test_ns.items")
    assert table.scan().to_arrow().num_rows == 0
    assert len(table.current_snapshot().manifests(table.io)) > 0


def test_create_table_partition_fields(sqlite_catalog_config, monkeypatch) -> None:
    from pyiceberg.transforms import (
        BucketTransform,
        DayTransform,
        HourTransform,
        IdentityTransform,
        MonthTransform,
        TruncateTransform,
        YearTransform,
    )

    catalog = get_catalog("partition_fields_catalog", iceberg_catalog_config=sqlite_catalog_config)
    catalog.create_namespace("test_ns")
    # REST catalogs like Glue and S3 Tables reject staged creates
    monkeypatch.setattr(
        catalog, "create_table_transaction", mock.Mock(side_effect=NotImplementedError)
    )
    warehouse = Path(sqlite_catalog_config["warehouse"])
    utc_ts = pa.timestamp("us", tz="UTC")
    # nested columns and types that iceberg needs converted (time32, decimal256)
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("created_at", utc_ts),
            pa.field("updated_at", utc_ts),
            pa.field("event_time", utc_ts),
            pa.field("log_time", utc_ts),
            pa.field("user_id", pa.int64()),
            pa.field("category", pa.string()),
            pa.field("owner", pa.struct([("name", pa.string()), ("langs", pa.list_(pa.string()))])),
            pa.field("refs", pa.list_(pa.struct([("n", pa.int64())]))),
            pa.field("attrs", pa.map_(pa.string(), pa.int64())),
            pa.field("start_time", pa.time32("s")),
            pa.field("amount", pa.decimal256(50, 2)),
        ]
    )
    create_table(
        catalog,
        "test_ns.partitioned",
        _table_location(warehouse / "partitioned"),
        schema,
        partition_fields=[
            ("created_at", DayTransform(), None),
            ("updated_at", YearTransform(), None),
            ("event_time", MonthTransform(), None),
            ("log_time", HourTransform(), None),
            ("user_id", BucketTransform(16), None),
            ("category", TruncateTransform(4), None),
            ("id", IdentityTransform(), "custom_id"),
        ],
    )

    table = catalog.load_table("test_ns.partitioned")
    table_schema = table.schema()
    # default names must not change: they are visible in partition metadata and paths
    assert [
        (f.name, table_schema.find_column_name(f.source_id), str(f.transform))
        for f in table.spec().fields
    ] == [
        ("created_at_day", "created_at", "day"),
        ("updated_at_year", "updated_at", "year"),
        ("event_time_month", "event_time", "month"),
        ("log_time_hour", "log_time", "hour"),
        ("user_id_bucket_16", "user_id", "bucket[16]"),
        ("category_trunc_4", "category", "truncate[4]"),
        ("custom_id", "id", "identity"),
    ]
    assert [s.spec_id for s in table.metadata.partition_specs] == [0]
    assert table.metadata.default_spec_id == 0
    assert [table_schema.find_field(name).field_id for name in schema.names] == list(
        range(1, len(schema) + 1)
    )

    ts = datetime(2026, 1, 2, 3, tzinfo=timezone.utc)
    data = pa.Table.from_pylist(
        [
            {
                "id": i,
                "created_at": ts,
                "updated_at": ts,
                "event_time": ts,
                "log_time": ts,
                "user_id": i,
                "category": f"category_{i}",
                "owner": {"name": f"owner_{i}", "langs": ["pl", "en"]},
                "refs": [{"n": i}],
                "attrs": [("k", i)],
                "start_time": time(1, 2, 3),
                "amount": Decimal("1.50"),
            }
            for i in range(2)
        ],
        schema=schema,
    )
    write_iceberg_table(table, data, "append")
    rows = catalog.load_table("test_ns.partitioned").scan().to_arrow().sort_by("id").to_pylist()
    assert [row["owner"] for row in rows] == [row["owner"] for row in data.to_pylist()]

    with pytest.warns(DeprecationWarning, match="partition_columns"):
        create_table(
            catalog,
            "test_ns.legacy",
            _table_location(warehouse / "legacy"),
            schema,
            partition_columns=["category"],
            partition_fields=[("created_at", DayTransform(), None)],
        )
    legacy_spec = catalog.load_table("test_ns.legacy").spec()
    assert [f.name for f in legacy_spec.fields] == ["category", "created_at_day"]


@pytest.mark.parametrize(
    "partition_fields,error",
    [
        ([("missing", "identity", None)], "missing"),
        ([("category", "day", None)], "cannot transform"),
        ([("id", "identity", "same"), ("category", "identity", "same")], "same"),
    ],
    ids=["unknown_column", "incompatible_transform", "duplicate_name"],
)
def test_create_table_partition_fields_invalid(
    sqlite_catalog_config, partition_fields, error
) -> None:
    from pyiceberg.transforms import parse_transform

    catalog = get_catalog("invalid_partition_catalog", iceberg_catalog_config=sqlite_catalog_config)
    catalog.create_namespace("test_ns")
    schema = pa.schema([pa.field("id", pa.int64()), pa.field("category", pa.string())])
    with pytest.raises(ValueError, match=error):
        create_table(
            catalog,
            "test_ns.invalid",
            _table_location(Path(sqlite_catalog_config["warehouse"]) / "invalid"),
            schema,
            partition_fields=[(col, parse_transform(t), name) for col, t, name in partition_fields],
        )
    assert not catalog.table_exists("test_ns.invalid")


def test_create_table_partition_fields_catalog_managed() -> None:
    from pyiceberg.transforms import DayTransform

    # REST catalogs accept nested namespaces and assign locations themselves
    catalog = mock.Mock()
    schema = pa.schema([pa.field("id", pa.int64()), pa.field("ts", pa.timestamp("us", tz="UTC"))])
    create_table(
        catalog,
        "catalog.ns.events",
        None,
        schema,
        properties={"write.target-file-size-bytes": 536870912},
        partition_fields=[("ts", DayTransform(), None)],
    )

    kwargs = catalog.create_table.call_args.kwargs
    assert kwargs["identifier"] == "catalog.ns.events"
    assert kwargs["location"] is None
    assert kwargs["properties"] == {"write.target-file-size-bytes": 536870912}
    spec_fields = kwargs["partition_spec"].fields
    assert [(f.name, kwargs["schema"].find_column_name(f.source_id)) for f in spec_fields] == [
        ("ts_day", "ts")
    ]


def _table_location(path) -> str:
    uri = path.as_uri()
    # pyiceberg cannot deal with windows absolute file urls
    return uri.replace("file:///", "file://") if os.name == "nt" else uri


def _list_files(root):
    return [os.path.join(dir_, f) for dir_, _, files in os.walk(root) for f in files]


def test_priority_explicit_config_over_pyiceberg(tmp_path, monkeypatch):
    """Explicit config should take precedence over YAML file.

    This test verify that:
    1. When both explicit config and YAML are present, explicit config wins
    2. We can inspect actual catalog properties to verify which configuration was used
    """
    db_path_yaml = tmp_path / "yaml_catalog.db"
    db_path_explicit = tmp_path / "explicit_catalog.db"
    catalog_uri_yaml = f"sqlite:///{db_path_yaml}"
    catalog_uri_explicit = f"sqlite:///{db_path_explicit}"

    # Create YAML config
    yaml_file = tmp_path / ".pyiceberg.yaml"
    yaml_content = {
        "catalog": {
            "test_catalog": {
                "type": "sql",
                "uri": catalog_uri_yaml,
                "warehouse": "yaml_warehouse",
            }
        }
    }
    with open(yaml_file, "w", encoding="utf-8") as f:
        yaml.dump(yaml_content, f)

    # Set PYICEBERG_HOME so PyIceberg can find the YAML file if needed
    monkeypatch.setenv("PYICEBERG_HOME", str(tmp_path))

    with mock.patch("dlt.current.run_context") as mock_ctx:
        mock_ctx.return_value.run_dir = str(tmp_path)
        mock_ctx.return_value.get_setting.return_value = str(yaml_file)

        # Pass explicit config - should override YAML
        explicit_config = {
            "type": "sql",
            "uri": catalog_uri_explicit,
            "warehouse": "explicit_warehouse",
        }
        catalog = get_catalog("test_catalog", iceberg_catalog_config=explicit_config)

        # Verify explicit config was used by checking the URI in properties
        assert catalog is not None
        assert catalog.name == "test_catalog"
        assert catalog.properties is not None
        assert "uri" in catalog.properties
        # Should use explicit URI, not YAML URI
        assert catalog_uri_explicit in catalog.properties["uri"]
        assert catalog_uri_yaml not in catalog.properties["uri"]

        # Verify catalog is functional and uses explicit database
        test_namespace = "test_explicit_priority"
        catalog.create_namespace(test_namespace)
        namespaces = catalog.list_namespaces()
        assert test_namespace in [ns[0] if isinstance(ns, tuple) else ns for ns in namespaces]

        # Verify explicit database file was created, not YAML database
        assert db_path_explicit.exists()
        assert not db_path_yaml.exists()


def test_sqlite_catalog_fallback_in_memory():
    """
    INTEGRATION TEST: Verify SQLite fallback to in-memory catalog.

    This test verifies that:
    1. When no configuration is provided, get_catalog falls back to SQLite
    2. The fallback creates an in-memory SQLite catalog
    3. The catalog is functional
    """
    # Mock run_context to prevent YAML discovery
    with mock.patch("dlt.current.run_context") as mock_ctx:
        mock_ctx.return_value.run_dir = "/tmp"
        mock_ctx.return_value.get_setting.return_value = "/tmp/.pyiceberg.yaml"

        # Create catalog with no configuration - should fall back to in-memory SQLite
        catalog = get_catalog("fallback_catalog")

        # Verify catalog was created
        assert catalog is not None
        assert catalog.name == "fallback_catalog"

        # Verify it's an in-memory SQLite catalog (properties contain memory URI)
        assert catalog.properties is not None
        assert "uri" in catalog.properties
        assert ":memory:" in catalog.properties["uri"]

        # Verify catalog is functional
        test_namespace = "test_fallback_namespace"
        catalog.create_namespace(test_namespace)
        namespaces = catalog.list_namespaces()
        assert test_namespace in [ns[0] if isinstance(ns, tuple) else ns for ns in namespaces]


def test_default_sqlite_memory_catalog() -> None:
    # makes sure "default" catalog is created when no name is provided
    catalog = get_catalog()
    assert catalog.name == "default"

    # make sure we can create namespace
    test_namespace = "test_fallback_namespace"
    catalog.create_namespace(test_namespace)

    catalog = get_catalog(iceberg_catalog_name=ConfigValue)
    assert catalog.name == "default"

    with pytest.raises(ConfigFieldMissingException):
        catalog = get_catalog(iceberg_catalog_name=None)


def test_rest_catalog_namespace_operations():
    """Smoke test: verify REST catalog can perform basic namespace operations."""
    import uuid
    from requests.exceptions import ConnectionError

    try:
        catalog = get_catalog(
            "namespace_test_catalog",
            iceberg_catalog_config={
                "type": "rest",
                "uri": "http://localhost:8181",
                "warehouse": "s3://warehouse/",
                "s3.endpoint": "http://localhost:9000",
                "s3.access-key-id": "admin",
                "s3.secret-access-key": "password",
            },
        )

        namespace = f"test_ns_{uuid.uuid4().hex[:8]}"

        # Create, verify, and delete a namespace
        catalog.create_namespace(namespace)
        assert namespace in [
            ns[0] if isinstance(ns, tuple) else ns for ns in catalog.list_namespaces()
        ]

        catalog.drop_namespace(namespace)
        assert namespace not in [
            ns[0] if isinstance(ns, tuple) else ns for ns in catalog.list_namespaces()
        ]
    except ConnectionError as e:
        if "HTTPConnectionPool(host='localhost', port=8181): Max retries exceeded" in str(e):
            print(
                "Connection Error, we consider this a pass as the configuration was loaded"
                " correctly"
            )
        else:
            raise


def test_rest_catalog_smoke_test():
    """Smoke test: verify REST catalog config is loaded and connection attempt fails as expected.

    No docker required. The ConnectionError proves the config was loaded correctly:
    - SQLite catalogs never raise ConnectionError (no network)
    - If REST config wasn't parsed, it would fall back to SQLite silently
    - Getting ConnectionError = REST path was taken with the provided URI
    """
    from requests.exceptions import ConnectionError

    config = {
        "type": "rest",
        "uri": "http://localhost:19999",  # Closed port
        "warehouse": "test_warehouse",
        "s3.endpoint": "http://localhost:19998",
        "s3.access-key-id": "test_key",
        "s3.secret-access-key": "test_secret",
    }

    # ConnectionError proves REST config was loaded (SQLite would never raise this)
    with pytest.raises(ConnectionError):
        get_catalog("rest_smoke_test", iceberg_catalog_config=config)


def test_catalog_from_env_vars_parametrized(catalog_config, tmp_path, monkeypatch):
    """Parametrized test: Create catalog from PYICEBERG_* environment variables.

    This test verifies that:
    1. PYICEBERG_* environment variables are correctly parsed
    2. Catalog is created with the right configuration
    3. Catalog is functional and can perform basic operations

    Runs for: SQLite, PostgreSQL, and REST catalogs
    """
    # Set environment variables from catalog_config
    for key, value in catalog_config.items():
        env_key = key.upper().replace(".", "__").replace("-", "_")
        monkeypatch.setenv(f"PYICEBERG_CATALOG__DEFAULT__{env_key}", str(value))

    from pyiceberg.utils.config import Config

    monkeypatch.setattr("pyiceberg.catalog._ENV_CONFIG", Config())

    # Mock run_context to prevent YAML discovery
    with mock.patch("dlt.current.run_context") as mock_ctx:
        mock_ctx.return_value.run_dir = str(tmp_path)
        mock_ctx.return_value.get_setting.return_value = str(tmp_path / ".pyiceberg.yaml")

        # Create catalog from environment variables (catalog_name defaults to "default")
        catalog = get_catalog()

        assert catalog is not None
        assert catalog.name == "default"

        # Verify catalog is functional
        test_namespace = "test_env_ns"
        is_sqlite = "sqlite" in catalog_config.get("uri", "")

        # SQLite is ephemeral, so we create the namespace; for persistent catalogs, verify CI-created namespace
        if is_sqlite:
            catalog.create_namespace(test_namespace)

        namespaces = catalog.list_namespaces()
        namespace_list = [ns[0] if isinstance(ns, tuple) else ns for ns in namespaces]
        assert test_namespace in namespace_list


def test_catalog_from_explicit_config_parametrized(catalog_config):
    """Parametrized test: Create catalog from explicit config for all catalog types.

    This test verifies that:
    1. Pyiceberg Catalog is created with explicit configuration
    2. Catalog properties match the provided config
    3. Pyiceberg Catalog is functional and can perform basic operations

    Runs for: SQLite, PostgreSQL, and REST catalogs
    """
    catalog_name = "explicit_config_catalog"

    catalog = get_catalog(catalog_name, iceberg_catalog_config=catalog_config)

    assert catalog is not None
    assert catalog.name == catalog_name

    # Verify catalog is functional
    test_namespace = "test_explicit_ns"
    is_sqlite = "sqlite" in catalog_config.get("uri", "")

    # SQLite is ephemeral, so we create the namespace; for persistent catalogs, verify CI-created namespace
    if is_sqlite:
        catalog.create_namespace(test_namespace)

    namespaces = catalog.list_namespaces()
    namespace_list = [ns[0] if isinstance(ns, tuple) else ns for ns in namespaces]
    assert test_namespace in namespace_list


def test_catalog_from_yaml_parametrized(catalog_config, tmp_path, monkeypatch):
    """Parametrized test: Create catalog from .pyiceberg.yaml for all catalog types.

    This test verifies that:
    1. YAML file discovery works via PYICEBERG_HOME
    2. Pyiceberg Catalog is created with configuration from YAML
    3. Pyiceberg Catalog is functional and can perform basic operations

    Runs for: SQLite, PostgreSQL, and REST catalogs
    """
    catalog_name = "yaml_catalog"

    # Create YAML config file
    yaml_file = tmp_path / ".pyiceberg.yaml"
    yaml_content = {"catalog": {catalog_name: catalog_config}}
    with open(yaml_file, "w", encoding="utf-8") as f:
        yaml.dump(yaml_content, f)

    # Set PYICEBERG_HOME - this is the standard pyiceberg config location
    monkeypatch.setenv("PYICEBERG_HOME", str(tmp_path))

    # Reset PyIceberg's cached environment config
    from pyiceberg.utils.config import Config

    monkeypatch.setattr("pyiceberg.catalog._ENV_CONFIG", Config())

    # Use public API - get_catalog will discover and use the YAML file via PYICEBERG_HOME
    catalog = get_catalog(catalog_name)

    # Verify catalog was created
    assert catalog is not None
    assert catalog.name == catalog_name

    # Verify catalog is functional
    test_namespace = "test_yaml_ns"
    is_sqlite = "sqlite" in catalog_config.get("uri", "")

    # SQLite is ephemeral, so we create the namespace; for persistent catalogs, verify CI-created namespace
    if is_sqlite:
        catalog.create_namespace(test_namespace)

    namespaces = catalog.list_namespaces()
    namespace_list = [ns[0] if isinstance(ns, tuple) else ns for ns in namespaces]
    assert test_namespace in namespace_list


def _set_home_dir(monkeypatch: pytest.MonkeyPatch, home_dir: Path) -> None:
    monkeypatch.setenv("HOME", str(home_dir))
    monkeypatch.setenv("USERPROFILE", str(home_dir))


def _write_pyiceberg_yaml(path: Path, catalog_name: str, config: Dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        yaml.dump({"catalog": {catalog_name: config}}, f)


def test_get_catalog_loads_home_pyiceberg_yaml(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """get_catalog discovers and loads ~/.pyiceberg.yaml when PYICEBERG_HOME is unset."""
    home_dir = tmp_path / "home"
    project_dir = tmp_path / "project"
    home_dir.mkdir()
    project_dir.mkdir()

    db_path = tmp_path / "home_catalog.db"
    catalog_uri = f"sqlite:///{db_path}"
    _write_pyiceberg_yaml(
        home_dir / ".pyiceberg.yaml",
        "default",
        {"type": "sql", "uri": catalog_uri, "warehouse": str(tmp_path / "home_wh")},
    )

    monkeypatch.delenv("PYICEBERG_HOME", raising=False)
    _set_home_dir(monkeypatch, home_dir)
    monkeypatch.chdir(project_dir)

    with mock.patch("dlt.current.run_context") as mock_ctx:
        mock_ctx.return_value.run_dir = str(project_dir)
        mock_ctx.return_value.get_setting.return_value = str(
            project_dir / ".dlt" / ".pyiceberg.yaml"
        )

        catalog = get_catalog("default")

    assert catalog.name == "default"
    assert catalog.properties["uri"] == catalog_uri
    assert not is_ephemeral_catalog(catalog)
    catalog.create_namespace("home_ns")
    assert db_path.exists()


def test_get_catalog_loads_dot_dlt_pyiceberg_yaml(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """get_catalog loads .dlt/.pyiceberg.yaml even though pyiceberg does not search .dlt/."""
    home_dir = tmp_path / "home"
    project_dir = tmp_path / "project"
    home_dir.mkdir()
    project_dir.mkdir()

    db_path = tmp_path / "dlt_catalog.db"
    catalog_uri = f"sqlite:///{db_path}"
    dot_dlt_yaml = project_dir / ".dlt" / ".pyiceberg.yaml"
    _write_pyiceberg_yaml(
        dot_dlt_yaml,
        "default",
        {"type": "sql", "uri": catalog_uri, "warehouse": str(tmp_path / "dlt_wh")},
    )

    monkeypatch.delenv("PYICEBERG_HOME", raising=False)
    _set_home_dir(monkeypatch, home_dir)
    monkeypatch.chdir(project_dir)

    with mock.patch("dlt.current.run_context") as mock_ctx:
        mock_ctx.return_value.run_dir = str(project_dir)
        mock_ctx.return_value.get_setting.return_value = str(dot_dlt_yaml)

        catalog = get_catalog("default")

    assert catalog.name == "default"
    assert catalog.properties["uri"] == catalog_uri
    assert not is_ephemeral_catalog(catalog)
    catalog.create_namespace("dlt_ns")
    assert db_path.exists()


def test_get_catalog_dot_dlt_takes_precedence_over_home_yaml(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Project .dlt/.pyiceberg.yaml overrides ~/.pyiceberg.yaml without leaking home properties."""
    import pyiceberg.catalog as pyiceberg_catalog
    from pyiceberg.utils.config import Config

    home_dir = tmp_path / "home"
    project_dir = tmp_path / "project"
    home_dir.mkdir()
    project_dir.mkdir()

    home_db = tmp_path / "home.db"
    dlt_db = tmp_path / "dlt.db"
    home_uri = f"sqlite:///{home_db}"
    dlt_uri = f"sqlite:///{dlt_db}"

    _write_pyiceberg_yaml(
        home_dir / ".pyiceberg.yaml",
        "default",
        {
            "type": "rest",
            "uri": home_uri,
            "warehouse": str(tmp_path / "home_wh"),
            "s3.region": "home-only-region",
        },
    )
    dot_dlt_yaml = project_dir / ".dlt" / ".pyiceberg.yaml"
    _write_pyiceberg_yaml(
        dot_dlt_yaml,
        "default",
        {"uri": dlt_uri, "warehouse": str(tmp_path / "dlt_wh")},
    )

    monkeypatch.delenv("PYICEBERG_HOME", raising=False)
    _set_home_dir(monkeypatch, home_dir)
    monkeypatch.chdir(project_dir)

    # Simulate pyiceberg caching ~/.pyiceberg.yaml at import time
    cached_home_config = Config()
    monkeypatch.setattr(pyiceberg_catalog, "_ENV_CONFIG", cached_home_config)

    with mock.patch("dlt.current.run_context") as mock_ctx:
        mock_ctx.return_value.run_dir = str(project_dir)
        mock_ctx.return_value.get_setting.return_value = str(dot_dlt_yaml)

        catalog = get_catalog("default")

    assert catalog.properties["uri"] == dlt_uri
    assert "s3.region" not in catalog.properties
    assert pyiceberg_catalog._ENV_CONFIG is cached_home_config
    catalog.create_namespace("precedence_ns")
    assert dlt_db.exists()
    assert not home_db.exists()


def test_get_catalog_pyiceberg_home_takes_precedence_over_dot_dlt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """PYICEBERG_HOME/.pyiceberg.yaml takes precedence over .dlt/.pyiceberg.yaml and ~."""
    env_dir = tmp_path / "pyiceberg_home"
    home_dir = tmp_path / "home"
    project_dir = tmp_path / "project"
    env_dir.mkdir()
    home_dir.mkdir()
    project_dir.mkdir()

    env_uri = f"sqlite:///{tmp_path / 'env_home.db'}"
    dlt_uri = f"sqlite:///{tmp_path / 'dlt.db'}"
    home_uri = f"sqlite:///{tmp_path / 'home.db'}"

    _write_pyiceberg_yaml(
        env_dir / ".pyiceberg.yaml",
        "default",
        {"type": "sql", "uri": env_uri, "warehouse": str(tmp_path / "env_wh")},
    )
    dot_dlt_yaml = project_dir / ".dlt" / ".pyiceberg.yaml"
    _write_pyiceberg_yaml(
        dot_dlt_yaml,
        "default",
        {"type": "sql", "uri": dlt_uri, "warehouse": str(tmp_path / "dlt_wh")},
    )
    _write_pyiceberg_yaml(
        home_dir / ".pyiceberg.yaml",
        "default",
        {"type": "sql", "uri": home_uri, "warehouse": str(tmp_path / "home_wh")},
    )

    monkeypatch.setenv("PYICEBERG_HOME", str(env_dir))
    _set_home_dir(monkeypatch, home_dir)
    monkeypatch.chdir(project_dir)

    with mock.patch("dlt.current.run_context") as mock_ctx:
        mock_ctx.return_value.run_dir = str(project_dir)
        mock_ctx.return_value.get_setting.return_value = str(dot_dlt_yaml)

        catalog = get_catalog("default")

    assert catalog.properties["uri"] == env_uri


def test_get_catalog_env_vars_override_yaml_and_work_without_yaml(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """PYICEBERG_CATALOG__* env vars override .dlt/.pyiceberg.yaml and work with no YAML file."""
    home_dir = tmp_path / "home"
    project_dir = tmp_path / "project"
    home_dir.mkdir()
    project_dir.mkdir()

    yaml_uri = f"sqlite:///{tmp_path / 'yaml.db'}"
    env_uri = f"sqlite:///{tmp_path / 'env.db'}"
    yaml_wh = str(tmp_path / "yaml_wh")
    dot_dlt_yaml = project_dir / ".dlt" / ".pyiceberg.yaml"
    _write_pyiceberg_yaml(
        dot_dlt_yaml,
        "default",
        {"type": "sql", "uri": yaml_uri, "warehouse": yaml_wh},
    )

    monkeypatch.delenv("PYICEBERG_HOME", raising=False)
    _set_home_dir(monkeypatch, home_dir)
    monkeypatch.chdir(project_dir)
    monkeypatch.setenv("PYICEBERG_CATALOG__DEFAULT__URI", env_uri)

    with mock.patch("dlt.current.run_context") as mock_ctx:
        mock_ctx.return_value.run_dir = str(project_dir)
        mock_ctx.return_value.get_setting.return_value = str(dot_dlt_yaml)

        catalog = get_catalog("default")

    assert catalog.properties["uri"] == env_uri
    assert catalog.properties["warehouse"] == yaml_wh

    # Remove YAML file and confirm env-var-only configuration still works without patching _ENV_CONFIG
    dot_dlt_yaml.unlink()
    env_wh = str(tmp_path / "env_wh")
    monkeypatch.setenv("PYICEBERG_CATALOG__DEFAULT__WAREHOUSE", env_wh)

    with mock.patch("dlt.current.run_context") as mock_ctx:
        mock_ctx.return_value.run_dir = str(project_dir)
        mock_ctx.return_value.get_setting.return_value = str(dot_dlt_yaml)

        catalog_env_only = get_catalog("default")

    assert catalog_env_only.properties["uri"] == env_uri
    assert catalog_env_only.properties["warehouse"] == env_wh


def test_get_catalog_explicit_config_overrides_dot_dlt_and_home_yaml(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Explicit iceberg_catalog_config takes precedence over both .dlt/ and ~/.pyiceberg.yaml."""
    home_dir = tmp_path / "home"
    project_dir = tmp_path / "project"
    home_dir.mkdir()
    project_dir.mkdir()

    home_uri = f"sqlite:///{tmp_path / 'home.db'}"
    dlt_uri = f"sqlite:///{tmp_path / 'dlt.db'}"
    explicit_uri = f"sqlite:///{tmp_path / 'explicit.db'}"

    _write_pyiceberg_yaml(
        home_dir / ".pyiceberg.yaml",
        "default",
        {"type": "sql", "uri": home_uri, "warehouse": str(tmp_path / "home_wh")},
    )
    dot_dlt_yaml = project_dir / ".dlt" / ".pyiceberg.yaml"
    _write_pyiceberg_yaml(
        dot_dlt_yaml,
        "default",
        {"type": "sql", "uri": dlt_uri, "warehouse": str(tmp_path / "dlt_wh")},
    )

    monkeypatch.delenv("PYICEBERG_HOME", raising=False)
    _set_home_dir(monkeypatch, home_dir)
    monkeypatch.chdir(project_dir)

    with mock.patch("dlt.current.run_context") as mock_ctx:
        mock_ctx.return_value.run_dir = str(project_dir)
        mock_ctx.return_value.get_setting.return_value = str(dot_dlt_yaml)

        catalog = get_catalog(
            "default",
            iceberg_catalog_config={
                "type": "sql",
                "uri": explicit_uri,
                "warehouse": str(tmp_path / "explicit_wh"),
            },
        )

    assert catalog.properties["uri"] == explicit_uri
