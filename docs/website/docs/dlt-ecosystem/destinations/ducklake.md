---
title: DuckLake
description: DuckLake destination (DuckDB + ducklake extension)
keywords: [ducklake, duckdb, destination, data lake, lakehouse]
---
# DuckLake

[DuckLake](https://ducklake.select/) is a lakehouse-style destination that builds on the DuckDB engine with the [ducklake extension](https://ducklake.select/docs/stable/duckdb/introduction). It stores your `dlt` tables as files on a filesystem or object store while keeping table metadata in a separate SQL catalog.

In order to use ducklake you must provide the following infrastructure:

- **catalog**: a SQL database that stores table/partition metadata (sqlite, duckdb, postgres, mysql are supported)
- **storage**: a filesystem or object store holding table files (local files, s3, gcs, abfss, etc.)

If you are looking for a managed ducklake infra, check the [Motherduck Ducklake support](motherduck.md#ducklake-setup). `dlt` is also able to set-up a local ducklake with `sqlite` as catalog fully automatically.

<!--@@@DLT_DESTINATION_CAPABILITIES ducklake-->

## Quick start

- Install dlt with DuckDB dependencies:

```cli
pip install "dlt[ducklake]"
```

- Initialize new test pipeline

```cli
dlt init foo ducklake
```

`dlt init` will create a sample `secrets.toml` for **postgres** catalog and **s3** bucket storage. For local automatic setup comment out catalog and storage entries:

```toml
[destination.ducklake.credentials]
ducklake_name="ducklake"  # we recommend explicit ducklake name
```

- Run a test pipeline that writes to a local DuckLake:

```py
import dlt

pipeline = dlt.pipeline(
    pipeline_name="foo",
    destination="ducklake",
    dataset_name="lake_schema",
    dev_mode=True,
)

info = pipeline.run(
    [{"foo": 1}, {"foo": 2}],
    table_name="table_foo",
)
print(info)
print(pipeline.dataset().table_foo["foo"].df())
```

The console output will point you to where `sqlite` catalog database and data store were created:

- `lake_catalog.sqlite` catalog in current working directory
- `lake_catalog.files` folder with `lake_schema` subfolder for the dataset.

## Configure Ducklake

Pick your `ducklake_name` as described above. This name is the used:

- as attach name for the ducklake - each ducklake connection starts with **:memory:** connection to which we `ATTACH` the ducklake
- to set default folder name of the local filesystem storage and database file name for `sqlite` and `duckdb` (if no explicit configuration is provided)
- as **postgres** schema name where catalog tables will be created (if postgres configured)

### Configure catalog

You have the following options when configuring the catalog

- **sqlite**: very fast local catalog. You can set it up as follows:

```toml
[destination.ducklake.credentials]
catalog="sqlite:///catalog_x.db"
```

Snippet above stores catalog in `catalog_x.db` in cwd. Refer to [sqlite](sqlalchemy.md) configuration in `sqlalchemy` destination which reused the same configuration structure.
Note that we are not able to setup **sqlite** to write in parallel, even with `WAL` journaling.
Parallel writes produce conflicts on practically every catalog transactions so we had to put loader in **sequential mode**.

- **duckdb**: pretty fast and working **only in sequential mode** like **sqlite**. Parallel loads generate page faults and corrupt the catalog database.

```toml
[destination.ducklake.credentials]
catalog="duckdb:///catalog_y.duckdb"
```

Refer to [duckdb](duckdb.md) configuration for more options.

- **postgres**: currently the only catalog that can be considered production-grade with full parallelism support.

```toml
[destination.ducklake.credentials]
catalog="postgres://loader:pass@localhost:5432/dlt_data"
```

`ducklake` will use postgres schema with the name of `ducklake_name` config option and create required tables automatically.

- 🧪 **mysql**: uses the same code path as for **postgres** but we never tested it

- 🧪 **Motherduck** is also available as a catalog database, starting with ducklake extension version 1.4 (experimental — expect rough edges).

```toml
[destination.ducklake.credentials]
catalog="md:<your_motherduck_database>"
```

Double check that your Motherduck token is in your environment!

### Configure storage

**storage** config reuses configuration of [filesystem](filesystem.md) destination. You can pick the following options:

- Local files: file:///path or a plain relative path
- S3: s3://bucket/prefix
- GCS: gs://bucket/prefix or gcs://bucket/prefix (**uses fsspec fallback** with duckdb < 1.4.0)
- Azure ADLS Gen2: abfss://container@account.dfs.core.windows.net/prefix (**uses fsspec fallback**)

Example s3 configuration:

```toml
[destination.ducklake.credentials]
ducklake_name="lakehouse"
catalog="postgres://loader:pass@localhost:5432/dlt_data"

[destination.ducklake.credentials.storage]
bucket_url="s3://dlt-ci-bucket"

[destination.ducklake.credentials.storage.credentials]
aws_access_key_id = "<configure me>" # fill this in!
aws_secret_access_key = "<configure me>" # fill this in!
```

### Configure additional connection options, pragmas and extensions

You can set additional connection options, pragmas, extensions and the session timezone - `ducklake` config reuses [duckdb config](duckdb.md#additional-config)

```toml
[destination.ducklake.credentials.global_config]
ducklake_max_retry_count=100
```

### Metadata schema

For SQL-based DuckLake catalogs, you can set `metadata_schema` to control the `METADATA_SCHEMA`
option in the DuckLake `ATTACH` statement independently from `ducklake_name`. If omitted,
`ducklake_name` is used. This is useful when connecting to an existing PostgreSQL-backed
DuckLake catalog that stores metadata in the `public` schema.

```toml
[destination.ducklake.credentials]
metadata_schema="public"
```

Or via environment variable
`DESTINATION__DUCKLAKE__CREDENTIALS__METADATA_SCHEMA=public`, or in code:

```py
import dlt
from dlt.destinations.impl.ducklake.configuration import DuckLakeCredentials

destination = dlt.destinations.ducklake(
    credentials=DuckLakeCredentials(
        catalog="postgresql://loader:loader@localhost:5432/dlt_data",
        storage="s3://bucket/data",
        metadata_schema="public",
    ),
)
```

### Override data path

DuckLake stores file paths in the catalog relative to a base `DATA_PATH` that is set at creation time. When `override_data_path` is set to `True`, the `DATA_PATH` provided in the current connection replaces the stored one for both reads and writes. The stored value in the catalog is not modified.

Typical use cases:

- Populating a ducklake locally and then uploading the catalog and data files to remote storage together
- Accessing the same catalog from different environments where the storage is at a different path (e.g., data replicated to another bucket)

```toml
[destination.ducklake]
override_data_path=true
```

Or via environment variable `DESTINATION__DUCKLAKE__OVERRIDE_DATA_PATH=true`, or in code:

```py
import dlt
from dlt.destinations.impl.ducklake.configuration import DuckLakeCredentials

destination = dlt.destinations.ducklake(
    credentials=DuckLakeCredentials(
        catalog="sqlite:///catalog.sqlite",
        storage="s3://new-bucket/data",
    ),
    override_data_path=True,
)
```

See the [DuckLake docs on connecting](https://ducklake.select/docs/stable/duckdb/usage/connecting) for more details on `OVERRIDE_DATA_PATH`.

### Automatic migration

When you attach a catalog that was created by an older `ducklake` extension version, DuckDB raises a catalog version mismatch error. Set `automatic_migration` to `True` to attach with `AUTOMATIC_MIGRATION true`, which makes DuckDB migrate the catalog schema to the installed extension's version on attach. The default is `False`, matching DuckDB's own default.

```toml
[destination.ducklake]
automatic_migration=true
```

Or via environment variable `DESTINATION__DUCKLAKE__AUTOMATIC_MIGRATION=true`, or in code:

```py
import dlt

destination = dlt.destinations.ducklake(automatic_migration=True)
```

:::caution
Migration mutates the catalog schema irreversibly. This does not help with read-only / pre-release (v0.x) catalogs, which DuckDB cannot migrate in place — migrate those through a writable intermediate catalog instead.
:::

### Configure in code

You can create ducklake destination instance and configure it in code. In most cases you will just set additional options while still using the configuration:

```py
import dlt

# force parallel loads on sqlite
ducklake = dlt.destinations.ducklake(loader_parallelism_strategy="parallel")
pipeline = dlt.pipeline("test_factory", destination=ducklake, dataset_name="foo")
```

Above we force parallel loading on (default) sqlite catalog.

`DuckLakeCredentials` have friendly constructor where you can pass [catalog and storage credentials](../../general-usage/credentials/complex_types.md)
as shorthand strings and objects:

```py
import dlt
from dlt.destinations.impl.ducklake.configuration import DuckLakeCredentials

# set ducklake credentials using shorthands, s3 bucket requires secrets in config
credentials = DuckLakeCredentials(
    "lake_catalog",
    catalog="postgresql://loader:pass@localhost:5432/dlt_data",
    storage="s3://dlt-ci-test-bucket/lake",
)
destination = dlt.destinations.ducklake(credentials=credentials)
```

```py notype
import dlt
from dlt.sources.credentials import ConnectionStringCredentials

# set catalog name using connection string credentials
catalog_credentials = ConnectionStringCredentials()
# use duckdb with the default name
catalog_credentials.drivername = "duckdb"
credentials = DuckLakeCredentials(
    "lake_catalog",
    catalog=catalog_credentials,
)
```

As mentioned above, `filesystem` and `ducklake` share the same configuration object. Configuration for the `filesystem` can be reused:

```py notype

# `filesystem` below is a pipeline with configured filesystem destination

destination = dlt.destinations.ducklake(
    credentials=DuckLakeCredentials(
        "lake_catalog",
        storage=filesystem.destination_client().config
    )
)
```

## Maintain ducklake

### Data access

You have read and write access to the data in ducklake. You can take native duckdb connection with attached catalog and authenticated
storage using `sql_client`. This is demonstrated in examples below.

[`pipeline.dataset()`](../../general-usage/dataset-access/dataset) and **ibis** handover are fully supported, giving you Python-native access to loaded data as Pandas DataFrames, PyArrow tables, or Python tuples. You can [join](../../general-usage/dataset-access/dataset.md#join-related-tables) relations, also with [datasets on other destinations](../../general-usage/dataset-access/dataset.md#cross-destination-joins-with-duckdb).

`dlt` authenticates the storage of the lake with a DuckDB secret. Read how `dlt` [refreshes a secret with an expiring token](duckdb.md#cloud-storage-secrets), for example on `gs` buckets.

### Set catalog options

Certain **ducklake** options are persisted in the catalog and are set differently than [connection options](#configure-additional-connection-options-pragmas-and-extensions). You can do that from code:

```py notype
import dlt
import duckdb

pipeline = dlt.pipeline(pipeline_name="foo", destination="ducklake", dataset_name="lake_schema")

# set per thread output option before pipeline runs so options are applied
with pipeline.sql_client() as client:
    con: duckdb.DuckDBPyConnection = client.native_connection
    # set option on `lake_catalog` we configured above
    con.sql("CALL lake_catalog.set_option('per_thread_output', true)")
```

Above we set `per_thread_output` (1.4.x only) before pipeline runs.

### Table maintenance

`dlt` has a standard interface to access open tables and catalogs but this is not implemented for ducklake (yet). However in case of
`ducklake` you just need configured and authorized connection which you can get after pipeline runs to do the maintenance.

```py

# pipeline.run(...)

with pipeline.sql_client() as client:  # ty: ignore
    print(client.execute_sql("CALL bucket_cat.merge_adjacent_files()"))
```

## Write disposition

All write dispositions are supported. `upsert` and `insert-only` are supported on **duckdb 1.4.x** (without hard deletes for now)

## Data loading

By default, Parquet files and the `COPY` command are used to move local files to the remote storage,

The **INSERT** format is also supported and will execute large INSERT queries directly into the remote database. This method is significantly slower and may exceed the maximum query size, so it is not advised.

**partition** hint on a column is supported and works on **duckdb 1.4.x**. Simple identity partitions are created. Partition evolution is not supported.

**parallel** loading is supported via thread pool for postgres catalog (and probably mysql). We could not use [recommended method](https://duckdb.org/docs/stable/guides/python/multiple_threads.html) because the threads were (dead)locking. We open separate in-memory database for each thread to which we attach the catalog.

## dbt support

This destination [integrates with dbt](../transformations/dbt/dbt.md) via [dbt-duckdb](https://github.com/duckdb/dbt-duckdb) 1.11 or later. The dbt runner attaches the ducklake to the dbt connection with the same catalog, storage and storage credentials that `dlt` uses, and dbt creates the models in the ducklake. If you create the runner with `create_runner` instead of `dlt.dbt.package`, pass the job client of the destination as `destination_client`.

`dlt` does not propagate `extensions`, `pragmas`, `global_config`, `local_config`, `statements` and `session_timezone` to the dbt connection. You can set them in your own dbt profile, which attaches the lake with the plugin of `dlt`:

```yaml
analytics:
  target: dev
  outputs:
    dev:
      type: duckdb
      path: ":memory:"
      database: my_lake
      plugins:
        - module: dlt.helpers.dbt.ducklake_plugin
      attach:
        - path: "ducklake:my_lake"
          alias: my_lake
          is_ducklake: true
      extensions:
        - spatial
      settings:
        memory_limit: 4GB
```

Here `my_lake` is the ducklake name of the destination, and `extensions` and `settings` are your own. The runner gives the plugin the attach statements of the destination, also when dbt runs with your profile. dbt reaches Azure storage with duckdb 1.5.2 or later and GCS storage with duckdb 1.4.0 or later, because the fsspec fallbacks described above are not available in dbt.

## Syncing of `dlt` state

This destination fully supports [dlt state sync](../../general-usage/state#syncing-state-with-destination).

## ToDo

* open table interface for table maintenance like we have for iceberg and delta.
* better partitioning support.
* Motherduck as catalog if possible.
* implement callbacks that will be called on creation of :memory: database and `ATTACH` command so those can be fully customized.
