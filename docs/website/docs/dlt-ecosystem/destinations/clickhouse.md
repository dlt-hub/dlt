---
title: ClickHouse
description: ClickHouse `dlt` destination
keywords: [ clickhouse, destination, data warehouse ]
---
# ClickHouse

## Install dlt with ClickHouse

To install the dlt library with ClickHouse dependencies:

```cli
pip install "dlt[clickhouse]"
```

<!--@@@DLT_DESTINATION_CAPABILITIES clickhouse-->

## Setup guide

### 1. Initialize the dlt project

Let's start by initializing a new `dlt` project as follows:

```cli
dlt init chess clickhouse
```

`dlt init` command will initialize your pipeline with chess as the source and ClickHouse as the destination.

The above command generates several files and directories, including `.dlt/secrets.toml` and a requirements file for ClickHouse. You can install the necessary dependencies specified in the requirements file by executing it as follows:

```cli
pip install -r requirements.txt
```

or with `pip install "dlt[clickhouse]"`, which installs the `dlt` library and the necessary dependencies for working with ClickHouse as a destination.

### 2. Setup ClickHouse database

To load data into ClickHouse, you need to create a ClickHouse database. While we recommend asking our GPT-4 assistant for details, we've provided a general outline of the process below:

1. You can use an existing ClickHouse database or create a new one.

2. To create a new database, connect to your ClickHouse server using the `clickhouse-client` command line tool or a SQL client of your choice.

3. Run the following SQL commands to create a new database, user, and grant the necessary permissions:

   ```sql
   CREATE DATABASE IF NOT EXISTS dlt;
   CREATE USER dlt IDENTIFIED WITH sha256_password BY 'Dlt*12345789234567';
   GRANT CREATE, ALTER, SELECT, DELETE, DROP, TRUNCATE, OPTIMIZE, SHOW, INSERT, dictGet ON dlt.* TO dlt;
   GRANT SELECT ON INFORMATION_SCHEMA.COLUMNS TO dlt;
   GRANT CREATE TEMPORARY TABLE, S3 ON *.* TO dlt;
   ```

   If `dlt` stores each dataset as a database (see [Datasets](#datasets)), also grant `CREATE DATABASE` and `DROP DATABASE`, and grant the privileges above on the databases of your datasets instead of `dlt.*`.

### 3. Add credentials

1. Next, set up the ClickHouse credentials in the `.dlt/secrets.toml` file as shown below:

   ```toml
   [destination.clickhouse.credentials]
   database = "dlt"                         # The database name you created.
   username = "dlt"                         # ClickHouse username, default is usually "default".
   password = "Dlt*12345789234567"          # ClickHouse password, if any.
   host = "localhost"                       # ClickHouse server host.
   port = 9000                              # ClickHouse native TCP protocol port, default is 9000.
   http_port = 8443                         # ClickHouse HTTP port, default is 9000.
   secure = 1                               # Set to 1 if using HTTPS, else 0.
   ```

   :::info Network Ports
    The `http_port` parameter specifies the port number to use when connecting to the ClickHouse server's HTTP interface.
    The default non-secure HTTP port for ClickHouse is `8123`.
    This is different from the default port `9000`, which is used for the native TCP protocol.

    You must additionally set `http_port` if you are not using external staging (i.e., you don't set the `staging` destination parameter in your pipeline). This is because dlt's built-in ClickHouse local storage staging uses the [clickhouse-connect](https://github.com/ClickHouse/clickhouse-connect) library, which communicates with ClickHouse over HTTP.

    Make sure your ClickHouse server is configured to accept HTTP connections on the port specified by `http_port`. For example:

  - If you set `http_port = 8123` (default non-secure HTTP port), then ClickHouse should be listening for HTTP requests on port 8123.
  - If you set `http_port = 8443`, then ClickHouse should be listening for secure HTTPS requests on port 8443.

   If you're using external staging, you can omit the `http_port` parameter, since clickhouse-connect will not be used in this case.

   For local development and testing with ClickHouse running locally, it is recommended to use the default non-secure HTTP port `8123` by setting `http_port=8123` or omitting the parameter.

   Please see the [ClickHouse network port documentation](https://clickhouse.com/docs/en/guides/sre/network-ports) for further reference.
   :::

2. You can pass a database connection string similar to the one used by the `clickhouse-driver` library. The credentials above will look like this:

   ```toml
   # Keep it at the top of your TOML file, before any section starts
   destination.clickhouse.credentials="clickhouse://dlt:Dlt*12345789234567@localhost:9000/dlt?secure=1"
   ```

### 3. Add configuration options

You can set the following configuration options in the `.dlt/secrets.toml` file:

```toml
[destination.clickhouse]
dataset_mode = "prefix"                                 # How a dataset is stored: "prefix" (default) or "database", see Datasets.
database_engine = "Shared"                              # The engine of the databases that dlt creates in "database" mode (defaults to the server's).
dataset_table_separator = "___"                         # The default separator for dataset table names from the dataset.
table_engine_type = "merge_tree"                        # The default table engine to use.
dataset_sentinel_table_name = "dlt_sentinel_table"      # The default name for sentinel tables.
staging_use_https = true                                # Whether to connect to the staging bucket via https (defaults to True)
select_sequential_consistency = 1                       # Ensures read-after-write consistency on ClickHouse Cloud (defaults to 1)
```

### Session timezone

ClickHouse uses the server timezone unless you set one. `session_timezone` sets it per connection. It
does not change the column types that `CREATE TABLE` produces: `dlt` writes the zone into the type
itself, as `DateTime64(6, 'UTC')`.

```toml
[destination.clickhouse.credentials]
session_timezone = "Europe/Berlin"
```

### Query settings

Use `query_settings` to send [ClickHouse settings](https://clickhouse.com/docs/operations/settings/settings)
with every query:

```toml
[destination.clickhouse.query_settings]
max_execution_time = 3600
```

Load jobs also send settings for each kind of statement, in three groups. `dlt` sets defaults for
each group, and your values override them:

- `insert_settings`: inserts of files, model jobs and of the `merge` and `replace` jobs
- `mutation_settings`: mutations (deletes and updates) of `merge` jobs
- `ddl_settings`: `CREATE`, `EXCHANGE`, `ATTACH PARTITION` and `TRUNCATE` of the load jobs

If you disable `exact_retries`, inserts are faster, but a retry can duplicate records.
[Deduplication settings](#deduplication-settings) gives the defaults and how to change them.

The server ignores settings that it does not know, so the same settings work with older ClickHouse
versions. A statement fails if it sends a setting that your ClickHouse user cannot change. If this
occurs, put the value of your user into the group of the statement. Some statements of
`dlt` also set `max_threads`, `insert_deduplicate`, `insert_deduplication_token`,
`select_sequential_consistency` or `alter_sync` in their own `SETTINGS` clause. Your ClickHouse user
must be able to change these settings.

## Write disposition

All [write dispositions](../../general-usage/incremental-loading#choosing-a-write-disposition) are supported.

If you set the [`replace` strategy](../../general-usage/full-loading.md) to `staging-optimized`, `dlt` atomically replaces each destination table with a copy of its staging table via [`CLONE AS`](https://clickhouse.com/docs/sql-reference/statements/create/table) (on `Replicated` databases via `ATTACH PARTITION ALL` and [`EXCHANGE TABLES`](https://clickhouse.com/docs/en/sql-reference/statements/exchange)). This requires the `Atomic`, `Replicated` or `Shared` database engine. When each dataset is a database, both the database of the dataset and its staging database need such an engine, and `dlt` always copies the staging table via `ATTACH PARTITION ALL` and `EXCHANGE TABLES`. A separate job replaces each table. `dlt` does not replace a root table and its nested tables together. If a job fails, its retry replaces only the table of this job.

ClickHouse versions before 24.10 do not support `CLONE AS`. On these versions, `dlt` swaps the staging and destination tables with `EXCHANGE TABLES`, and a retried job can swap the previous data back into the destination table.

## Data loading

:::note
The ClickHouse destination puts data consistency first. On self-hosted servers, `Replicated`
databases and ClickHouse Cloud, a retried load job does not lose or duplicate records. The cost is
slower inserts: parquet files load in row order, and model jobs and `merge` without keys insert
sorted on one thread. Jobs also wait until their mutations complete.
[Retries and deduplication](#retries-and-deduplication) explains how this works and how to make
inserts faster.
:::

Data is loaded into ClickHouse using the most efficient method depending on the data source:

- For local files, the `clickhouse-connect` library is used to directly load files into ClickHouse tables using the `INSERT` command.
- For files in remote storage like S3, Google Cloud Storage, or Azure Blob Storage, ClickHouse table functions like `s3`, `gcs`, and `azureBlobStorage` are used to read the files and insert the data into tables.

### Read-after-write consistency

By default, dlt sets `select_sequential_consistency=1` on all ClickHouse connections. This ensures
that `SELECT` queries always see the results of preceding writes, even on ClickHouse Cloud
(SharedMergeTree) or self-hosted clusters where queries may be routed to different nodes. If you are
running read-only workloads and want to avoid the small metadata check overhead, set it to `0` in
your configuration:

```toml
[destination.clickhouse]
select_sequential_consistency = 0
```

On ClickHouse Cloud, another replica can run the mutations of `merge`. Their subqueries always set
`select_sequential_consistency = 1`, so they see all records of the staging tables.

### Merge on replicated clusters

When merging tables that have nested children, `dlt` creates short-lived temp tables to stage delete
keys and insert keys. The temp tables follow the configured `table_engine_type` so the staged rows replicate the same way the destination tables do. Single-table merges use lightweight `DELETE` directly
and don't need temp tables.

`dlt` does not `merge` into `ReplicatedMergeTree` tables that have more than one replica and fails
the load before it starts. Each replica selects the records to delete or update from its own copy of
the staging tables. This copy can be incomplete, so the replicas can contain different records. For
such tables, use the `append` or `replace` write disposition. This limit does not apply to
ClickHouse Cloud (`SharedMergeTree`).

### Retries and deduplication

A retried load job does not duplicate or lose records:

- Jobs that load files send an [`insert_deduplication_token`](https://clickhouse.com/docs/guides/developer/deduplicating-inserts-on-retries)
  of the job. ClickHouse then skips the records that the failed attempt inserted.
- `delete-insert` deletes and `replace` truncates the records that they replace before they insert.
  `scd2` inserts only the records that are not active in the destination. A retry of these jobs
  gives the same result.
- Model jobs and `merge` jobs without keys run `INSERT ... SELECT` with a token of the job. They
  sort the records by the primary key, the unique columns or `_dlt_id`, or else by all columns. They
  run on a single thread, so a retry splits the records into the same blocks. Model jobs of
  `delete-insert` with a primary key run on all threads without a token, because the merge
  deduplicates the staged records by primary key. If you set `deduplicated` to `True`, they run with
  a token.

#### Deduplication settings

ClickHouse writes a large insert in several blocks, so a failed insert can leave some of its records
in the table. A retry skips the blocks that the failed insert wrote. This works only if the retry
splits the records into the same blocks. Each insert of `dlt` tells ClickHouse whether to
deduplicate it. Inserts of files, model jobs and `merge` without keys send a token of the job. The
inserts of `merge` with keys, `replace` and `scd2` send `insert_deduplicate = 0`.

The three groups from [Query settings](#query-settings) have these defaults:

| Group               | Defaults                                                                                                                                                                                                           |
| ------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `insert_settings`   | `deduplicate_insert = 'backward_compatible_choice'`, `async_insert_deduplicate = 1`, `deduplicate_insert_select = 'enable_even_for_bad_queries'`, `input_format_parquet_preserve_order = 1` (with `exact_retries`) |
| `mutation_settings` | `allow_nondeterministic_mutations = 1`, `mutations_sync = 2`, `lightweight_deletes_sync = 2`                                                                                                                       |
| `ddl_settings`      | `alter_sync = 2`                                                                                                                                                                                                   |

Without `input_format_parquet_preserve_order`, ClickHouse reads the row groups of a parquet file in
parallel. Then each attempt can split the records differently. Jobs wait until their mutations
complete, because the mutations read the staging tables. On ClickHouse Cloud, the `*_sync` settings
are `3`, so jobs wait only for active replicas.

Add your own settings to a group or override its defaults:

```toml
[destination.clickhouse.mutation_settings]
max_execution_time = 7200
```

:::tip Maximum performance when duplicates on retry are acceptable
If duplicates after a retry are acceptable, disable `exact_retries`. Then `dlt` runs the inserts of
files, model jobs and `merge` without keys on all threads, without deduplication. ClickHouse also
reads the row groups of parquet files in parallel. A retried job can then duplicate records, but
does not lose them:

```toml
[destination.clickhouse]
exact_retries = false
```

:::

ClickHouse remembers tokens only within its deduplication window (one hour on recent self-hosted
`ReplicatedMergeTree`). `dlt` creates `MergeTree` and `ReplacingMergeTree` tables with
`non_replicated_deduplication_window = 1000`. Change the windows with the
[`clickhouse_adapter`](#mergetree-table-settings) `settings`. If an older `dlt` version created a
`MergeTree` or `ReplacingMergeTree` table, this table does not deduplicate retries. Set the window
on the table:

```sql
ALTER TABLE my_dataset___my_table MODIFY SETTING non_replicated_deduplication_window = 1000
```

## Datasets

ClickHouse has databases, but no schemas inside them. `dlt` stores a dataset in one of two ways, which you choose with `dataset_mode`:

- `database`, which we recommend: each dataset is a ClickHouse database named like the dataset, and its tables keep their names. `dlt` creates the database when it loads the dataset for the first time and drops it when you drop the dataset. The staging dataset is the database `<dataset_name>_staging`. dbt-clickhouse stores a dbt schema the same way, so [dbt](#dbt-support) needs this mode.
- `prefix`, the default: every dataset lives in the database of the credentials. The name of each table starts with the dataset name and `dataset_table_separator`, and a sentinel table without data marks that the dataset exists.

You can store each dataset as a database:

```toml
[destination.clickhouse]
dataset_mode = "database"
```

Here `dlt` loads a pipeline with `dataset_name="github_data"` into the database `github_data`, ie. into the table `github_data.issues`.

In `database` mode the user of the credentials creates and drops databases, see the grants in [Setup ClickHouse database](#2-setup-clickhouse-database). `dlt` creates a database with the default engine of the server, which is `Atomic` in open-source ClickHouse and `Shared` on ClickHouse Cloud, unless you set `database_engine`. If the user may not create databases, you can create the database of each dataset yourself, and also the database `<dataset_name>_staging` when you use staging: `dlt` loads into them, and only dropping the dataset fails. `database` mode does not support self-managed clusters: `dlt` creates and drops databases without `ON CLUSTER`.

`database` mode needs a dataset name. A dataset named like the database of the credentials is stored in that database without a prefix, and `dlt` never drops this database. Its staging dataset is the database `<database>_staging`.

One ClickHouse server reads all of its databases, so a query can join the tables of several datasets, see [cross-dataset joins](../../general-usage/dataset-access/dataset.md). The SQL client of a pipeline connects with the database of its dataset as the default database, so a query can name the tables of the dataset without the database, as on other destinations. A query on a dataset that does not exist yet fails.

`dlt` does not move a dataset between modes. If you switch a dataset that `dlt` loaded in `prefix` mode to `database` mode, the next load fails with an error, because the database would split the data of the dataset. Set `dataset_mode = "prefix"` again, or move or drop the dataset first. `dlt` does not detect a switch from `database` back to `prefix`.

:::tip
`dataset_name` is optional for ClickHouse in `prefix` mode. When it is skipped, `dlt` creates all tables without a prefix. The tables of the staging dataset are still prefixed with `_staging` (or another name that you configure).
:::

## Supported file formats

- [JSONL](../file-formats.md#jsonl) is the preferred format for both direct loading and staging.
- [Parquet](../file-formats.md#parquet) is supported for both direct loading and staging.

The `clickhouse` destination has a few specific deviations from the default SQL destinations:

1. ClickHouse has an experimental `object` datatype, but we've found it to be a bit unpredictable, so the dlt `clickhouse` destination will load the `json` datatype to a `text` column.
   If you need
   this feature, get in touch with our Slack community, and we will consider adding it.
2. ClickHouse does not support the `time` datatype. Time will be loaded to a `text` column.
3. ClickHouse does not support the `binary` datatype. Binary will be loaded to a `text` column. When loading from JSONL, this will be a base64 string; when loading from parquet, this will be
   the `binary` object converted to `text`.
4. ClickHouse accepts adding columns to a populated table that aren’t null.
5. ClickHouse can produce rounding errors under certain conditions when using the float/double datatype. Make sure to use decimal if you can’t afford to have rounding errors. Loading the value 12.7001 to a double column with the loader file format jsonl set will predictably produce a rounding error, for example.

## Supported column hints

ClickHouse supports the following [column hints](../../general-usage/schema#tables-and-columns):

- `primary_key` - marks the column as part of the primary key. Multiple columns can have this hint to create a composite primary key.

## Choosing a table engine

dlt defaults to the `MergeTree` table engine. You can specify an alternate table engine in two ways:

### Setting a default table engine in the configuration

You can set a default table engine for all resources and dlt tables by adding the `table_engine_type` parameter to your ClickHouse credentials in the `.dlt/secrets.toml` file:

```toml
[destination.clickhouse]
# ... (other configuration options)
table_engine_type = "merge_tree"                        # The default table engine to use.
```

### Setting the table engine for specific resources

You can also set the table engine for specific resources using the clickhouse_adapter, which will override the default engine set in `.dlt/secrets.toml` for that resource:

```py
from dlt.destinations.adapters import clickhouse_adapter

@dlt.resource()
def my_resource():
    ...

clickhouse_adapter(my_resource, table_engine_type="merge_tree")
```

Supported values for `table_engine_type` are:

- `merge_tree` (default) - creates tables using the `MergeTree` engine, suitable for most use cases. [Learn more about MergeTree](https://clickhouse.com/docs/en/engines/table-engines/mergetree-family/mergetree).
- `shared_merge_tree` - creates tables using the `SharedMergeTree` engine, optimized for cloud-native environments with shared storage. This table is **only** available on ClickHouse Cloud, and it is the default selection if `merge_tree` is selected. [Learn more about SharedMergeTree](https://clickhouse.com/docs/en/cloud/reference/shared-merge-tree).
- `replicated_merge_tree` - creates tables using the `ReplicatedMergeTree` engine, which supports data replication across multiple nodes for high availability. [Learn more about ReplicatedMergeTree](https://clickhouse.com/docs/en/engines/table-engines/mergetree-family/replication). This defaults to `shared_merge_tree` on ClickHouse Cloud.
- `replacing_merge_tree` - creates tables using the `ReplacingMergeTree` engine, which deduplicates rows with the same sorting key during background merges. See [native deduplication with ReplacingMergeTree](#native-deduplication-with-replacingmergetree) below. [Learn more about ReplacingMergeTree](https://clickhouse.com/docs/en/engines/table-engines/mergetree-family/replacingmergetree).
- Experimental support for the `Log` engine family with `stripe_log` and `tiny_log`.

For local development and testing with ClickHouse running locally, the `MergeTree` engine is recommended.

### Native deduplication with ReplacingMergeTree

When loading data with `append` write disposition, you can use ClickHouse's `ReplacingMergeTree` engine to handle deduplication and deletes at the storage engine level — without using dlt's `merge` write disposition. This is useful when you want ClickHouse to manage upserts natively, for example when appending CDC events or syncing data from an external source where rows may repeat.

To enable this, combine `replacing_merge_tree` with dlt column hints:

- **`primary_key`** — defines the dedup key. Rows with the same key are considered duplicates.
- **`dedup_sort`** (optional) — specifies the version column. ClickHouse keeps the row with the **highest** value in this column. Must be a non-nullable `UInt*`, `Date`, or `DateTime` type. If omitted, ClickHouse uses last-write-wins semantics (the most recently inserted row survives).
- **`hard_delete`** (optional) — specifies a `UInt8` deletion marker column. Rows where this column is `1` are filtered out when querying with `FINAL`. To physically remove deleted rows during background merges, set the `clean_deleted_rows` table setting (see example below). Requires `dedup_sort` to be set (ClickHouse constraint: `is_deleted` requires a version column).

dlt automatically wires these hints into the `ReplacingMergeTree` engine parameters.

:::note Dedup key and sorting key
In ClickHouse, `ReplacingMergeTree` deduplicates based on the `ORDER BY` columns, not `PRIMARY KEY`. When no explicit sorting key is set via `clickhouse_adapter(sort=...)`, ClickHouse defaults `ORDER BY` to `PRIMARY KEY`, so `primary_key` effectively controls deduplication. However, if you set a custom sorting key with `clickhouse_adapter(sort=...)`, that sorting key becomes the dedup key and may override your `primary_key` intent. Avoid combining `sort` with `replacing_merge_tree` unless you want the sorting key to define which rows are duplicates.
:::

```py
import dlt
from dlt.destinations.adapters import clickhouse_adapter

@dlt.resource(
    write_disposition="append",
    primary_key="id",
    columns={
        "version": {"dedup_sort": "desc", "nullable": False},
        "is_deleted": {"hard_delete": True, "nullable": False},
    },
)
def events(data):
    yield from data

clickhouse_adapter(
    events,
    table_engine_type="replacing_merge_tree",
    settings={"clean_deleted_rows": "Always"},
)

pipeline = dlt.pipeline("my_pipeline", destination="clickhouse")

# first load
pipeline.run(events([
    {"id": 1, "name": "Alice", "version": 1, "is_deleted": False},
    {"id": 2, "name": "Bob", "version": 1, "is_deleted": False},
]))

# second load: update Alice, delete Bob
pipeline.run(events([
    {"id": 1, "name": "Alice Updated", "version": 2, "is_deleted": False},
    {"id": 2, "name": "Bob", "version": 2, "is_deleted": True},
]))
```

This generates `ENGINE = ReplacingMergeTree(version, is_deleted)`, so ClickHouse keeps only the row with the highest `version` per `id`. The `clean_deleted_rows` setting tells ClickHouse to physically remove rows marked as deleted during background merges.

:::caution Data consistency
`ReplacingMergeTree` deduplicates during **background merges**, which happen asynchronously. Until a merge runs, duplicate rows may be visible in queries. To get consistent (deduplicated) results, use the `FINAL` modifier:

```sql
SELECT * FROM my_table FINAL
```

Without `clean_deleted_rows`, rows with `is_deleted=1` are only filtered out by `FINAL` queries but remain physically stored. With `clean_deleted_rows='Always'`, ClickHouse removes them during merges.

This is different from dlt's `merge` write disposition, which deduplicates immediately during loading via explicit SQL statements. Choose `ReplacingMergeTree` when eventual consistency is acceptable and you want ClickHouse to manage deduplication natively.
:::

## Sorting and partitioning

You can use the `clickhouse_adapter` to specify a [sorting](https://clickhouse.com/docs/engines/table-engines/mergetree-family/mergetree#order_by) and/or [partition](https://clickhouse.com/docs/engines/table-engines/mergetree-family/custom-partitioning-key) key:

```py
from dlt.destinations.adapters import clickhouse_adapter

@dlt.resource
def my_resource():
    ...

clickhouse_adapter(
   my_resource,
   sort="updated_at",
   partition="org",
)
```

`sort` and `partition` are used to generate the `ORDER BY` and `PARTITION BY` clauses of the table creation statement, and they accept either a **sequence of column names** or a **SQL expression**:

1. **sequence of column names:** recommended if column transformations are not required
2. **SQL expression:** use if column transformations are required

The two examples below show both approaches to adapt `my_resource`:

```py
@dlt.resource(
   columns={
      "timestamp": {"nullable": False},
      "town": {"nullable": False},
      "street": {"nullable": False}
   }
)
def my_resource():
    ...
```

### Example 1: sequence of column names

```py
from dlt.destinations.adapters import clickhouse_adapter

clickhouse_adapter(
   my_resource,
   sort=["timestamp", "street"],
   partition=["town"]
)
```

Corresponding SQL:

```sql
CREATE TABLE ...
...
ORDER BY (timestamp, street)
PARTITION by town
```

### Example 2: SQL expression

```py
from dlt.destinations.adapters import clickhouse_adapter

clickhouse_adapter(
   my_resource,
   sort="(upper(town), street)",
   partition="toYYYYMMDD(timestamp)"
)
```

Corresponding SQL:

```sql
CREATE TABLE ...
...
ORDER BY (upper(town), street)
PARTITION BY toYYYYMMDD(timestamp)
```

### Usage notes

SQL expressions are used **as is** to generate the SQL clauses. Hence, when providing a SQL expression, use normalized column names:

```py
from dlt.destinations.adapters import clickhouse_adapter

@dlt.resource(columns={"TIMESTAMP": {"nullable": False}})  # non-normalized column name (upper case)
def my_resource():
    ...

clickhouse_adapter(my_resource, partition="toYYYYMMDD(timestamp)")  # RIGHT: normalized column name (lower case)

clickhouse_adapter(my_resource, partition="toYYYYMMDD(TIMESTAMP)")  # WRONG: non-normalized column name (lower case)
```

:::note

- The sorting/partitioning key can only be set when the table is first created. The value for `sort`/`partition` is ignored for existing tables.
- To replace one partition with a merge, set a destination scope on the partition column. Read [Replacing a partition with `delete-insert`](../../general-usage/merge-loading.md#replacing-a-partition-with-delete-insert).
- We explicitly mark the sorting/partition columns as **not nullable** in the examples above, because, by default, ClickHouse does not allow nullable columns in the sorting/partition key. Set `allow_nullable_key` to `True` in your [table settings](#mergetree-table-settings) if you insist on nullable key columns.
:::

### `sort` and `partition` column hints

`dlt` automatically creates `sort`/`partition` [column hints](../../general-usage/schema.md#tables-and-columns) for columns present in the `sort`/`partition` value provided to `clickhouse_adapter` (when this value is a SQL expression, we parse it to extract the column names).

Although it's possible to set `sort`/`partition` column hints directly, we recommend using `clickhouse_adapter` instead.

If you still choose to set `sort`/`partition` column hints yourself, know that:

- columns are added to the `ORDER BY`/`PARTITION BY` clause in order of appearance in the schema
- they may be overridden/removed if you also use `clickhouse_adapter`: the adapter takes precedence, and it will set column hints in accordance with the values provided to its `sort`/`partition` parameters

## MergeTree table settings

Use the `settings` parameter of the `clickhouse_adapter` to specify [MergeTree settings](https://clickhouse.com/docs/operations/settings/merge-tree-settings) for the table:

```py
from dlt.destinations.adapters import clickhouse_adapter

@dlt.resource
def my_resource():
    ...

clickhouse_adapter(
   my_resource,
   settings = {
      "allow_nullable_key": True,
      "max_suspicious_broken_parts": 500,
      "deduplicate_merge_projection_mode": "ignore"
   }
)
```

`dlt` generates the `SETTINGS` clause of the `CREATE TABLE` statement from the `settings` parameter.
`MergeTree` and `ReplacingMergeTree` tables also get `non_replicated_deduplication_window = 1000`
unless you set it (see
[Retries and deduplication](#retries-and-deduplication)):

```sql
CREATE TABLE ...
...
SETTINGS allow_nullable_key = true, max_suspicious_broken_parts = 500, deduplicate_merge_projection_mode = 'ignore', non_replicated_deduplication_window = 1000
```

## Column codecs

Use the `codecs` parameter of the `clickhouse_adapter` to specify [codecs](https://clickhouse.com/docs/sql-reference/statements/create/table#column_compression_codec) for the table's columns:

```py
from dlt.destinations.adapters import clickhouse_adapter

@dlt.resource
def my_resource():
    ...

clickhouse_adapter(
   my_resource,
   codecs = {
      "town": "ZSTD(3)",
      "number": "Delta, ZSTD(2)"
   }
)
```

The codecs are used in the table creation statement as follows:

```sql
CREATE TABLE my_resource
(
   `town` String CODEC(ZSTD(3)),
   `street` String, -- no codec specified
   `number` Int64 CODEC(Delta, ZSTD(2))
)
...
```

## Staging support

ClickHouse supports Amazon S3, Google Cloud Storage, and Azure Blob Storage as file staging destinations.

`dlt` will upload Parquet or JSONL files to the staging location and use ClickHouse table functions to load the data directly from the staged files.

Please refer to the filesystem documentation to learn how to configure credentials for the staging destinations:

- [Amazon S3](./filesystem.md#aws-s3)
- [Google Cloud Storage](./filesystem.md#google-storage)
- [Azure Blob Storage](./filesystem.md#azure-blob-storage)

To run a pipeline with staging enabled:

```py
pipeline = dlt.pipeline(
  pipeline_name='chess_pipeline',
  destination='clickhouse',
  staging='filesystem',  # add this to activate staging
  dataset_name='chess_data'
)
```

### Using Google Cloud or S3-compatible storage as a staging area

dlt supports using S3-compatible storage services, including Google Cloud Storage (GCS), as a staging area when loading data into ClickHouse.
This is handled automatically by
ClickHouse's [GCS table function](https://clickhouse.com/docs/en/sql-reference/table-functions/gcs), which dlt uses under the hood.

The ClickHouse GCS table function only supports authentication using Hash-based Message Authentication Code (HMAC) keys, which is compatible with the Amazon S3 API.
To enable this, GCS provides an S3
compatibility mode that emulates the S3 API, allowing ClickHouse to access GCS buckets via its S3 integration.

For detailed instructions on setting up S3-compatible storage with dlt, including AWS S3, MinIO, Tigris, and Cloudflare R2, refer to
the [dlt documentation on filesystem destinations](../../dlt-ecosystem/destinations/filesystem#using-s3-compatible-storage).

To set up GCS staging with HMAC authentication in dlt:

1. Create HMAC keys for your GCS service account by following the [Google Cloud guide](https://cloud.google.com/storage/docs/authentication/managing-hmackeys#create).

2. Configure the HMAC keys (`aws_access_key_id` and `aws_secret_access_key`) as well as `endpoint_url` in your dlt project's ClickHouse destination settings in `config.toml`, similar to how you would configure AWS S3 credentials:

```toml
[destination.filesystem]
bucket_url = "s3://my_awesome_bucket"

[destination.filesystem.credentials]
aws_access_key_id = "JFJ$$*f2058024835jFffsadf"
aws_secret_access_key = "DFJdwslf2hf57)%$02jaflsedjfasoi"
project_id = "my-awesome-project"
endpoint_url = "https://storage.googleapis.com"
```

:::warning
When configuring the `bucket_url` for S3-compatible storage services like Google Cloud Storage (GCS) with ClickHouse in dlt, ensure that the URL is prepended with `s3://` instead of `gs://`. This is
because the ClickHouse GCS table function requires the use of HMAC credentials, which are compatible with the S3 API. Prepending with `s3://` allows the HMAC credentials to integrate properly with
dlt's staging mechanisms for ClickHouse.
:::

When using S3 for a staging area you can alternatively have ClickHouse authenticate using Role-based access with the
[supported](https://clickhouse.com/docs/sql-reference/table-functions/s3#using-s3-credentials-clickhouse-cloud) `extra_credentials` argument by setting this with the destination credentials:

```py
import dlt
from dlt.destinations import clickhouse

destination = clickhouse(
  credentials={
    # Other credentials you need
    "s3_extra_credentials": {
      'role_arn': 'arn:your:role' # The AWS Role assumed by ClickHouse
    }
  }
)

pipeline = dlt.pipeline(
  pipeline_name='chess_pipeline',
  destination=destination,
  staging='filesystem',  # add this to activate staging
  dataset_name='chess_data'
)
```

### dbt support

Integration with [dbt](../transformations/dbt/dbt.md) is supported via dbt-clickhouse. dbt-clickhouse builds a dbt schema as a ClickHouse database, so the dbt profile of `dlt` runs only when `dlt` stores each dataset as a database: set `dataset_mode = "database"`, see [Datasets](#datasets). The dbt profile of `dlt` writes the models to the database of the dataset and creates the databases of custom schemas with your `database_engine`.

In `prefix` mode the dbt runner raises a configuration error for a dataset with a name. A dataset that `dlt` already loaded in `prefix` mode cannot switch to `database` mode, see [Datasets](#datasets). Run dbt on such a dataset with [your own profile](../transformations/dbt/dbt.md#use-your-own-dbt-profiles): set `package_profiles_dir` in `[dbt_package_runner]`, which `dlt.dbt.package` reads as well, and keep the models in the database of the credentials with `schema: "{{ env_var('DLT__CREDENTIALS__DATABASE') }}"`.

### Syncing of `dlt` state

This destination fully supports [dlt state sync](../../general-usage/state#syncing-state-with-destination).

<!--@@@DLT_TUBA clickhouse-->
