---
title: Snowflake
description: Snowflake `dlt` destination
keywords: [Snowflake, destination, data warehouse]
---
# Snowflake

## Install `dlt` with Snowflake

To install the `dlt` library with Snowflake dependencies, run:

```cli
pip install "dlt[snowflake]"
```

<!--@@@DLT_DESTINATION_CAPABILITIES snowflake-->

## Setup guide

1. Initialize a project with a pipeline that loads to Snowflake by running:

```cli
dlt init chess snowflake
```

2. Install the necessary dependencies for Snowflake by running:

```cli
pip install -r requirements.txt
```

This will install `dlt` with the `snowflake` extra, which contains the Snowflake Python dbapi client.

3. Create a new database, user, and give `dlt` access.

Read the next chapter below.

4. Enter your credentials into `.dlt/secrets.toml`.
It should now look like this:

```toml
[destination.snowflake.credentials]
database = "dlt_data"
password = "<password>"
username = "loader"
host = "kgiotue-wn98412"
warehouse = "COMPUTE_WH"
role = "DLT_LOADER_ROLE"
```

In the case of Snowflake, the **host** is your [Account Identifier](https://docs.snowflake.com/en/user-guide/admin-account-identifier). You can get it in **Admin**/**Accounts** by copying the account URL: [https://kgiotue-wn98412.snowflakecomputing.com](https://kgiotue-wn98412.snowflakecomputing.com) and extracting the host name (**kgiotue-wn98412**).

The **warehouse** and **role** are optional if you assign defaults to your user. In the example below, we do not do that, so we set them explicitly.

### Set up the database user and permissions

The instructions below assume that you use the default account setup that you get after creating a Snowflake account. You should have a default warehouse named **COMPUTE_WH** and a Snowflake account. Below, we create a new database, user, and assign permissions. The permissions are very generous. A more experienced user can easily reduce `dlt` permissions to just one schema in the database.

```sql
-- create database with standard settings
CREATE DATABASE dlt_data;
-- create new user - set your password here
CREATE USER loader WITH PASSWORD='<password>';
-- we assign all permissions to a role
CREATE ROLE DLT_LOADER_ROLE;
GRANT ROLE DLT_LOADER_ROLE TO USER loader;
-- give database access to new role
GRANT USAGE ON DATABASE dlt_data TO DLT_LOADER_ROLE;
-- allow `dlt` to create new schemas
GRANT CREATE SCHEMA ON DATABASE dlt_data TO ROLE DLT_LOADER_ROLE;
-- allow access to a warehouse named COMPUTE_WH
GRANT USAGE ON WAREHOUSE COMPUTE_WH TO DLT_LOADER_ROLE;
-- grant access to all future schemas and tables in the database
GRANT ALL PRIVILEGES ON FUTURE SCHEMAS IN DATABASE dlt_data TO DLT_LOADER_ROLE;
GRANT ALL PRIVILEGES ON FUTURE TABLES IN DATABASE dlt_data TO DLT_LOADER_ROLE;
```

Now you can use the user named `LOADER` to access the database `DLT_DATA` and log in with the specified password.

You can also decrease the suspend time for your warehouse to 1 minute (**Admin**/**Warehouses** in Snowflake UI).

### Authentication types

Snowflake destination accepts these authentication types:

- Password authentication
- [Key pair authentication](https://docs.snowflake.com/en/user-guide/key-pair-auth)
- OAuth authentication
- Snowflake-provided OAuth token authentication (Snowpark Container Services)
- [Connections from `connections.toml`](#use-a-connection-from-connectionstoml), including the connection that Snowflake mounts in Snowpark Container Services

The **password authentication** is not any different from other databases like Postgres or Redshift. `dlt` follows the same syntax as the [SQLAlchemy dialect](https://docs.snowflake.com/en/developer-guide/python-connector/sqlalchemy#required-parameters).

You can also pass credentials as a database connection string. For example:

```toml
# Keep it at the top of your TOML file, before any section starts
destination.snowflake.credentials="snowflake://loader:<password>@kgiotue-wn98412/dlt_data?warehouse=COMPUTE_WH&role=DLT_LOADER_ROLE"

```

In **key pair authentication**, you use private - public key pair to authenticate. `dlt` supports the following key formats:

1. Base64-encoded DER format ([dbt also recommends](https://docs.getdbt.com/docs/core/connect-data-platform/snowflake-setup#key-pair-authentication) base64-encoded private keys for Snowflake connections).
2. Plain-text or base64 encoded PEM format.

The private key may also be encrypted. In that case, you must provide a passphrase alongside the private key.

```toml
[destination.snowflake.credentials]
database = "dlt_data"
username = "loader"
host = "kgiotue-wn98412"
private_key = "LS0tLS1CRUdJTiBFTkNSWVBURUQgUFJJ....Qo="
private_key_passphrase="passphrase"
```

> You can easily get the base64-encoded value of your private key by running `base64 -i <path-to-private-key-file>.der` in your terminal

If you pass a passphrase or private_key in the connection string, **please URL encode it** or your keys will be mangled after decoding the
query string:

```toml
# Keep it at the top of your TOML file, before any section starts
destination.snowflake.credentials="snowflake://loader:<password>@kgiotue-wn98412/dlt_data?private_key=<url encoded base64 pem|der>&amp;private_key_passphrase=<url encoded passphrase>"
```

If you prefer to just pass a path to a private key file (in one of the formats above, binary formats are not supported), you can use
`private_key_path` instead of `private_key` in `toml`, query string (**please URL encode it**) or environment variables. For example:

`DESTINATION__SNOWFLAKE__PRIVATE_KEY_PATH=path_to_pem.pem`

In **OAuth authentication**, you can use an OAuth provider like Snowflake, Okta, or an external browser to authenticate. In the case of Snowflake OAuth, you pass your `authenticator` and refresh `token` as below:

```toml
[destination.snowflake.credentials]
database = "dlt_data"
username = "loader"
authenticator="oauth"
token="..."
```

or in the connection string as query parameters.

In the case of external authentication, you need to find documentation for your OAuth provider. Refer to Snowflake [OAuth](https://docs.snowflake.com/en/user-guide/oauth-intro) for more details.

In **Workload Identity Federation (WIF)** authentication, set `authenticator` to
`WORKLOAD_IDENTITY` and pass `workload_identity_provider` as `AWS`, `AZURE`, `GCP`,
or `OIDC`. For `OIDC`, also set `token`. Requires `snowflake-connector-python>=3.17.0`.
See [Snowflake WIF](https://docs.snowflake.com/en/user-guide/workload-identity-federation).

```toml
[destination.snowflake.credentials]
database = "dlt_data"
host = "kgiotue-wn98412"
authenticator = "WORKLOAD_IDENTITY"
workload_identity_provider = "AWS"
```

### Use a connection from `connections.toml`

To use a connection of the Snowflake CLI or the Python connector, set `connection_name` instead of credentials:

```toml
[destination.snowflake.credentials]
connection_name = "dev"
# optional: override the database, warehouse or role of the connection
database = "dlt_data"
```

The connector loads the connection from
[`connections.toml`](https://docs.snowflake.com/en/developer-guide/python-connector/python-connector-connect#connecting-using-the-connections-toml-file)
in `SNOWFLAKE_HOME` (default `~/.snowflake`). If that folder does not exist, the connector uses the config folder of
the platform, for example `~/.config/snowflake` on Linux. If you set other credentials (`host`, `username`,
`password`, `authenticator`, keys, tokens) together with `connection_name`, `dlt` raises a configuration error.
`dlt` sets `application` and `session_timezone` (`UTC` by default) over the values of the connection. To change
them, set them in the credentials.

`dlt` does not use the **default connection** of the connector (`SNOWFLAKE_DEFAULT_CONNECTION_NAME`,
`default_connection_name` in `config.toml`, or `[default]`) on its own. To use a connection, set `connection_name`.

In **Snowpark Container Services**, a service that mounts a connection needs no credentials. Without credentials,
`dlt` uses the connection that Snowflake mounts into the container. If the service does not mount a connection, set
`authenticator` to `oauth` and leave out `host` and `token`. `dlt` then reads the
[Snowflake-provided OAuth token](https://docs.snowflake.com/en/developer-guide/snowpark-container-services/additional-considerations-services-jobs#connecting-with-a-snowflake-provided-oauth-token)
of the container:

```toml
[destination.snowflake.credentials]
database = "dlt_data"
authenticator = "oauth"
```

To fall back to the default connection when the named one is not defined, set
`allow_default_connection_fallback`. One profile then works in two places: on your machine with the named
connection, and in a Snowpark container with the mounted connection:

```toml
[destination.snowflake.credentials]
connection_name = "prod"
allow_default_connection_fallback = true
```

The [dbt runner](../transformations/dbt/dbt.md) gets the password, key pair, OAuth token or programmatic access
token of the connection.

### Additional connection options

We pass all query parameters to the `connect` function of the Snowflake Python Connector. For example:

```toml
[destination.snowflake.credentials]
database = "dlt_data"
authenticator="oauth"
[destination.snowflake.credentials.query]
timezone="UTC"
# keep session alive beyond 4 hours
client_session_keep_alive=true
```

This will set the timezone and session keep alive. Mind that if you use TOML, your configuration is typed. The alternative:
`"snowflake://loader/dlt_data?authenticator=oauth&timezone=UTC&client_session_keep_alive=true"`
will pass `client_session_keep_alive` as a string to the connect method (which we didn't verify if it works).

### Session timezone

`dlt` sets the session `TIMEZONE` to `UTC`, so a load does not take the timezone of the account. It
does not change the column types that `CREATE TABLE` produces.
[`TIMESTAMP_LTZ` columns](#timestamp_ltz-or-timestamp_tz) render in this timezone.

```toml
[destination.snowflake.credentials]
session_timezone = "Europe/Berlin"
```

Set it to an empty value to keep the account default. The `timezone` query parameter does the same
thing and takes precedence.

### Write disposition

All write dispositions are supported.

If you set the [`replace` strategy](../../general-usage/full-loading.md) to `staging-optimized`, the destination tables will be dropped and recreated with a [clone command](https://docs.snowflake.com/en/sql-reference/sql/create-clone) from the staging tables.

#### Atomic swap replacement

Snowflake supports atomic table swapping as an optional optimization when using the `staging-optimized` replace strategy. When enabled via the `enable_atomic_swap` configuration option, destination and staging tables are swapped using Snowflake's `ALTER TABLE ... SWAP WITH ...` functionality instead of the default clone operation. Each table is swapped by a separate job: a root table and its nested tables are not swapped together, and a failed swap is retried only for its table.

Each table retains its original permissions after swapping, so you must ensure any `FUTURE GRANT`s configured on the staging schema are appropriate for your use case. Additionally, dlt does not automatically drop staging tables, which means the previous production table (with all its permissions) becomes the staging table for the next load.

To enable atomic swap, add the following to your configuration:

```toml
[destination.snowflake]
enable_atomic_swap = true
```

Or via environment variable:

```text
DESTINATION__SNOWFLAKE__ENABLE_ATOMIC_SWAP=true
```

Or as an argument to `dlt.destinations.snowflake`:

```py
import dlt

pipeline = dlt.pipeline(
    pipeline_name="...",
    destination=dlt.destinations.snowflake(enable_atomic_swap=True),
)
```

### Data loading

The data is loaded using an internal Snowflake stage. We use the `PUT` command and per-table built-in stages by default. Stage files are kept by default, unless specified otherwise via the `keep_staged_files` parameter:

```toml
[destination.snowflake]
keep_staged_files = false
```

:::note
`dlt` overrides autocommit settings on Account and User level: `TRUE` is set explicitly when outside of transaction.
:::

### Data types

`snowflake` supports various timestamp types, which can be configured using the column flags `timezone` and `precision` in the `dlt.resource` decorator or the `pipeline.run` method.

- **Precision**: Allows you to specify the number of decimal places for fractional seconds, ranging from 0 to 9. It can be used in combination with the `timezone` flag.
- **Timezone**:
  - Setting `timezone=False` maps to `TIMESTAMP_NTZ`.
  - Setting `timezone=True` (or omitting the flag, which defaults to `True`) maps to `TIMESTAMP_LTZ`.

#### Example precision and timezone: TIMESTAMP_NTZ(3)

```py
@dlt.resource(
    columns={"event_tstamp": {"data_type": "timestamp", "precision": 3, "timezone": False}},
    primary_key="event_id",
)
def events():
    yield [{"event_id": 1, "event_tstamp": "2024-07-30T10:00:00.123"}]

pipeline = dlt.pipeline(destination="snowflake")
pipeline.run(events())
```

#### TIMESTAMP_LTZ or TIMESTAMP_TZ

`TIMESTAMP_LTZ` stores an absolute instant. Every session reads it in its own timezone, which is
what a timezone-aware `dlt` timestamp means.

`TIMESTAMP_TZ` stores an offset next to each value and returns that offset to every reader. Because
`dlt` normalizes timestamps to UTC before it writes them, that stored offset is always UTC. It tells
a reader nothing about the source, and it does not change with the session.

`TIMESTAMP_LTZ` is therefore the default.

Set the session timezone with the `session_timezone` credential (`UTC` by default) to control what
`TIMESTAMP_LTZ` renders.

If a downstream consumer depends on the stored offset, keep `TIMESTAMP_TZ`:

```toml
[destination.snowflake]
use_timestamp_tz = true
```

Or as an argument to `dlt.destinations.snowflake`:

```py
import dlt

pipeline = dlt.pipeline(
    pipeline_name="...",
    destination=dlt.destinations.snowflake(use_timestamp_tz=True),
)
```

:::note
`dlt` never alters a column that already exists. A pipeline that ran while `TIMESTAMP_TZ` was the
default keeps those columns. Only new tables and new columns get `TIMESTAMP_LTZ`.

[Structured types](#nested-types-array-and-object) are the exception. `dlt` re-applies the full type
of a structured column on every load. Snowflake then rejects the changed nested field with
`cannot change column PAYLOAD.ts from type TIMESTAMP_TZ(6) to TIMESTAMP_LTZ(6)`. If you enabled
`use_nested_types` before `TIMESTAMP_LTZ` became the default, and a structured column holds a
timestamp, set `use_timestamp_tz = true`.
:::

### DECFLOAT type

Snowflake's [DECFLOAT](https://docs.snowflake.com/en/sql-reference/data-types-numeric#decfloat) type stores exact decimal values with up to 36 significant digits and a dynamic base-10 exponent. Unlike the standard `DECIMAL(38,9)` type (which fixes the scale at 9), DECFLOAT preserves the exact number of significant digits regardless of where the decimal point falls.

Enable DECFLOAT for unbound decimal columns:

```py
import dlt

pipeline = dlt.pipeline(
    destination=dlt.destinations.snowflake(use_decfloat=True),
    pipeline_name="my_pipeline",
)
```

Or via configuration:

```toml
[destination.snowflake]
use_decfloat=true
```

When `use_decfloat` is enabled, decimal columns **without** explicit precision are stored as `DECFLOAT`. Decimal columns **with** explicit precision (e.g. `precision=10, scale=2`) continue to use `NUMBER(p,s)`.

#### Retrieving DECFLOAT data without precision loss

The Snowflake Python connector converts DECFLOAT values to Python `decimal.Decimal` objects during fetch. **Crucially**, it uses the current thread-local decimal context to create these objects. Python's default precision is 28 digits, but DECFLOAT supports up to 36. You **must** increase the decimal context precision before fetching to avoid silent truncation:

```py
import decimal

# Set precision BEFORE fetching — the connector uses the active context
with decimal.localcontext() as ctx:
    ctx.prec = 38  # enough for DECFLOAT's 36 significant digits

    rows = pipeline.dataset().my_table.select("amount").fetchall()
    # rows[0][0] is a Decimal with full 36-digit precision
```

Without this, values with more than 28 significant digits are silently rounded at fetch time.

#### Limitations

- **Text-based formats only**: DECFLOAT works with `jsonl` and `csv` loader formats. Parquet staging does not work because Parquet's decimal type uses fixed precision/scale and cannot represent DECFLOAT's dynamic range. Values exceeding `DECIMAL(38,9)` will fail at the normalize step.
- **No Arrow/DataFrame support**: The Snowflake connector does not recognize DECFLOAT when fetching via Arrow (`pipeline.dataset().table.df()` or `.arrow()`). The DECFLOAT column is returned as a raw dict `{'exponent': ..., 'significand': ...}` instead of a proper value. Use `fetchall()` or `fetchone()` instead.
- **Python decimal context**: Always set `decimal.getcontext().prec` (or use `decimal.localcontext()`) to at least 38 before fetching DECFLOAT data with more than 28 significant digits.

### Nested types (ARRAY and OBJECT)

<!-- since: 1.30.0 -->

:::caution
This is experimental feature. We plan to promote "json" with struct
definition to full fledged "nested" type.
:::

By default a nested (`json`) column is stored as a single `VARIANT`. Enable `use_nested_types` to create native Snowflake structured `ARRAY`/`OBJECT`/`MAP` columns instead:

```toml
[destination.snowflake]
use_nested_types=true
```

The structured type is derived from the **Arrow type** of the nested column. You provide that type either by loading Arrow data or by declaring the column with a `pyarrow` schema. For example, an Arrow `struct<tags: list<int>, address: struct<city: string, zip: int>>` becomes `OBJECT(tags ARRAY(NUMBER(19,0)), address OBJECT(city VARCHAR, zip NUMBER(19,0)))`.

#### Parquet: load Arrow data

Arrow data carries the nested type natively; load it with the `parquet` format:

```py
import dlt
import pyarrow as pa

payload_type = pa.struct(
    [
        ("tags", pa.list_(pa.int64())),
        ("address", pa.struct([("city", pa.string()), ("zip", pa.int64())])),
    ]
)
items = pa.table(
    {
        "id": [1],
        "payload": pa.array([{"tags": [1, 2], "address": {"city": "Berlin", "zip": 10115}}], payload_type),
    }
)

pipeline = dlt.pipeline("my_pipeline", destination=dlt.destinations.snowflake(use_nested_types=True))
pipeline.run(items, table_name="items", loader_file_format="parquet")
```

#### JSON: declare the Arrow schema upfront

For plain (non-Arrow) data, declare the nested column with a `pyarrow` schema via `columns` (other columns are inferred from the data) and load with `jsonl`:

```py
import dlt
import pyarrow as pa

@dlt.resource(
    columns=pa.schema(
        [
            pa.field(
                "payload",
                pa.struct(
                    [
                        ("tags", pa.list_(pa.int64())),
                        ("address", pa.struct([("city", pa.string()), ("zip", pa.int64())])),
                    ]
                ),
            )
        ]
    )
)
def items():
    yield {"id": 1, "payload": {"tags": [1, 2], "address": {"city": "Berlin", "zip": 10115}}}

pipeline = dlt.pipeline("my_pipeline", destination=dlt.destinations.snowflake(use_nested_types=True))
pipeline.run(items(), loader_file_format="jsonl")
```

#### Schema and type evolution

Nested columns evolve like regular columns:

- **New nested columns** are added on later loads via `ALTER TABLE ... ADD COLUMN`; rows loaded earlier get `NULL`.
- **New fields inside an existing struct** migrate in place: `dlt` re-issues `ALTER COLUMN ... SET DATA TYPE OBJECT(...)`, which Snowflake applies as a metadata-only change (no table rewrite), and earlier rows get `NULL` for the new field.

You can add fields (top-level or nested), but — as with regular columns — you cannot change an existing field's type or an `ARRAY` element type, nor convert a structured column back to `VARIANT`.

Notes:

- Opt-in and backward compatible: without the flag, nested columns remain `VARIANT`.
- Works with both `parquet` and `jsonl`. For `jsonl`, every field declared in a struct must be present in each record (use `null` for missing values) — an absent key fails the load.
- For `parquet`, `dlt` automatically enables Snowflake's **vectorized scanner**, because null fields inside structured columns only load with it.
- **Warning:** struct field names — like keys inside a `VARIANT` — are **not** normalized. They are stored exactly as they appear in the Arrow type (case-sensitive, no snake_case conversion) and must match the keys in your data verbatim.

## Supported file formats

* [JSONL](../file-formats.md#jsonl) is used by default.
* [Parquet](../file-formats.md#parquet) is supported.
* [CSV](../file-formats.md#csv) is supported.

When staging is enabled:

* [JSONL](../file-formats.md#jsonl) is used by default.
* [Parquet](../file-formats.md#parquet) is supported.
* [CSV](../file-formats.md#csv) is supported.

:::warning
When loading from Parquet, Snowflake will store `json` types (JSON) in `VARIANT` as a string. Use the JSONL format instead, use `PARSE_JSON` to update the `VARIANT` field after loading, or enable [`use_nested_types`](#nested-types-array-and-object) to load Arrow-nested data into native `ARRAY`/`OBJECT` columns.
:::

When using the Parquet format, you can enable the **vectorized scanner** to improve performance. By default, this feature uses the `ON_ERROR=ABORT_STATEMENT` setting in `dlt`, which stops execution if an error occurs.
To enable the vectorized scanner, add the following to your configuration:

```toml
[destination.snowflake]
use_vectorized_scanner=true
```

:::note
The  **vectorized scanner** explicitly displays `NULL` values in the output and has specific characteristics. Please refer to the official Snowflake documentation.
:::

### Custom CSV formats

By default, we support the CSV format [produced by our writers](../file-formats.md#settings), which is comma-delimited, with a header, and optionally quoted.

You can configure your own formatting, i.e., when [importing](../../general-usage/resource.md#import-external-files) external `csv` files.

```toml
[destination.snowflake.csv_format]
delimiter="|"
include_header=false
on_error_continue=true
```

This will read a `|` delimited file, without a header, and will continue on errors.

Note that we ignore missing columns `ERROR_ON_COLUMN_COUNT_MISMATCH = FALSE` and we will insert NULL into them.

## Supported column hints

Snowflake supports the following [column hints](../../general-usage/schema#tables-and-columns):

* `cluster` - Makes column part of [cluster key](https://docs.snowflake.com/en/user-guide/tables-clustering-keys), can be added to many columns. The `cluster` columns are added to the cluster key in order of appearance in the table schema. Changing `cluster` hints after table creation is supported, but the changes will only be applied if/when a new column is added.
* `unique` - Creates UNIQUE hint on a Snowflake column, can be added to many columns. ([optional](#additional-destination-options))
* `primary_key` - Creates PRIMARY KEY on selected column(s), may be compound. ([optional](#additional-destination-options))

`unique` and `primary_key` are not enforced and `dlt` does not instruct Snowflake to `RELY` on them when
query planning.

## Table and column identifiers

Snowflake supports both case-sensitive and case-insensitive identifiers. All unquoted and uppercase identifiers resolve case-insensitively in SQL statements. Case-insensitive [naming conventions](../../general-usage/naming-convention.md#case-sensitive-and-insensitive-destinations) like the default **snake_case** will generate case-insensitive identifiers. Case-sensitive (like **sql_cs_v1**) will generate
case-sensitive identifiers that must be quoted in SQL statements.

:::note
Names of tables and columns in [schemas](../../general-usage/schema.md) are kept in lowercase like for all other destinations. This is the pattern we observed in other tools, i.e., `dbt`. In the case of `dlt`, it is, however, trivial to define your own uppercase [naming convention](../../general-usage/schema.md#naming-convention).
:::

## Staging support

Snowflake supports S3 and GCS as file staging destinations. `dlt` will upload files in the Parquet format to the bucket provider and will ask Snowflake to copy their data directly into the db.

Alternatively to Parquet files, you can also specify jsonl as the staging file format. For this, set the `loader_file_format` argument of the `run` command of the pipeline to `jsonl`.

### Snowflake and Amazon S3

Please refer to the [S3 documentation](./filesystem.md#aws-s3) to learn how to set up your bucket with the bucket_url and credentials. For S3, the `dlt` loader will use the AWS credentials provided for S3 to access the S3 bucket if not specified otherwise (see config options below). Alternatively, you can create a stage for your S3 Bucket by following the instructions provided in the [Snowflake S3 documentation](https://docs.snowflake.com/en/user-guide/data-load-s3-config-storage-integration).
The basic steps are as follows:

* Create a storage integration linked to GCS and the right bucket.
* Grant access to this storage integration to the Snowflake role you are using to load the data into Snowflake.
* Create a stage from this storage integration in the PUBLIC namespace, or the namespace of the schema of your data.
* Also grant access to this stage for the role you are using to load data into Snowflake.
* Provide the name of your stage (including the namespace) to `dlt` like so:

To prevent `dlt` from forwarding the S3 bucket credentials on every command, and set your S3 stage, change these settings:

```toml
[destination]
stage_name="PUBLIC.my_s3_stage"
```

:::important Stage URL Path Matching
When using `stage_name` with external staging, ensure that the stage URL path configured in Snowflake exactly matches the `bucket_url` path in your filesystem configuration:

- Both paths should either end with a trailing slash (`/`) or both should have no trailing slash
- If your stage includes a subfolder path (e.g., `/my_dlt_staging/`), this must be included in the Snowflake stage definition

For example:

- If your `bucket_url` is `s3://bucket` your Snowflake stage must also point to `s3://bucket`.
- If your `bucket_url` is `s3://bucket/my_dlt_staging/` your Snowflake stage should be the same path exactly: `s3://bucket/my_dlt_staging/`.
:::

To run Snowflake with S3 as the staging destination:

```py
# Create a `dlt` pipeline that will load
# chess player data to the Snowflake destination
# via staging on S3
pipeline = dlt.pipeline(
    pipeline_name='chess_pipeline',
    destination='snowflake',
    staging='filesystem', # add this to activate the staging location
    dataset_name='player_data'
)
```

### Snowflake and Google Cloud Storage

Please refer to the [Google Storage filesystem documentation](./filesystem.md#google-storage) to learn how to set up your bucket with the bucket_url and credentials. For GCS, you can define a stage in Snowflake and provide the stage identifier in the configuration (see config options below). Please consult the Snowflake Documentation on [how to create a stage for your GCS Bucket](https://docs.snowflake.com/en/user-guide/data-load-gcs-config). The basic steps are as follows:

* Create a storage integration linked to GCS and the right bucket.
* Grant access to this storage integration to the Snowflake role you are using to load the data into Snowflake.
* Create a stage from this storage integration in the PUBLIC namespace, or the namespace of the schema of your data.
* Also grant access to this stage for the role you are using to load data into Snowflake.
* Provide the name of your stage (including the namespace) to `dlt` like so:

```toml
[destination]
stage_name="PUBLIC.my_gcs_stage"
```

:::important Stage URL Path Matching
When using `stage_name` with external staging, ensure that the stage URL path configured in Snowflake exactly matches the `bucket_url` path in your filesystem configuration:

- Both paths should either end with a trailing slash (`/`) or both should have no trailing slash
- If your stage includes a subfolder path (e.g., `/my_dlt_staging/`), this must be included in the Snowflake stage definition

For example:

- If your `bucket_url` is `gs://bucket` your Snowflake stage must also point to `gs://bucket`.
- If your `bucket_url` is `gs://bucket/my_dlt_staging/` your Snowflake stage should be the same path exactly: `gs://bucket/my_dlt_staging/`.
:::

To run Snowflake with GCS as the staging destination:

```py
# Create a `dlt` pipeline that will load
# chess player data to the Snowflake destination
# via staging on GCS
pipeline = dlt.pipeline(
    pipeline_name='chess_pipeline',
    destination='snowflake',
    staging='filesystem', # add this to activate the staging location
    dataset_name='player_data'
)
```

### Snowflake and Azure Blob Storage

Please refer to the [Azure Blob Storage filesystem documentation](./filesystem.md#azure-blob-storage) to learn how to set up your bucket with the bucket_url and credentials. For Azure, the Snowflake loader will use the filesystem credentials for your Azure Blob Storage container if not specified otherwise (see config options below). Alternatively, you can define an external stage in Snowflake and provide the stage identifier. Please consult the Snowflake Documentation on [how to create a stage for your Azure Blob Storage Container](https://docs.snowflake.com/en/user-guide/data-load-azure). The basic steps are as follows:

* Create a storage integration linked to Azure Blob Storage and the right container.
* Grant access to this storage integration to the Snowflake role you are using to load the data into Snowflake.
* Create a stage from this storage integration in the PUBLIC namespace, or the namespace of the schema of your data.
* Also, grant access to this stage for the role you are using to load data into Snowflake.
* Provide the name of your stage (including the namespace) to `dlt` like so:

```toml
[destination]
stage_name="PUBLIC.my_azure_stage"
```

:::important Stage URL Path Matching
When using `stage_name` with external staging, ensure that the stage URL path configured in Snowflake exactly matches the `bucket_url` path in your filesystem configuration:

- Both paths should either end with a trailing slash (`/`) or both should have no trailing slash
- If your stage includes a subfolder path (e.g., `/my_dlt_staging/`), this must be included in the Snowflake stage definition
- Snowflake does not normalize paths, so exact matching is required

For example:

- If your `bucket_url` is `az://container` your Snowflake stage must also point to `az://container`.
- If your `bucket_url` is `az://container/my_dlt_staging/` your Snowflake stage should be the same path exactly: `az://container/my_dlt_staging/`.
:::

To run Snowflake with Azure as the staging destination:

```py
# Create a `dlt` pipeline that will load
# chess player data to the Snowflake destination
# via staging on Azure
pipeline = dlt.pipeline(
    pipeline_name='chess_pipeline',
    destination='snowflake',
    staging='filesystem', # add this to activate the staging location
    dataset_name='player_data'
)
```

## Additional destination options

You can define your own stage to PUT files and disable the removal of the staged files after loading.
You can also opt-in to [create indexes](#supported-column-hints).

```toml
[destination.snowflake]
# Use an existing named stage instead of the default. Default uses the implicit table stage per table
stage_name="DLT_STAGE"
# Whether to keep or delete the staged files after COPY INTO succeeds
keep_staged_files=true
# Add UNIQUE and PRIMARY KEY hints to tables
create_indexes=true
# Enable vectorized scanner when using the Parquet format
use_vectorized_scanner=true
# Create DECFLOAT columns for decimals without precision and scale
use_decfloat=true
# Create ARRAY, OBJECT and MAP columns from Arrow nested types instead of VARIANT
use_nested_types=true
# Create TIMESTAMP_TZ columns for timezone-aware timestamps instead of TIMESTAMP_LTZ
use_timestamp_tz=true
# Swap tables instead of cloning them with the staging-optimized replace strategy
enable_atomic_swap=true
```

Here every option is set, to show its name. Each of the last four changes how `dlt` creates or replaces tables, so read
its section first: [DECFLOAT type](#decfloat-type), [Nested types](#nested-types-array-and-object),
[TIMESTAMP_LTZ or TIMESTAMP_TZ](#timestamp_ltz-or-timestamp_tz) and [Atomic swap replacement](#atomic-swap-replacement).

### Setting up CSV format

You can provide [non-default](../file-formats.md#settings) csv settings via configuration file or explicitly.

```toml
[destination.snowflake.csv_format]
delimiter="|"
include_header=false
on_error_continue=true
```

or

```py
from dlt.destinations import snowflake
from dlt.common.data_writers.configuration import CsvFormatConfiguration

csv_format = CsvFormatConfiguration(delimiter="|", include_header=False, on_error_continue=True)

dest_ = snowflake(csv_format=csv_format)
```

Above, we set the CSV file format without a header, with **|** as a separator, and we request to ignore lines with errors.

:::tip
You'll need these settings when [importing external files](../../general-usage/resource.md#import-external-files).
:::

### Query tagging

`dlt` [tags sessions](https://docs.snowflake.com/en/sql-reference/parameters#query-tag) used for Snowflake operations with the following properties:

* **operation** - high-level dlt operation currently using the session
* **source** - name of the source (identical with the name of the `dlt` schema)
* **resource** - name of the resource (if known, else empty string)
* **table** - name of the table involved in the operation (if known, else empty string)
* **load_id** - load id associated with the operation (if known, else empty string)
* **pipeline_name** - name of the active pipeline (or empty string if not found)

You can define a query tag by defining a query tag placeholder in Snowflake credentials:

```toml
[destination.snowflake]
query_tag='{{"operation":"{operation}", "source":"{source}", "resource":"{resource}", "table": "{table}", "load_id":"{load_id}", "pipeline_name":"{pipeline_name}"}}'
```

which contains Python named formatters corresponding to tag names i.e., `{source}` will assume the name of the dlt source.

:::note

1. Query tagging is off by default. The `query_tag` configuration field is `None` by default and must be set to enable tagging.
2. `dlt` sets query tags for major Snowflake operations such as storage preparation, schema and state reads, schema updates, load jobs, and load completion.
3. Fields such as **resource**, **table**, and **load_id** may be empty for operations where that context does not apply.
4. Jobs processing table chains (i.e., SQL merge jobs) will use the top-level table as **table**.
:::

### dbt support

This destination [integrates with dbt](../transformations/dbt/dbt.md) via [dbt-snowflake](https://github.com/dbt-labs/dbt-snowflake). `dlt` shares passwords, key pairs, OAuth tokens and programmatic access tokens (as the password) with dbt runners. `dlt` does not pass any other authenticator to dbt: dbt connects with the user and the password, and `dlt` raises an error when the credentials have no password.

### Syncing of `dlt` state

This destination fully supports [dlt state sync](../../general-usage/state#syncing-state-with-destination).

### Snowflake connection identifier

We enable Snowflake to identify that the connection is created by `dlt`. Snowflake will use this identifier to better understand the usage patterns associated with `dlt` integration. The connection identifier is `dltHub_dlt`.

<!--@@@DLT_TUBA snowflake-->
