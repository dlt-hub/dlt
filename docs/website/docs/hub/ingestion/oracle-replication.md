---
title: "Source: Oracle replication"
description: Oracle replication with LogMiner
keywords: [Oracle, CDC, LogMiner, Oracle replication]
---
# Oracle replication

:::note
Use of the dltHub platform and toolkits is subject to a commercial dltHub License.
:::

dltHub replicates Oracle tables to any dlt destination with
[LogMiner](https://docs.oracle.com/en/database/oracle/oracle-database/19/sutil/oracle-logminer-utility.html):
an initial snapshot of each table, then the inserts, updates and deletes committed since the last
run, read from the redo log. No triggers or extra tables are created in the database.

Supported: Oracle 19c and later, single instance, non-CDB and pluggable databases. The source is
verified on Oracle 23ai, including mining a pluggable database from `CDB$ROOT` with a common user.
Oracle 19c is tested on 19.19 Enterprise Edition, as a non-CDB and mining a pluggable database
through `CDB$ROOT`. On a non-CDB and on `CDB$ROOT` the source lists the redo log files for
LogMiner itself, so the user that mines needs to read `V$LOGFILE` (`SELECT_CATALOG_ROLE` grants
it).

## Prerequisites

`init_replication` checks every prerequisite and names the statement that fixes each missing one.

### Enable archiving and supplemental logging

As SYSDBA (on `CDB$ROOT` for a pluggable database):

```sql
SHUTDOWN IMMEDIATE;
STARTUP MOUNT;
ALTER DATABASE ARCHIVELOG;
ALTER DATABASE OPEN;
ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;
```

On Oracle 23ai and later in local undo mode, a pluggable database can have minimal supplemental logging of its own instead, with none in `CDB$ROOT`. Run this in the pluggable database:

```sql
ALTER PLUGGABLE DATABASE ADD SUPPLEMENTAL LOG DATA;
```

On Oracle 19c, supplemental logging of a pluggable database needs minimal supplemental logging in `CDB$ROOT`, so use the statement in `CDB$ROOT` above. See the Oracle LogMiner docs for [26ai](https://docs.oracle.com/en/database/oracle/oracle-database/26/sutil/oracle-logminer-utility.html#GUID-6564DEB6-DE46-4269-BFA0-4797612DE7C0) and [19c](https://docs.oracle.com/en/database/oracle/oracle-database/19/sutil/oracle-logminer-utility.html#GUID-6564DEB6-DE46-4269-BFA0-4797612DE7C0).

For each replicated table:

```sql
ALTER TABLE app.orders ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
```

### Create the replication user

```sql
CREATE USER cdc IDENTIFIED BY "<password>";
GRANT CREATE SESSION, LOGMINING, SELECT_CATALOG_ROLE TO cdc;
GRANT EXECUTE ON SYS.DBMS_LOGMNR TO cdc;
GRANT FLASHBACK ON app.orders TO cdc;
GRANT SELECT ON app.orders TO cdc;
```

Oracle before 21c, such as 19c, cannot mine from inside a pluggable database. Create a common user
that mines from `CDB$ROOT`, as SYSDBA on `CDB$ROOT`:

```sql
CREATE USER c##cdc IDENTIFIED BY "<password>" CONTAINER=ALL;
GRANT CREATE SESSION, SET CONTAINER, LOGMINING, SELECT_CATALOG_ROLE TO c##cdc CONTAINER=ALL;
GRANT EXECUTE ON SYS.DBMS_LOGMNR TO c##cdc CONTAINER=ALL;
ALTER USER c##cdc SET CONTAINER_DATA=ALL CONTAINER=CURRENT;
```

Pass it as `mining_credentials`, connected to the service of `CDB$ROOT`. The user of `credentials`
then only reads the tables and the catalog in the pluggable database, and needs no mining grants:

```sql
CREATE USER cdc IDENTIFIED BY "<password>";
GRANT CREATE SESSION, SELECT_CATALOG_ROLE TO cdc;
GRANT SELECT ON app.orders TO cdc;
GRANT FLASHBACK ON app.orders TO cdc;
```

The owner of the tables needs neither `SELECT` nor `FLASHBACK` on them, and `FLASHBACK ANY TABLE`
replaces the `FLASHBACK` grants.

### Set up dlthub and the driver

The source needs dlt 1.33 or later with its matching dlthub; `dlt[hub]` installs dlthub, and the
`oracle` extra adds the Oracle driver:

```sh
pip install "dlt[hub]>=1.33" "dlthub[oracle]"
```

## Setting up the pipeline

The same script works on every run: the first run loads a snapshot of the tables, every later run
loads the changes committed since the run before.

```py
import dlt
from dlthub.sources.oracle_replication import (
    init_replication,
    replication_resource,
    uninitialized_tables,
)

credentials = "oracle+oracledb://cdc:<password>@host:1521/?service_name=PDB1"
tables = ["ORDERS", "ITEMS"]
pipeline = dlt.pipeline("oracle_replication", destination="duckdb")
missing = uninitialized_tables(pipeline, tables)
if missing:
    pipeline.run(init_replication(credentials, "APP", missing, initial_snapshot=True))
pipeline.run(replication_resource(credentials, "APP", tables))
```

Run the resources of `init_replication` and `replication_resource` in separate `pipeline.run`
calls, snapshots first. Running them in one `pipeline.run` raises
`InitInReplicationRunException`.

### Initial load

`init_replication` checks the database and the tables, reads the start position and returns the
resources to run: with `initial_snapshot=True` one snapshot resource per table, which replaces the
rows of the table with its rows as of the start position. Running them records the start position
in the pipeline state; nothing is written to Oracle. The position is kept only if the run extracts
the snapshots: a snapshot that fails leaves no position, and a snapshot that fails to load is
loaded by the next run before any change. Snapshots need dlt's default
`load.raise_on_failed_jobs = true`: with `false`, dlt would complete the load without a failed
snapshot job but with its position, so its rows would never load, and the snapshot resources
raise `FailedJobsIgnoredException` instead. Do not pass `raise_on_failed_jobs=False` to
`pipeline.load` for snapshots either.

Retry a snapshot that failed to load, never abort it. dlt's default replace strategy,
`truncate-and-insert`, empties the table when the load starts; the next `pipeline.run` loads the
pending package and fills it. Aborting the package with `pipeline.abort_packages()` or
`dlt pipeline <name> abort-packages` (`drop-pending-packages` is an alias that aborts too) restores
the start position from before the snapshot, while the table stays empty: replication continues on
the emptied table, and `uninitialized_tables` does not return it. If a snapshot was aborted, run
`init_replication(table_names=[...], initial_snapshot=True)` for that table again. For the same
reason the snapshot resources raise `SnapshotAutoAbortException` when
`load.auto_abort_on_terminal_error` is true. On SQL destinations, set the replace strategy to
`insert-from-staging`: the snapshot loads into the staging dataset first, and one transaction
replaces the rows of the table, so a failed snapshot keeps the old rows, also after an abort.
Keep `use_transactions_for_sql_jobs` on (the default) for this. On Redshift, `TRUNCATE` commits
on its own, so a failed final copy can still leave the table empty there.

```toml
# config.toml
[destination]
replace_strategy = "insert-from-staging"
```

`uninitialized_tables` returns the tables without a position, so the script runs
`init_replication` only for them. It restores the state from the destination first with
`pipeline.sync_destination()`, under the same conditions as `pipeline.run` (a destination,
`restore_from_destination` on, not `dev_mode`), so it also works on a machine without the local
state of earlier runs. Like in `pipeline.run`, the
sync replaces the local state and schemas when the destination has newer ones; when the dataset
does not exist at the destination, it deletes the local state and pending load packages.

To start from now without a snapshot, run `init_replication` without `initial_snapshot`: its one
resource loads no data and only records the position.

### Incremental loading

`replication_resource` starts from the recorded positions; without one it raises
`StartPositionRequiredException`. Each run loads the changes committed before it started, in
batches of whole transactions, see [Run length](#run-length). Never use `refresh="drop_sources"`
on a snapshot run: it wipes the state of every replication in the pipeline, so every replication
must start again from new snapshots.

Pass `server_time_zone` (for example `Europe/Berlin`) so commit times are right across daylight
saving changes. Use `backend="pyarrow"` to load Arrow tables; `NUMBER` without precision then needs
a `columns` hint (`UnboundedDecimalException`). Set `reflect_not_null=True` for NOT NULL columns in
the destination; a NOT NULL column that is no longer replicated raises `NotNullColumnGoneException`.
Replicate it again, or start the replication over without it: run
`dlt pipeline <pipeline_name> drop <replication_name> <TABLE>` to drop the tables and the state of
the replication, then run the script, which takes the snapshots of all its tables again.

### Run length

Bound long runs with `add_limit(max_time=...)`; the next run continues where the run stopped:

```py notype
pipeline.run(replication_resource(credentials, "APP", tables).add_limit(max_time=600))
```

dlt stops the run at the item that reaches the limit and still loads it, so every run loads the
changes of at least one table. A batch yields its tables one after another and records the
progress of each before its rows, so a run stopped inside a batch keeps the tables it loaded,
and the next run loads the others first. Every run also waits a few seconds for the redo of the
last commits and for LogMiner to start, so a limit of minutes rather than seconds loads more per
run.

Do not use `add_limit` on the snapshot resources: a snapshot records the position of its whole
table, so a limited snapshot raises `SnapshotLimitException`. Do not limit a transformer that a
snapshot feeds either: dlt puts that limit on the snapshot, and it is not refused.

Schedule runs well within the archive log retention of the database: redo that Oracle deleted
before a run read it stops the pipeline with `RedoGapException`, see
[When replication stops](#when-replication-stops). A transaction that stays open for a long time
holds back the point where mining starts, and a warning names it.

### Configuration and secrets

`credentials`, `mining_credentials`, `schema_name` and `table_names` can come from the config and
secrets instead of arguments; arguments win. All functions read
`sources.oracle_replication.<replication_name>` first, then `sources.oracle_replication`.
`replication_name` (default `oracle_replication`) names the replication of a set of tables; pass
the same name to `init_replication`, `uninitialized_tables` and `replication_resource`.

```toml
# secrets.toml
[sources.oracle_replication]
credentials = "oracle+oracledb://cdc:<password>@host:1521/?service_name=PDB1"

# config.toml
[sources.oracle_replication]
schema_name = "APP"
table_names = ["ORDERS", "ITEMS"]
```

```py notype
missing = uninitialized_tables(pipeline)
if missing:
    pipeline.run(init_replication(table_names=missing, initial_snapshot=True))
pipeline.run(replication_resource())
```

As environment variables: `SOURCES__ORACLE_REPLICATION__CREDENTIALS`,
`SOURCES__ORACLE_REPLICATION__TABLE_NAMES='["ORDERS", "ITEMS"]'`. `table_names` is a list of
names or a single name, as an argument and in the config.

## Full code example

See `dlthub/sources/_core_source_templates/oracle_replication_pipeline.py`.

## Adding tables and new snapshots

Run `init_replication` with `initial_snapshot=True` for the new tables only, then replicate the
full list of tables. The script in [Setting up the pipeline](#setting-up-the-pipeline) does this by
itself: add the table to `tables` and it takes its snapshot on the next run.

A new snapshot of a replicated table works the same way: it replaces the rows of the table, also
removing rows deleted while the table was not replicated. The position must be newer than the
last replicated commit, else the snapshot raises `StalePositionException` before it changes the
destination; call `init_replication` again. A table left out of `table_names` for a run is no
longer replicated; added again, it needs a new snapshot, which `uninitialized_tables` returns.

### Snapshots in another pipeline

When the snapshots load in another pipeline, pass that pipeline as `snapshot_pipeline` to
`uninitialized_tables` and `replication_resource`. `uninitialized_tables` restores the state of
both pipelines from the destination; `replication_resource` reads the positions recorded in the
snapshot pipeline on every run, and the column types of its schema on the first run. If the local
state of the snapshot pipeline has no position, `replication_resource` raises
`SnapshotPipelineStateNotFoundException` instead of missing new snapshots.

```py notype
# both pipelines load to the same dataset
destination = dlt.destinations.duckdb("replicated.duckdb")
snapshot_pipeline = dlt.pipeline("oracle_snapshots", destination=destination, dataset_name="oracle")
pipeline = dlt.pipeline("oracle_changes", destination=destination, dataset_name="oracle")
missing = uninitialized_tables(pipeline, tables, snapshot_pipeline=snapshot_pipeline)
if missing:
    snapshot_pipeline.run(init_replication(credentials, "APP", missing, initial_snapshot=True))
pipeline.run(
    replication_resource(credentials, "APP", tables, snapshot_pipeline=snapshot_pipeline)
)
```

Snapshot resources and their raw items use Oracle names (`ORDERS`, `ID`); destination names follow
the naming convention, as in replication.

## Schema changes

### Data types

The snapshot and the replicated changes give the columns the same types:

| Oracle                                             | dlt                                               |
| -------------------------------------------------- | ------------------------------------------------- |
| `NUMBER(p)`, `NUMBER(p,0)` with p up to 18         | `bigint`                                          |
| other `NUMBER(p,s)`, `INTEGER`                     | `decimal(p,s)`; `INTEGER` is `decimal(38,0)`      |
| `NUMBER(p,s)` with a negative scale                | `decimal(p-s,0)`                                  |
| `NUMBER` without precision                         | `decimal` with the destination default, see below |
| `FLOAT(b)`, `BINARY_FLOAT`, `BINARY_DOUBLE`        | `double`                                          |
| `VARCHAR2`, `NVARCHAR2`, `CHAR`, `NCHAR`           | `text`                                            |
| `DATE`                                             | `timestamp` without time zone, in seconds         |
| `TIMESTAMP(n)`                                     | `timestamp` without time zone, up to microseconds |
| `TIMESTAMP WITH TIME ZONE`, `WITH LOCAL TIME ZONE` | `timestamp` with time zone, in UTC                |
| `INTERVAL YEAR TO MONTH`, `INTERVAL DAY TO SECOND` | `text`, as an ISO 8601 duration such as `P1Y2M`   |
| `RAW`                                              | `binary`                                          |
| `ROWID`                                            | `text`                                            |

Fractions of a second finer than microseconds are cut. A date or timestamp before year 1 raises
`ValueConversionException`; exclude such a column with `exclude_columns`. LOB (`CLOB`, `NCLOB`,
`BLOB`, `BFILE`), `LONG`, `LONG RAW`, JSON, object type and `UROWID` columns cannot be replicated
and must be excluded, see [Limitations](#limitations).

New tables and columns get no text length and no integer size, so later changes of the Oracle
columns fit. To keep them, pass `reflection_level="full_with_precision"` to both
`init_replication` and `replication_resource`.

`NUMBER` columns without precision get dlt's default `decimal` precision and scale (38, 9). The
`python` backend cuts values to 9 decimals, the `pyarrow` backend raises
`UnboundedDecimalException` before it loads anything. Set precision and scale in both
`init_replication` and `replication_resource`, before the initial load:

```py notype
columns = {"ORDERS": {"AMOUNT": {"data_type": "decimal", "precision": 38, "scale": 18}}}
pipeline.run(init_replication(credentials, "APP", tables, columns=columns, initial_snapshot=True))
pipeline.run(replication_resource(credentials, "APP", tables, columns=columns))
```

### DDL

Adding a column or widening a type continues when the changes made before the DDL were loaded;
otherwise the run raises `UndecodableChangeException` and the table needs a new snapshot: LogMiner
reads the changes with the current table definition, so it cannot decode changes written before
the DDL. Run the pipeline right before planned DDL. Dropping or renaming a replicated table
raises `UnsupportedDDLException`, and so does any DROP COLUMN, SET UNUSED or RENAME COLUMN on it,
also of an excluded column. Types already loaded are kept; a type that does not fit raises
`IncompatibleColumnTypeException` unless a `columns` hint sets it.

## Handling deletes

### Hard deletes

By default deleted rows are deleted in the destination.

### Soft deletes

With `hard_delete=False`, deleted rows stay with their last values and `_dlt_deleted_ts` set to
the commit time.

## When replication stops

If a run cannot load a change, it stops before this change and records nothing past it, so the
next run stops at the same place until you resolve it. Unlike Postgres replication slots, there is
nothing to advance in Oracle: the position lives in the pipeline state. A change that cannot be
loaded is resolved by fixing its cause, or by taking a new snapshot of its table, which replaces
the rows and moves the start of the table past the change. The error names the table, the SCN and
the transaction, and tells what to do:

| Error                             | Cause and fix                                                                                                                                        |
| --------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| `UndecodableChangeException`      | A change written before DDL on its table. Take a new snapshot of the table, see [DDL](#ddl)                                                          |
| `UnsupportedDDLException`         | A replicated table or column was dropped or renamed. Take a new snapshot of the table                                                                |
| `IncompatibleColumnTypeException` | A column type changed so values may not fit the destination column. Pass a `columns` hint or take a new snapshot                                     |
| `NullInNotNullColumnException`    | `NULL` in a NOT NULL destination column. Make the column nullable or pass a `columns` hint with `nullable: True`                                     |
| `NotNullColumnGoneException`      | A NOT NULL destination column is no longer replicated, see [Incremental loading](#incremental-loading)                                               |
| `ValueConversionException`        | A value dlt cannot load, for example a date before year 1. Exclude the column or pass a `columns` hint                                               |
| `UnsupportedOperationException`   | LogMiner cannot decode a change of the table. Exclude the column types it cannot read, or remove the table                                           |
| `RedoGapException`                | The redo from the mining start is gone. Take new snapshots of all replicated tables                                                                  |
| `IncompleteRedoException`         | An archived log of the mined range is missing. Make it readable again and rerun, or take new snapshots of all tables                                 |
| `PrerequisiteException`           | Supplemental logging or the mining connection changed since `init_replication` checked them. The message names the statement that fixes each problem |

Errors before any data loads:

| Error                                                      | Cause and fix                                                                                            |
| ---------------------------------------------------------- | -------------------------------------------------------------------------------------------------------- |
| `StartPositionRequiredException`                           | No snapshot or start position yet. Run the resources of `init_replication` first                         |
| `TableNotInitializedException`                             | A table in `table_names` has no position. Run `init_replication` for it, `uninitialized_tables` names it |
| `StalePositionException`                                   | A snapshot is older than the last replicated commit. Call `init_replication` again for its tables        |
| `SnapshotTooOldException`                                  | The undo for the snapshot is gone (`ORA-01555`) or the table changed (`ORA-01466`). Take it again        |
| `InitInReplicationRunException`                            | Snapshots and replication run in one `pipeline.run`. Run the snapshots first, on their own               |
| `SnapshotLimitException`                                   | A snapshot resource got `add_limit`. Remove the limit                                                    |
| `FailedJobsIgnoredException`, `SnapshotAutoAbortException` | Load settings that could lose rows, see [Initial load](#initial-load)                                    |

## Limitations

- LOB, LONG, XMLTYPE, JSON, object type and UROWID columns must be excluded with `exclude_columns`
  (`UROWID` would load as NULL); `ROWID` replicates as text. Tables with a `BOOLEAN` column cannot
  be replicated.
- Tables need a primary key. Changes always merge on it: there is no append mode and no operation
  filter.
- Updating the primary key of several rows in one statement is replicated correctly in heap
  tables; index-organized tables and partitioned tables with row movement can lose rows or leave a
  key in between, a warning is logged.
- `BINARY_DOUBLE` NaN loads as NULL with the `python` backend.
- TRUNCATE and partition maintenance are not replicated; rows removed by TRUNCATE or by dropping,
  truncating, exchanging, moving, splitting, merging or coalescing partitions stay in the
  destination, and a warning is logged.
- RAC, mining on a standby and Oracle before 19c are not supported.
