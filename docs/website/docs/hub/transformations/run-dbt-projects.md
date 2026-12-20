---
title: Run dbt projects in jobs
description: Run an existing dbt Core project as a dltHub job right after the ingestion that feeds it, with the destination and credentials of a dlt pipeline, and see the dbt run next to your pipeline runs
keywords: [dbt, dbt core, transformations, jobs, follow-up trigger, profiles, lineage, row counts, dlthub.dbt.run, ai harness, create-dbt-models, debug-dbt-run]
---
# Run dbt projects in jobs

:::note Private preview
Running dbt projects in jobs is in private preview. Tell us how it works for you at [support@dlthub.com](mailto:support@dlthub.com).
:::

You can bring your dbt Core project to the dltHub platform and run it as a [job](../pipeline-operations/deployments.md#jobs-and-deployments), right after the job that loads its sources succeeds. You don't need an additional orchestrator to chain the two.

`dlthub.dbt.run` runs your project with the connection of a dlt pipeline and reports the dbt run to dltHub. The run shows up next to your ingestion runs, with its status, the tables that dbt built, and the lineage from the raw data to your models:

```text
jaffle_ingest (dlt pipeline)  ->  raw  ->  jaffle_dbt (dbt project)  ->  analytics
```

Your project runs under a few conventions:

- There is no `profiles.yml`. dbt connects with the destination and the credentials of the dlt pipeline.
- dbt builds the models in the dataset of the pipeline. It is the target schema of dbt.
- Every run executes `dbt deps`, `dbt seed` and `dbt run`.
- dlt adds two tables to that dataset, `_dlt_version` and `_dlt_loads`, to record the runs.

[Bring your existing dbt project](#bring-your-existing-dbt-project) lists all of them. If you don't have a dbt project yet, the dltHub AI Harness can write one for you, see [Explore and transform your data](explore-and-transform.md#create-dbt-models--build-the-model-as-a-dbt-project).

:::tip dlt terms for dbt users

- **Dataset**: a schema in your warehouse, like `raw` or `analytics`.
- **Destination**: the warehouse and its credentials. It takes the place of the target in your `profiles.yml`.
- **Pipeline**: a named connection to a destination and a dataset, created with `dlt.pipeline()`. dltHub shows a dbt run as a run of a pipeline.
- **Profile**: a set of dltHub settings, `dev` on your machine and `prod` on dltHub. It is not a dbt profile.
- **dlt schema**: the tables and columns that dlt records for a dataset. It is not a database schema.
:::

## Before you start

You need:

- A dltHub workspace connected to the dltHub platform, see [Installation](../getting-started/installation.md) and [Workspace setup](../pipeline-operations/workspace-setup.md).
- `dlthub` 0.33.1 or later.
- Python 3.10 to 3.13. The `dbt` extra does not install on Python 3.14 yet. With uv, run `uv python pin 3.13` in the workspace.
- A dbt Core project for dbt 1.9 or later, below 2.

Add dbt and the dbt adapters to the workspace:

```sh
uv add "dlthub[dbt]>=0.33.1" dbt-duckdb dbt-postgres
```

The `dbt` extra brings dbt Core. The adapters are not part of it: add the adapter of each destination that runs your project. This page runs on DuckDB on your machine and on Postgres on dltHub, so it adds `dbt-duckdb` and `dbt-postgres`. dbt runs in the Python environment of the job, and a deployed job installs what `pyproject.toml` lists.

## Run a dbt project after a load

This example has two jobs. `jaffle_ingest` loads the jaffle shop data into the dataset `raw`. `jaffle_dbt` builds the models of a dbt project in the dataset `analytics`.

### Put the dbt project into the workspace

The dbt project lives in the `dbt/` folder of the workspace, next to the [deployment module](../pipeline-operations/deployments.md#the-deployment-module):

```tree
jaffle_workspace/
├── .dlt/
│   ├── .workspace
│   ├── config.toml
│   ├── dev.config.toml
│   ├── prod.config.toml
│   └── prod.secrets.toml
├── dbt/
│   ├── dbt_project.yml
│   └── models/
│       ├── sources.yml
│       ├── staging/      # stg_customers.sql, stg_orders.sql, stg_payments.sql
│       └── marts/        # customers.sql, orders.sql
├── .gitignore
├── __deployment__.py
├── jaffle_shop.py
└── pyproject.toml
```

`dbt/` is a plain dbt project: staging views over the raw tables, and two mart tables. The models read the raw tables as a source:

```yaml
version: 2

sources:
  - name: raw
    schema: "{{ var('source_dataset_name', 'raw') }}"
    tables:
      - name: customers
      - name: orders
      - name: payments
```

The schema of the source comes from the `source_dataset_name` variable. `dlthub.dbt.run` sets it to the name of the dataset that you pass as `source_dataset`, so you name the raw dataset in one place, in Python. The default `raw` keeps the project working when you run dbt by hand with your own `profiles.yml`. A fixed `schema: raw` works too, but then dbt reads `raw` whatever dataset you pass.

### Configure the destination for each profile

Both jobs use one [named destination](../../general-usage/destination.md#use-named-destinations), `warehouse`. Each [profile](../pipeline-operations/profiles.md) says what the name means. In `.dlt/dev.config.toml`, make it a local DuckDB database:

```toml
[destination.warehouse]
destination_type = "duckdb"
```

In `.dlt/prod.config.toml`, point it at Postgres:

```toml
[destination.warehouse]
destination_type = "postgres"
```

The credentials of Postgres go in `.dlt/prod.secrets.toml`:

```toml
[destination.warehouse.credentials]
database = "dlt_data"
username = "loader"
password = "<password>"
host = "<host>"
port = 5432
```

On your machine, jobs run with the `dev` profile. Both jobs open the same DuckDB file, `.dlt/data/dev/warehouse.duckdb`, which is named after the destination.

Deployed jobs run with the `prod` profile. On dltHub each job runs in its own container, so the two jobs cannot share a DuckDB file. They share the Postgres database instead.

See [Run on DuckDB locally and on a warehouse in production](../pipeline-operations/profiles.md#run-on-duckdb-locally-and-on-a-warehouse-in-production) for more, and [Secrets management](../pipeline-operations/secrets-management.md) for how dltHub stores the secrets of `prod`.

### Declare the jobs

`jaffle_shop.py` holds a small dlt source with the raw data:

```py notype
from datetime import date

import dlt

CUSTOMERS = [{"id": 1, "first_name": "Michael", "last_name": "P."}]
ORDERS = [{"id": 1, "user_id": 1, "order_date": date(2026, 1, 1), "status": "completed"}]
PAYMENTS = [{"id": 1, "order_id": 1, "payment_method": "credit_card", "amount": 1000}]


@dlt.source
def jaffle_shop():
    return [
        dlt.resource(CUSTOMERS, name="customers", primary_key="id", write_disposition="replace"),
        dlt.resource(ORDERS, name="orders", primary_key="id", write_disposition="replace"),
        dlt.resource(PAYMENTS, name="payments", primary_key="id", write_disposition="replace"),
    ]
```

`__deployment__.py` declares the two jobs:

```py notype
"""Loads the jaffle shop data, then runs the dbt project on it."""

import dlt
from dlt.hub import run

import dlthub.dbt

from jaffle_shop import jaffle_shop

__all__ = ["jaffle_ingest", "jaffle_dbt"]

ingest_pipeline = dlt.pipeline("jaffle_ingest", destination="warehouse", dataset_name="raw")
dbt_pipeline = dlt.pipeline("jaffle_dbt", destination="warehouse", dataset_name="analytics")


@run.pipeline(ingest_pipeline)
def jaffle_ingest() -> None:
    print(ingest_pipeline.run(jaffle_shop()))


@run.pipeline(dbt_pipeline, trigger=jaffle_ingest.success)
def jaffle_dbt() -> None:
    outcome = dlthub.dbt.run(
        dbt_pipeline,
        project_dir="dbt",
        source_dataset=dlt.dataset("warehouse", "raw"),
    )
    print(outcome.trace)
```

Each job has a pipeline and a dataset of its own, as in [Run transformations in jobs](run-in-jobs.md). `jaffle_dbt` has a [follow-up trigger](../pipeline-operations/triggers.md#follow-up-triggers): it starts as soon as a job run of `jaffle_ingest` succeeds. `dlthub.dbt.run` gets three arguments:

- `dbt_pipeline` is the pipeline that the dbt run is reported as. Pass the pipeline of the job, so the dbt run shows up on that job. dbt runs on the destination of the pipeline with its credentials, and the dataset of the pipeline, `analytics`, is the target schema of dbt.
- `project_dir` is the folder with `dbt_project.yml`. A relative path starts at the workspace folder.
- `source_dataset` is the dataset that the sources are in. Its name becomes the `source_dataset_name` variable. It is optional: without it, the variable is the dataset of the pipeline.

`dlthub.dbt.run` returns an outcome with the trace of the reported run, the results of the dbt models, and the error when the run failed.

### Run the jobs on your machine

A local run starts one job and does not start its follow-up job, so you run the two jobs in order:

```cli
uv run dlthub local run jaffle_ingest
uv run dlthub local run jaffle_dbt
```

Run the commands with `uv run` or in an activated virtual environment. dbt runs in a subprocess that starts `python` from the active environment. Without one, `dbt deps` fails with `ModuleNotFoundError: No module named 'dlt'`.

Both jobs run with `dev`. `dlthub.dbt.run` runs `dbt deps`, `dbt seed` and `dbt run`, and dbt builds the models in the `analytics` schema of `.dlt/data/dev/warehouse.duckdb`. The job prints the trace of the run:

```text
Starting jaffle_dbt (jaffle_dbt)  [local]
  job_ref:    jobs.__deployment__.jaffle_dbt
  trigger:    manual (jaffle_dbt)
  profile:    dev
  ...
Run started at 2026-12-03 15:16:39.954975+00:00 and COMPLETED in 0.41 seconds with 3 steps.
Step extract COMPLETED in 0 seconds.
...
Step normalize COMPLETED in 0 seconds.
No data found to normalize
...
Step load COMPLETED in 0.41 seconds.
Pipeline jaffle_dbt load step finished in 0.10 seconds
1 load package(s) were loaded to destination warehouse and into dataset analytics
...
```

"No data found to normalize" is expected: dbt builds the models inside the destination, so there is no data for dlt to normalize. The `analytics` dataset now has the tables `customers` and `orders`, the views `stg_customers`, `stg_orders` and `stg_payments`, and the `_dlt_version` and `_dlt_loads` tables where dlt records the run.

### Deploy and trigger the jobs

dbt writes `target/`, `logs/` and `dbt_packages/` into the project folder. Add them to the `.gitignore` in the workspace folder, so that the deployment does not upload them:

```text
dbt/target/
dbt/logs/
dbt/dbt_packages/
```

`dlthub deploy` reads only this `.gitignore`, not one in `dbt/`. If the workspace has no `.gitignore` yet, list `.venv/` and `__pycache__/` in the new file too: without the file, the deployment skips them by default, and the file replaces these defaults.

Then deploy the workspace and start the ingestion:

```cli
dlthub deploy
dlthub job trigger jaffle_ingest
```

`dlthub deploy` creates both jobs. A deployment runs with `prod`, so both jobs use Postgres. When the job run of `jaffle_ingest` succeeds, dltHub starts `jaffle_dbt`. List the job runs to see both:

```cli
dlthub job runs list
```

```text
Job name                        Run #  Status     Trigger                                        Profile    Started at    Ended at    Duration
----------------------------  -------  ---------  ---------------------------------------------  ---------  ------------  ----------  ----------
__deployment__.jaffle_dbt           1  completed  job.success:jobs.__deployment__.jaffle_ingest  prod       1m ago        1m ago      15s
__deployment__.jaffle_ingest        1  completed  pipeline_name:jaffle_ingest                    prod       1m ago        1m ago      13s
```

The trigger of `jaffle_dbt` is the success of `jaffle_ingest`. Open the run page of the latest `jaffle_dbt` job run in the web app:

```cli
dlthub job runs show jaffle_dbt
```

See [Monitoring and debugging](../pipeline-operations/monitoring.md#inspect-runs) for the other commands.

## Read the models

`dlthub.dbt.run` stores the schema of the models in the dataset of the run, under the name `dbt_<project name>`. The project of this page is named `jaffle_shop` in `dbt_project.yml`, so you read its models like this:

```py notype
models = dlt.dataset("warehouse", "analytics", schema="dbt_jaffle_shop")
print(models.row_counts().fetchall())
```

To mark each row of a model with the run that wrote it, add the `dlt_load_id()` macro to the project and select `{{ dlt_load_id() }} as _dlt_load_id` in every model. `dlthub.dbt.run` creates one load id per run, passes it to dbt as the `load_id` variable, and writes it to `_dlt_loads` when the run succeeds. The rows of the models then join to `_dlt_loads` like rows that dlt loads. See [Load id of the data produced by dbt](../../dlt-ecosystem/transformations/dbt/dbt.md#load-id-of-the-data-produced-by-dbt) for the macro.

## Bring your existing dbt project

Copy your project folder into the workspace and set `project_dir` to it. `project_dir` must be a local folder: if your project lives in its own git repository, copy it in or add it as a git submodule. dbt then runs under these conventions:

- **Connection.** dbt connects with the destination and the credentials of the pipeline, from the settings of the active profile. The `profile` in `dbt_project.yml` and your `profiles.yml` are not used.
- **Sources.** dbt reads each source from the schema that the project names. Take the schema from `var('source_dataset_name')`, as in the example, to read the dataset that you pass as `source_dataset`. That dataset must be on the destination of the pipeline: the same DuckDB file, or the same Postgres host, port and database. Otherwise the run is refused before dbt starts.
- **Target schema.** The dataset of the pipeline is the target schema of dbt. Models without a custom schema are built there. To build models in other schemas, see [Models in several schemas](#models-in-several-schemas).
- **Target name.** The dbt target is always named `analytics`, whatever your dataset is called. A project that checks `target.name`, for example for `'prod'`, takes its other branch. Use a variable instead, see below.
- **Commands.** Every run executes `dbt deps`, `dbt seed` and `dbt run`. Pass flags of `dbt run` in `run_params`. `dbt seed` does not get them and loads every seed.
- **Extra tables.** dlt adds `_dlt_version` and `_dlt_loads` to the dataset of the run. Set `store_schema = false` to skip them, see [Configuration](#configuration).
- **Variables.** Every run passes `source_dataset_name`, `destination_dataset_name` and `load_id` to the project. `load_id` identifies the run like the load id of a dlt load, see [Load id of the data produced by dbt](../../dlt-ecosystem/transformations/dbt/dbt.md#load-id-of-the-data-produced-by-dbt).

To replace a check of `target.name`, give the project a variable for each profile. dlt's dbt runner passes the variables in `package_additional_vars` to `dbt seed` and `dbt run`. In `.dlt/prod.config.toml`:

```toml
[dbt_package_runner.package_additional_vars]
is_production = true
```

The project then reads `var('is_production', false)` where it compared `target.name` before. `dev` does not set the variable, so the default `false` applies on your machine.

## What you see on dltHub

A dbt run is a pipeline run of the pipeline that you pass to `dlthub.dbt.run`. Open the job run of `jaffle_dbt`, and select the run of the `jaffle_dbt` pipeline in its pipeline runs. The details of the run show its status, start, end and duration, the destination and dataset, and the number of rows and tables. The tabs show the dbt run:

| Tab               | What it shows                                                                                              |
| ----------------- | ---------------------------------------------------------------------------------------------------------- |
| **Tables**        | one row for each model that dbt built in the dataset of the run, with the format `sql` and **Rows Loaded** |
| **Resources**     | the models of the run                                                                                      |
| **Load Packages** | the load package of the run                                                                                |
| **Trace**         | the extract, normalize and load steps of the run                                                           |

![Tables tab of a dbt run](https://storage.googleapis.com/dlt-blog-images/dbt_tables_on_patform.png)

{/* TODO(runtime): "Unknown" and "≥ N" need the unknown row count change of the platform (runtime PR #2720) to ship */}

**Rows Loaded** is the number of rows that the dbt adapter reports for a model. Adapters report it for tables and incremental models on Postgres and BigQuery. Views, and every model on DuckDB, show **Unknown**, never 0. When some models are unknown, the **Rows** of the run show **≥ N**. To count the other models, set `count_rows`, see [Configuration](#configuration).

Where the lineage view is enabled, **Workspace Explorer** > **Data Lineage** shows the dbt run between the datasets: `jaffle_ingest` writes `raw`, and `jaffle_dbt` reads `raw` and writes `analytics`. The nodes are pipelines and datasets, not dbt models. The lineage view is not enabled in every workspace yet.

## Models in several schemas

A project can build models in more schemas than the target schema, with `+schema` or a custom `generate_schema_name` macro. dbt names these schemas as it always does, and `dlthub.dbt.run` uses the names as they are. For example, put the marts of the example into a schema of their own in `dbt_project.yml`:

```yaml
models:
  jaffle_shop:
    staging:
      +materialized: view
    marts:
      +materialized: table
      +schema: marts
```

The default `generate_schema_name` of dbt builds the marts in `analytics_marts` and keeps the staging views in `analytics`.

dltHub shows a dbt run against one dataset. Only the models in that dataset appear in **Tables**, with row counts, and as the output in the lineage. `dlthub.dbt.run` picks the dataset in this order:

1. The dataset in `output_datasets`, when you set it.
2. The dataset of the pipeline, when it holds a final model: a model that no other model of the run reads.
3. The dataset with the most final models.

In the example, the marts read the staging views, so `analytics` holds no final model, and the run is reported for `analytics_marts`. The trace of the run says so:

```text
1 load package(s) were loaded to destination warehouse and into dataset analytics_marts
```

Failed and skipped models count too, so a failed run is reported for the same dataset as a successful one. Models of installed dbt packages do not count.

Models in the other datasets still run, but they have no row count and do not appear in **Tables**. When other datasets also hold final models, the job logs a warning that names them. To pick the dataset yourself, use the name of the schema that dbt created, `analytics_marts`, not the `+schema` value `marts`:

```toml
[dbt_job.jaffle_dbt]
output_datasets = ["analytics_marts"]
```

`output_datasets` takes one dataset at most.

## Run dbt in a chain of jobs

The example on this page starts `jaffle_dbt` with a follow-up trigger, `trigger=jaffle_ingest.success`. A follow-up job is a single job, not a chain: it gets no interval to process and no refresh signal. It fits a project of table and view models that you never backfill.

For incremental or microbatch models, make the dbt job a step in a [chain of jobs](run-in-jobs.md). Each job of the chain runs on the same schedule and waits for the job before it with a freshness check. One chain can mix dbt jobs and jobs with `@dlt.hub.transformation` functions.

A dbt step is one dbt project, one pipeline, and one job. It reads the dataset of the step before it and passes the interval and the refresh of the job run on to `dlthub.dbt.run`:

```py notype
@run.pipeline(
    dbt_pipeline,
    trigger=run.trigger.schedule(HOURLY),
    interval={"start": EPOCH},
    freshness=[jaffle_ingest.is_fresh],
)
def jaffle_dbt(run_context: TJobRunContext) -> None:
    dlthub.dbt.run(
        dbt_pipeline,
        project_dir="dbt",
        source_dataset=ingest_pipeline.dataset(),
        interval=dlt.current.interval(),
        # dlthub.dbt.run does not read the refresh signal
        run_params=["--full-refresh"] if run_context["refresh"] else [],
    )
```

`HOURLY` and `EPOCH` are the schedule and the start of the chain, as in [Connect the jobs with freshness checks](run-in-jobs.md#connect-the-jobs-with-freshness-checks).

- `interval=dlt.current.interval()` goes to microbatch models as `--event-time-start` and `--event-time-end`. Other models ignore it.
- `--full-refresh` in a refresh run rebuilds the incremental and microbatch models. Table and view models are rebuilt in every run anyway.
- A dbt project that you migrate from another orchestrator can continue from the data that its models already hold, see [Migrate a chain of jobs with existing data](run-in-jobs.md#migrate-a-chain-of-jobs-with-existing-data).
- Keep `raise_on_error` on, which is the default: a failed dbt run fails the job run, and the jobs behind it wait.

### Block bad data after a dbt run

To keep bad data from the jobs behind a dbt job, run [data quality checks](../data-quality/index.md) in the job, after `dlthub.dbt.run`:

```py notype
from dlt.hub import data_quality as dq


def jaffle_dbt(run_context: TJobRunContext) -> None:
    dlthub.dbt.run(dbt_pipeline, project_dir="dbt", source_dataset=ingest_pipeline.dataset())
    models = dlt.dataset("warehouse", "analytics", schema="dbt_jaffle_shop")
    print(
        dq.run(
            models,
            checks={"orders": [dq.checks.is_primary_key("order_id")]},
            raise_on_failed_checks=True,
        )
    )
```

Pass `dq.run` the dataset with the schema that `dlthub.dbt.run` stored, `dbt_<project name>`, not the pipeline. The pipeline of a dbt job has no schema of its own: from the second job run on, `dq.run` on the pipeline finds no tables and fails the job.

## Configuration

`dlthub.dbt.run` reads the arguments that you do not pass from the `[dbt_job]` section of your settings. The section of the pipeline, `[dbt_job.<pipeline_name>]`, wins over `[dbt_job]`. Put a setting in the settings file of a profile to change it for that profile only.

```toml
[dbt_job]
project_dir = "dbt"

[dbt_job.jaffle_dbt]
run_params = ["--select", "marts"]
count_rows = true
```

| Setting           | Default  | Description                                                                                                                                                                  |
| ----------------- | -------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `project_dir`     | required | the folder with `dbt_project.yml`, relative to the workspace folder                                                                                                          |
| `run_params`      | none     | flags of `dbt run`, for example `["--select", "marts"]` or `["--full-refresh"]`                                                                                              |
| `output_datasets` | none     | the dataset to report the run for, see [Models in several schemas](#models-in-several-schemas)                                                                               |
| `count_rows`      | `false`  | count the rows of tables, incremental models and materialized views that have no row count from the adapter. The count is the table size after the run, not the rows written |
| `count_views`     | `false`  | with `count_rows`, count the rows of views too. This executes each view                                                                                                      |
| `send_schema`     | `true`   | read the columns of the models from the destination and report them as a dlt schema                                                                                          |
| `store_schema`    | `true`   | store that schema in the dataset of the run. This adds the `_dlt_version` and `_dlt_loads` tables to the dataset                                                             |
| `send_artifacts`  | `true`   | keep dbt's `manifest.json` and `run_results.json` with the run on dltHub                                                                                                     |

Three arguments exist only in Python: `source_dataset`, `interval`, see [Limitations](#limitations), and `raise_on_error`, see [Troubleshooting](#troubleshooting). A `source_dataset` in `[dbt_job]` is ignored.

## Troubleshooting

A failed dbt run is reported as a failed pipeline run first. Then `dlthub.dbt.run` raises the error, so the job run fails too, and a job that follows on `jaffle_dbt.success` does not start. With `raise_on_error=False`, the error is in the returned outcome instead.

| What failed                                                                       | What you see on dltHub                                 | Raised                            |
| --------------------------------------------------------------------------------- | ------------------------------------------------------ | --------------------------------- |
| a model                                                                           | a failed run with the failed models and dbt's messages | `DBTProcessingError`              |
| dbt before any model ran: `dbt deps`, `dbt seed`, a project that does not compile | a failed run with dbt's error                          | `DBTProcessingError`              |
| an incremental model with `on_schema_change: fail` whose columns changed          | a failed run; the table is not rebuilt                 | `IncrementalSchemaOutOfSyncError` |
| the arguments or the `[dbt_job]` settings                                         | a failed run                                           | `DbtJobConfigurationError`        |
| the report, after dbt built the models                                            | a failed run                                           | `DbtRunReportFailed`              |
| the dbt subprocess died                                                           | a failed run                                           | `CalledProcessError`              |

`DBTProcessingError` and `IncrementalSchemaOutOfSyncError` come from `dlt.helpers.dbt.exceptions`. Catch their base class `DBTRunnerException` to handle both. The other exceptions come from `dlthub.dbt`, except `CalledProcessError`, which comes from `subprocess`. If `project_dir` is neither passed nor configured, `dlthub.dbt.run` raises before anything is reported.

To rebuild an incremental model whose columns changed, set `run_params = ["--full-refresh", "--select", "<model>"]` in `[dbt_job.jaffle_dbt]` for one job run, then remove it again. Without `--select`, every incremental model of the project is rebuilt. To let dbt handle new columns on every run, set `on_schema_change` on the model to `append_new_columns` or `sync_all_columns` instead.

### Tips

- **Dates shift on DuckDB.** DuckDB casts a `timestamptz` to a date in the time zone of your machine. Convert to UTC first, for example `cast(timezone('UTC', ordered_at) as date)`.
- **Test arguments in dbt 1.10 and later.** dbt expects the arguments of a generic test, such as the `values` of `accepted_values`, under `arguments:`.
- **Other tools don't find the models on DuckDB.** When the run script sets the path of the DuckDB file in code, `dlt.attach()`, the MCP tools and the dashboard don't use that path. Read the models with `dlt.dataset()` and the same destination object that the run script uses, see [Read the models](#read-the-models).

## Limitations

- **`dbt run` only.** Seeds are loaded with `dbt seed` before the run. Declared `unique` and `not_null` tests become hints in the dlt schema. To block bad data, run [data quality checks](#block-bad-data-after-a-dbt-run) after the run.
- **No snapshots.** Snapshots aren't built, so the history of a type 2 slowly changing dimension (SCD) needs another way for now, for example an incremental model that appends the changed rows.
- **dbt's output is hidden** when the log level is `WARNING` or higher. Set `log_level="INFO"` in the `[runtime]` section to see it.
- **A DuckDB file is local.** Jobs that run on different machines, such as deployed jobs, don't share it.
- **One dataset per run.** See [Models in several schemas](#models-in-several-schemas).
- **One database.** Models that dbt builds in another database with `+database` are reported as if they were in the database of the destination.
- **Quoted names in another case.** A schema or a model that dbt quotes in a case that the destination does not fold to, like `"Marts"` on Postgres, is reported in lower case and is not found on the destination. It has no columns in the schema, `count_rows` does not count it, and the job logs a warning.
- **Microbatch models.** Pass `interval=dlt.current.interval()` to give microbatch models the interval of the job run as `--event-time-start` and `--event-time-end`. This is useful only in a job with a [scheduler interval](../pipeline-operations/triggers.md#scheduler-driven-intervals). See [Microbatch models and time intervals](../../dlt-ecosystem/transformations/dbt/dbt.md#microbatch-models-and-time-intervals).
- **Writable project folder.** dbt writes `target/`, `logs/` and `dbt_packages/` into the project folder. The run is reported from the files that dbt writes to `target/`, so `--no-write-json` is refused.

## Next steps

- [Triggers and scheduling](../pipeline-operations/triggers.md): run the ingestion on a schedule, and chain more jobs after the dbt job.
- [Run transformations in jobs](run-in-jobs.md): transform data in Python and SQL with dlt, with intervals and freshness checks.
- [Explore and transform your data](explore-and-transform.md): let the dltHub AI Harness design a data model and write the dbt project for it.
- [dbt model generator](dbt-transformations.md): generate a dbt project from the schema of a dlt pipeline.
- [Transform data with dbt](../../dlt-ecosystem/transformations/dbt/dbt.md): the dbt runner of open source dlt, which `dlthub.dbt.run` builds on.
