---
title: Run dbt projects in jobs
description: Run an existing dbt Core project as a dltHub job right after the ingestion that feeds it, with the destination and credentials of a dlt pipeline, and see the dbt run next to your pipeline runs
keywords: [dbt, dbt core, transformations, jobs, follow-up trigger, profiles, lineage, row counts, dlthub.dbt.run, ai harness, create-dbt-models, debug-dbt-run]
---
# Run dbt projects in jobs

:::note Private preview
Running dbt projects in jobs is in private preview. Tell us how it works for you at [support@dlthub.com](mailto:support@dlthub.com).
:::

You can bring your dbt Core project to the dltHub platform and run it as a [job](../pipeline-operations/deployments.md#jobs-and-deployments), right after the job that loads its sources succeeds. You don't need a separate orchestrator to chain the two.

`dlthub.dbt.run` runs your project with a dlt pipeline's connection, so you don't need a `profiles.yml`, and reports the dbt run to dltHub. The run shows up next to your ingestion runs, with its status, the tables dbt built, and the lineage from the raw data to your models:

```text
jaffle_ingest (dlt pipeline)  ->  raw  ->  jaffle_dbt (dbt project)  ->  analytics
```

This page first walks you through an example project, then shows how to bring your own project and run it in production. For the settings, what dltHub shows for a dbt run, and errors, see the [dbt runner reference](dbt-runner-reference.md). If you don't have a dbt project yet, the dltHub AI Harness can write one for you, see [Explore and transform your data](explore-and-transform.md#create-dbt-models--build-the-model-as-a-dbt-project).

:::tip dlt terms for dbt users

- **Dataset**: a schema in your warehouse, like `raw` or `analytics`.
- **Destination**: the warehouse and its credentials. It takes the place of the target in your `profiles.yml`.
- **Pipeline**: a named connection to a destination and a dataset, created with `dlt.pipeline()`. dltHub shows a dbt run as a run of a pipeline.
- **Profile**: a set of dltHub settings, `dev` on your machine and `prod` on dltHub. It isn't a dbt profile.
- **dlt schema**: the tables and columns that dlt records for a dataset. It isn't a database schema.
:::

## Before you start

You need:

- A dltHub workspace connected to the dltHub platform, see [Installation](../getting-started/installation.md) and [Workspace setup](../pipeline-operations/workspace-setup.md).
- Python 3.10 to 3.13. The `dbt` extra doesn't install on Python 3.14 yet. On 3.14, run `uv python pin 3.13` in the workspace.
- A dbt Core project for dbt 1.9 or later, below 2.
- `dlthub` 0.33.1 or later with the `dbt` extra, which brings dbt Core.
- The dbt adapter for each destination your project runs on, such as `dbt-duckdb`. The `dbt` extra doesn't include adapters.

This page runs on DuckDB on your machine and on Postgres on dltHub, so it adds two adapters:

```sh
uv add "dlthub[dbt]>=0.33.1" dbt-duckdb dbt-postgres
```

`uv add` installs the packages and lists them in your workspace's `pyproject.toml`. A deployed job installs what `pyproject.toml` lists, so dbt and the adapters are available on dltHub too.

## Run the example project

The example has two jobs: `jaffle_ingest` loads the jaffle shop data into the `raw` dataset, and `jaffle_dbt` builds the dbt project's models in the `analytics` dataset. You run both jobs on your machine first, then deploy them to dltHub. The walkthrough has seven steps:

1. [Put the dbt project into the workspace](#1-put-the-dbt-project-into-the-workspace)
2. [Configure the destination for each profile](#2-configure-the-destination-for-each-profile)
3. [Declare the jobs](#3-declare-the-jobs)
4. [Run the jobs on your machine](#4-run-the-jobs-on-your-machine)
5. [Deploy and trigger the jobs](#5-deploy-and-trigger-the-jobs)
6. [See the run on dltHub](#6-see-the-run-on-dlthub)
7. [Read the models](#7-read-the-models)

### 1. Put the dbt project into the workspace

Create a `dbt/` folder in the workspace, next to the [deployment module](../pipeline-operations/deployments.md#the-deployment-module), and put the dbt project in it:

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

The project is a plain dbt project with staging views over the raw tables and two mart tables. In `models/sources.yml`, take the schema of the raw tables from the `source_dataset_name` variable:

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

`dlthub.dbt.run` sets the variable to the name of the dataset you pass as `source_dataset`, so you name the raw dataset in one place, in Python. The default, `raw`, keeps the project working when you run dbt by hand with your own `profiles.yml`.

### 2. Configure the destination for each profile

Both jobs use one [named destination](../../general-usage/destination.md#use-named-destinations), `warehouse`, and each [profile](../pipeline-operations/profiles.md) decides what the name points to. In `.dlt/dev.config.toml`, make it a local DuckDB database:

```toml
[destination.warehouse]
destination_type = "duckdb"
```

In `.dlt/prod.config.toml`, point it at Postgres:

```toml
[destination.warehouse]
destination_type = "postgres"
```

Put the Postgres credentials in `.dlt/prod.secrets.toml`:

```toml
[destination.warehouse.credentials]
database = "dlt_data"
username = "loader"
password = "<password>"
host = "<host>"
port = 5432
```

On your machine, jobs run with the `dev` profile, and both jobs open the same DuckDB file, `.dlt/data/dev/warehouse.duckdb`, which is named after the destination. Deployed jobs run with the `prod` profile. On dltHub, each job runs in its own container, so the two jobs can't share a DuckDB file. They share the Postgres database instead.

See [Run on DuckDB locally and on a warehouse in production](../pipeline-operations/profiles.md#run-on-duckdb-locally-and-on-a-warehouse-in-production) for more, and [Secrets management](../pipeline-operations/secrets-management.md) for how dltHub stores the `prod` secrets.

### 3. Declare the jobs

Add a small dlt source with the raw data in `jaffle_shop.py`:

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

Declare the two jobs in `__deployment__.py`:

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

Each job has its own pipeline and dataset, as in [Run transformations in jobs](run-in-jobs.md). `jaffle_dbt` has a [follow-up trigger](../pipeline-operations/triggers.md#follow-up-triggers): it starts as soon as a `jaffle_ingest` job run succeeds.

`dlthub.dbt.run` runs the project in `dbt/` on the destination of `dbt_pipeline` and builds the models in the pipeline's dataset, `analytics`. The dbt run is reported as a run of `dbt_pipeline`, so it shows up on the `jaffle_dbt` job. The models read their sources from `raw`, the dataset passed as `source_dataset`. For all arguments, see [`dlthub.dbt.run` arguments](dbt-runner-reference.md#dlthubdbtrun-arguments).

### 4. Run the jobs on your machine

A local run starts one job but not its follow-up job, so run the two jobs in order:

```cli
uv run dlthub local run jaffle_ingest
uv run dlthub local run jaffle_dbt
```

Run the commands with `uv run` or in an activated virtual environment, otherwise `dbt deps` fails, see [Tips](dbt-runner-reference.md#tips).

Both jobs run with `dev`. `dlthub.dbt.run` runs `dbt deps`, `dbt seed` and `dbt run`, and dbt builds the models in the `analytics` schema of `.dlt/data/dev/warehouse.duckdb`. The job prints the run's trace:

```text
Starting jaffle_dbt (jaffle_dbt)  [local]
  profile:    dev
  ...
Run started at 2026-12-03 15:16:39.954975+00:00 and COMPLETED in 0.41 seconds with 3 steps.
...
No data found to normalize
...
1 load package(s) were loaded to destination warehouse and into dataset analytics
```

"No data found to normalize" is expected: dbt builds the models inside the destination, so there's no data for dlt to normalize. The `analytics` dataset now has the tables `customers` and `orders`, the views `stg_customers`, `stg_orders` and `stg_payments`, and the `_dlt_version` and `_dlt_loads` tables where dlt records the run.

### 5. Deploy and trigger the jobs

dbt writes `target/`, `logs/` and `dbt_packages/` into the project folder. Add them to the `.gitignore` in the workspace folder, so the deployment doesn't upload them:

```text
dbt/target/
dbt/logs/
dbt/dbt_packages/
```

`dlthub deploy` reads only this `.gitignore`, not one in `dbt/`. If you create the file now, list `.venv/` and `__pycache__/` in it too, see [Tips](dbt-runner-reference.md#tips).

Then deploy the workspace and start the ingestion:

```cli
dlthub deploy
dlthub job trigger jaffle_ingest
```

`dlthub deploy` creates both jobs. A deployment runs with `prod`, so both jobs use Postgres. When the `jaffle_ingest` job run succeeds, dltHub starts `jaffle_dbt`. List the job runs to see both:

```cli
dlthub job runs list
```

```text
Job name                        Run #  Status     Trigger                                        Profile    Started at    Ended at    Duration
----------------------------  -------  ---------  ---------------------------------------------  ---------  ------------  ----------  ----------
__deployment__.jaffle_dbt           1  completed  job.success:jobs.__deployment__.jaffle_ingest  prod       1m ago        1m ago      15s
__deployment__.jaffle_ingest        1  completed  pipeline_name:jaffle_ingest                    prod       1m ago        1m ago      13s
```

The trigger of `jaffle_dbt` is the success of `jaffle_ingest`. To open the latest `jaffle_dbt` job run in the web app, run:

```cli
dlthub job runs show jaffle_dbt
```

See [Monitoring and debugging](../pipeline-operations/monitoring.md#inspect-runs) for the other commands.

### 6. See the run on dltHub

A dbt run is a pipeline run of the pipeline you pass to `dlthub.dbt.run`. Open the `jaffle_dbt` job run and select the run of the `jaffle_dbt` pipeline in its pipeline runs. The **Tables** tab lists the models dbt built in `analytics`:

![Tables tab of a dbt run](https://storage.googleapis.com/dlt-blog-images/dbt_tables_on_patform.png)

For the other tabs, how dltHub counts the rows of a model, and the lineage view, see [What dltHub shows for a dbt run](dbt-runner-reference.md#what-dlthub-shows-for-a-dbt-run).

### 7. Read the models

`dlthub.dbt.run` stores the models' schema in the run's dataset, under the name `dbt_<project name>`. This page's project is named `jaffle_shop` in `dbt_project.yml`, so you read its models like this:

```py notype
models = dlt.dataset("warehouse", "analytics", schema="dbt_jaffle_shop")
print(models.row_counts().fetchall())
```

To trace each row back to the run that wrote it, see [Mark rows with the load id](#mark-rows-with-the-load-id).

## Common scenarios

Beyond the example, you can plug in a dbt project you already have, change how its models are built and reported, and get it ready for production. This section covers:

- [Bring your existing dbt project](#bring-your-existing-dbt-project)
- [Build models in several schemas](#build-models-in-several-schemas)
- [Mark rows with the load id](#mark-rows-with-the-load-id)
- [Run dbt in a chain of jobs](#run-dbt-in-a-chain-of-jobs)
- [Block bad data after a dbt run](#block-bad-data-after-a-dbt-run)

### Bring your existing dbt project

To run a dbt project you already have:

1. Copy the project folder into the workspace. `project_dir` must be a local folder: if your project lives in its own git repository, copy it in or add it as a git submodule.
2. Take the schema of each source from `var('source_dataset_name')`, as in [Put the dbt project into the workspace](#1-put-the-dbt-project-into-the-workspace).
3. Declare a job that calls `dlthub.dbt.run` with `project_dir` set to the folder, as in [Declare the jobs](#3-declare-the-jobs).
4. Check whether the project uses `target.name`. dbt projects often use it to behave differently per environment: it's the name of the target in your `profiles.yml`, such as `dev` or `prod`. In a job, the target is always named `analytics`, whatever your dataset is called, so a check for `'prod'` takes its other branch. Use a variable for each profile instead. dlt's dbt runner passes the variables in `package_additional_vars` to `dbt seed` and `dbt run`. In `.dlt/prod.config.toml`:

   ```toml
   [dbt_package_runner.package_additional_vars]
   is_production = true
   ```

   The project then reads `var('is_production', false)` where it compared `target.name` before. `dev` doesn't set the variable, so the default `false` applies on your machine.

dbt runs a little differently in a job than with your `profiles.yml`. For the details, see [How dbt runs in a job](dbt-runner-reference.md#how-dbt-runs-in-a-job).

### Build models in several schemas

A project can build models in more schemas than the target schema, with `+schema` or a custom `generate_schema_name` macro. dbt names these schemas as it always does, and `dlthub.dbt.run` uses the names as they are. For example, put the example's marts into a schema of their own in `dbt_project.yml`:

```yaml
models:
  jaffle_shop:
    staging:
      +materialized: view
    marts:
      +materialized: table
      +schema: marts
```

dbt's default `generate_schema_name` builds the marts in `analytics_marts` and keeps the staging views in `analytics`.

dltHub shows a dbt run against one dataset, see [Which dataset a run is reported for](dbt-runner-reference.md#which-dataset-a-run-is-reported-for). In the example, the marts read the staging views, so `analytics` holds no final model, and the run is reported for `analytics_marts`. The run's trace says so:

```text
1 load package(s) were loaded to destination warehouse and into dataset analytics_marts
```

Models in the other datasets still run, but they have no row count and don't appear in **Tables**. To pick the dataset yourself, set `output_datasets`. Use the name of the schema dbt created, `analytics_marts`, not the `+schema` value `marts`:

```toml
[dbt_job.jaffle_dbt]
output_datasets = ["analytics_marts"]
```

`output_datasets` takes one dataset at most.

### Mark rows with the load id

dlt marks the rows it loads with the load id of the run that wrote them. You can mark the rows of your dbt models the same way:

1. Add the `dlt_load_id()` macro to the project. You find it in [Load id of the data produced by dbt](../../dlt-ecosystem/transformations/dbt/dbt.md#load-id-of-the-data-produced-by-dbt).
2. Select it as `_dlt_load_id` in every model:

   ```sql
   select
       order_id,
       customer_id,
       {{ dlt_load_id() }} as _dlt_load_id
   from {{ ref('stg_orders') }}
   ```

`dlthub.dbt.run` creates one load id per run and passes it to dbt as the `load_id` variable. When the run succeeds, it writes the load id to `_dlt_loads`. The models' rows then join to `_dlt_loads` like rows that dlt loads.

### Run dbt in a chain of jobs

The example on this page starts `jaffle_dbt` with a follow-up trigger, `trigger=jaffle_ingest.success`. A follow-up job is a single job, not a chain: it gets no interval to process and no refresh signal. It fits a project of table and view models that you never backfill.

For [incremental](https://docs.getdbt.com/docs/build/incremental-models) or [microbatch](https://docs.getdbt.com/docs/build/incremental-microbatch) models, make the dbt job a step in a [chain of jobs](run-in-jobs.md). Each job of the chain runs on the same schedule and waits for the job before it with a freshness check. One chain can mix dbt jobs and jobs with `@dlt.hub.transformation` functions.

A dbt step is one dbt project, one pipeline, and one job. It reads the dataset of the step before it and passes the job run's interval and refresh on to `dlthub.dbt.run`:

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

`HOURLY` and `EPOCH` are the chain's schedule and start, as in [Connect the jobs with freshness checks](run-in-jobs.md#connect-the-jobs-with-freshness-checks).

- `interval=dlt.current.interval()` gives microbatch models the job run's interval as `--event-time-start` and `--event-time-end`. Other models ignore it. It's useful only in a job with a [scheduler interval](../pipeline-operations/triggers.md#scheduler-driven-intervals). See [Microbatch models and time intervals](../../dlt-ecosystem/transformations/dbt/dbt.md#microbatch-models-and-time-intervals).
- `--full-refresh` in a refresh run rebuilds the incremental and microbatch models. Table and view models are rebuilt in every run anyway.
- A dbt project that you migrate from another orchestrator can continue from the data that its models already hold, see [Migrate a chain of jobs with existing data](run-in-jobs.md#migrate-a-chain-of-jobs-with-existing-data).
- Keep `raise_on_error` on, which is the default: a failed dbt run fails the job run, and the jobs behind it wait.

### Block bad data after a dbt run

To keep bad data away from the jobs behind a dbt job, run [data quality checks](../data-quality/index.md) in the job, after `dlthub.dbt.run`:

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

Pass `dq.run` the dataset with the schema `dlthub.dbt.run` stored, `dbt_<project name>`, not the pipeline. A dbt job's pipeline has no schema of its own: from the second job run on, `dq.run` on the pipeline finds no tables and fails the job.

## Next steps

- [dbt runner reference](dbt-runner-reference.md): the arguments and settings of `dlthub.dbt.run`, what dltHub shows for a dbt run, errors, and limitations.
- [Triggers and scheduling](../pipeline-operations/triggers.md): run the ingestion on a schedule, and chain more jobs after the dbt job.
- [Run transformations in jobs](run-in-jobs.md): transform data in Python and SQL with dlt, with intervals and freshness checks.
- [Explore and transform your data](explore-and-transform.md): let the dltHub AI Harness design a data model and write the dbt project for it.
- [dbt model generator](dbt-transformations.md): generate a dbt project from the schema of a dlt pipeline.
- [Transform data with dbt](../../dlt-ecosystem/transformations/dbt/dbt.md): the dbt runner of open source dlt, which `dlthub.dbt.run` builds on.
