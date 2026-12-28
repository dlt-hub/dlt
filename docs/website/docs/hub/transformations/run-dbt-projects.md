---
title: Run dbt projects in jobs
description: Run an existing dbt Core project as a dltHub job right after the ingestion job, with the destination and credentials of a dlt pipeline, and see each dbt run next to your pipeline runs
keywords: [dbt, dbt core, transformations, jobs, follow-up trigger, profiles, lineage, row counts, run.dbt, dlthub.dbt.run, dbt select, microbatch, full refresh, ai harness, create-dbt-models, debug-dbt-run]
---
# Run dbt projects in jobs

:::note Private preview
Running dbt projects in jobs is in private preview. Tell us how it works for you at [support@dlthub.com](mailto:support@dlthub.com).
:::

This page shows you how to run a dbt Core project as a [job](../pipeline-operations/deployments.md#jobs-and-deployments) on dltHub, right after the job that loads the data the dbt project reads. It is written for dbt users, so it assumes that you know dbt and explains the few [dlt terms](#terms-on-this-page) you need.

A dbt job is a few lines of Python. Declare it with `run.dbt` in your [deployment module](../pipeline-operations/deployments.md#the-deployment-module), the file that lists the jobs of your workspace:

```py notype
jaffle_dbt = run.dbt(
    dbt_pipeline,                  # the dlt pipeline: where dbt connects and builds
    "jaffle_shop",                 # the name in dbt_project.yml
    project_location="dbt",        # the folder of the dbt project
    source_dataset="raw",          # the dataset the models read
    trigger=jaffle_ingest.success, # start after the ingestion job
)
```

`dbt_pipeline` and `jaffle_ingest` are defined in the same file, which [the example](#2-declare-the-dbt-job) shows in full. With this declaration, dltHub:

- **Starts dbt when the ingestion job succeeds.** You don't need a separate orchestrator to chain ingestion and dbt.
- **Runs your project without a `profiles.yml`.** dbt connects to the warehouse that `dbt_pipeline` points to. It uses the credentials you configured for that warehouse. The models go into the schema that the pipeline names.
- **Shows each dbt run next to your ingestion runs.** Every run comes with its status, the tables dbt built, and the lineage from the raw data to your models.

To try this with a sample project, start with [Run the example project](#run-the-example-project). If you already have a dbt project, go to [Bring your existing dbt project](#bring-your-existing-dbt-project). For every argument, setting and error, see the [dbt runner reference](dbt-runner-reference.md).

## Terms on this page

- **Workspace**: the folder with your code and configuration that you deploy to dltHub.
- **Destination**: the warehouse together with its credentials. It takes the place of the target in your `profiles.yml`.
- **Dataset**: a schema in your warehouse, like `raw` or `analytics`.
- **Pipeline**: a named connection to a destination and a dataset, created with `dlt.pipeline()`.
- **dlt schema**: dlt's record of the tables and columns in a dataset, not a database schema.
- **Profile**: a named set of configuration, such as `dev` on your machine and `prod` on dltHub. This is not the same as a dbt profile.
- **Job**: a piece of work that dltHub runs: on a schedule, after another job, or when you start it. You declare jobs in Python, in the deployment module.
- **Job run**: one execution of a job, on your machine or on dltHub.
- **dbt run**: one execution of dbt inside a job run. A job run has one dbt run, or more if you [retry](#retry-a-failed-dbt-run) or [run dbt in several steps](#run-dbt-in-several-steps).
- **Pipeline run**: one run of a dlt pipeline, which dltHub lists under the job run that started it. A dbt job reports each dbt run as a pipeline run of the job's pipeline.

## What's different from running dbt yourself

A dbt job doesn't run your project exactly as `dbt run` does on your machine. Here are the main differences:

- **Connection**: the pipeline's destination holds the connection. A dbt job ignores your `profiles.yml` and the `profile` in `dbt_project.yml`.
- **Target schema**: dbt's target schema is the pipeline's dataset.
- **Target name**: `target.name` doesn't come from your `profiles.yml`, so a project that checks it for a name such as `'prod'` needs a change. Step 4 of [Bring your existing dbt project](#bring-your-existing-dbt-project) shows what to check instead.
- **Commands**: every dbt run executes `dbt deps`, `dbt seed` and `dbt run`, and no other dbt command.
- **Tests**: `dbt test` doesn't run. To check the models, run [data quality checks](#block-bad-data-after-a-dbt-run) in the job.
- **Snapshots**: a dbt job builds no snapshots.
- **Seeds**: every dbt run loads every seed, whatever models you select.
- **Extra tables**: dlt adds two tables to the target schema, `_dlt_version` and `_dlt_loads`, to record each dbt run.

For the full list, see [How dbt runs in a job](dbt-runner-reference.md#how-dbt-runs-in-a-job) and [Limitations](dbt-runner-reference.md#limitations).

## Before you start

You need:

- A dltHub workspace connected to the dltHub platform, see [Installation](../getting-started/installation.md) and [Workspace setup](../pipeline-operations/workspace-setup.md).
- Python 3.10 to 3.13. The `dbt` extra doesn't install on Python 3.14 yet. On 3.14, run `uv python pin 3.13` in the workspace.
- A dbt Core project for dbt 1.9 or later, below 2. The example on this page comes with one.
- `dlthub` 0.34.1 or later with the `dbt` extra, which installs dbt Core.
- `dlt` 1.34.0 or later. `run.dbt` is a part of dlt, and installing `dlthub` doesn't upgrade dlt.
- The dbt adapter for each destination your project runs on, such as `dbt-duckdb`. The `dbt` extra doesn't include adapters.

The example runs on DuckDB on your machine and on Postgres on dltHub, and needs two adapters:

```sh
uv add "dlt>=1.34.0" "dlthub[dbt]>=0.34.1" dbt-duckdb dbt-postgres
```

`uv add` installs the packages and lists them in your workspace's `pyproject.toml`. A deployed job installs what `pyproject.toml` lists, that way dbt and the adapters are available on dltHub too.

## Run the example project

The example has two jobs: `jaffle_ingest` loads the jaffle shop data into the `raw` dataset, and `jaffle_dbt` builds the dbt models in the `analytics` dataset.

```text
jaffle_ingest (dlt pipeline)  ->  raw  ->  jaffle_dbt (dbt project)  ->  analytics
```

First you run both jobs on your machine, then you deploy them to dltHub. If your workspace already has an ingestion job and a dbt project, use your own names in the steps. Otherwise, open the block below and set up the example workspace first.

<details>

<summary>Set up the example workspace</summary>

The setup has three parts: the destination, the data, and the dbt project. After the setup and the four steps, the workspace looks like this:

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

**The destination.** Both jobs use one [named destination](../../general-usage/destination.md#use-named-destinations), `warehouse`. Each [profile](../pipeline-operations/profiles.md) decides what the name points to. In `.dlt/dev.config.toml`, make `warehouse` a local DuckDB database:

```toml
[destination.warehouse]
destination_type = "duckdb"
```

In `.dlt/prod.config.toml`, point `warehouse` at Postgres:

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

Jobs on your machine run with `dev` and share one DuckDB file, `.dlt/data/dev/warehouse.duckdb`. Deployed jobs run with `prod`, each in a separate container, so they can't share a DuckDB file and use the Postgres database instead. For more about profiles and secrets, see [Run on DuckDB locally and on a warehouse in production](../pipeline-operations/profiles.md#run-on-duckdb-locally-and-on-a-warehouse-in-production) and [Secrets management](../pipeline-operations/secrets-management.md).

**The data.** Add `jaffle_shop.py` with three small tables of raw data. The ingestion job loads them into the `raw` dataset:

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

**The dbt project.** Create the `dbt/` folder with a `dbt_project.yml`:

```yaml
name: jaffle_shop
version: "1.0"
config-version: 2
profile: jaffle_shop
model-paths: ["models"]

models:
  jaffle_shop:
    staging:
      +materialized: view
    marts:
      +materialized: table
```

Add one staging view for each raw table in `models/staging/`:

```sql
-- stg_customers.sql
select id as customer_id, first_name, last_name
from {{ source('raw', 'customers') }}

-- stg_orders.sql
select id as order_id, user_id as customer_id, order_date, status
from {{ source('raw', 'orders') }}

-- stg_payments.sql
select id as payment_id, order_id, payment_method, amount
from {{ source('raw', 'payments') }}
```

Add the two mart tables in `models/marts/`:

```sql
-- customers.sql
select c.customer_id, c.first_name, c.last_name, count(o.order_id) as number_of_orders
from {{ ref('stg_customers') }} c
left join {{ ref('stg_orders') }} o on o.customer_id = c.customer_id
group by 1, 2, 3

-- orders.sql
select o.order_id, o.customer_id, o.order_date, o.status, sum(p.amount) as amount
from {{ ref('stg_orders') }} o
left join {{ ref('stg_payments') }} p on p.order_id = o.order_id
group by 1, 2, 3, 4
```

You add `models/sources.yml` in step 1.

</details>

### 1. Put the dbt project into the workspace

Put the dbt project in a folder of the workspace, next to the [deployment module](../pipeline-operations/deployments.md#the-deployment-module). The example's project is in `dbt/`.

The project also has to know which schema holds the raw tables. Instead of a fixed name, take the schema from the `source_dataset_name` variable in `models/sources.yml`:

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

The dbt job sets `source_dataset_name` to the dataset you pass as `source_dataset`, so the raw dataset is named in one place, in Python. The default, `raw`, keeps the project working when you run dbt by hand with your own `profiles.yml`.

### 2. Declare the dbt job

Declare both jobs in the deployment module, `__deployment__.py`:

```py notype
"""Loads the jaffle shop data, then runs the dbt project on it."""

import dlt
from dlt.hub import run

from jaffle_shop import jaffle_shop

__all__ = ["jaffle_ingest", "jaffle_dbt"]

ingest_pipeline = dlt.pipeline("jaffle_ingest", destination="warehouse", dataset_name="raw")
dbt_pipeline = dlt.pipeline("jaffle_dbt", destination="warehouse", dataset_name="analytics")


@run.pipeline(ingest_pipeline)
def jaffle_ingest() -> None:
    print(ingest_pipeline.run(jaffle_shop()))


jaffle_dbt = run.dbt(
    dbt_pipeline,
    "jaffle_shop",
    project_location="dbt",
    source_dataset="raw",
    trigger=jaffle_ingest.success,
)
```

The file first creates one pipeline for each job, both on the `warehouse` destination: `ingest_pipeline` writes to the `raw` dataset and `dbt_pipeline` to `analytics`. `jaffle_ingest` is the ingestion job, a function that loads the raw data.

`jaffle_dbt` is the dbt job. The short form does not need a decorated function: assigning the job to a name and listing that name in `__all__` is enough. `run.dbt` takes these arguments:

- **`dbt_pipeline`**: the pipeline of the job. dbt connects to this pipeline's destination and builds the models in its dataset, `analytics`, and dltHub shows each dbt run as a run of this pipeline.
- **`"jaffle_shop"`**: the project's name, the `name` in `dbt_project.yml`. If the project in the folder has another name, the job run fails before dbt starts.
- **`project_location`**: the folder with `dbt_project.yml`, relative to the workspace folder.
- **`source_dataset`**: the name of the dataset the models read, `raw`, which must be on the pipeline's destination.
- **`trigger`**: a [follow-up trigger](../pipeline-operations/triggers.md#follow-up-triggers). `jaffle_dbt` starts when a `jaffle_ingest` job run succeeds.

The dbt job takes its name, `jaffle_dbt`, from the pipeline. For all arguments, see [`run.dbt` arguments](dbt-runner-reference.md#rundbt-arguments).

### 3. Run the jobs on your machine

Run the two jobs in order, because a local run starts only one job and not the follow-up job:

```cli
uv run dlthub local run jaffle_ingest
uv run dlthub local run jaffle_dbt
```

Use `uv run` or an activated virtual environment, otherwise [`dbt deps` fails with a `ModuleNotFoundError`](dbt-runner-reference.md#tips).

Both jobs run with the `dev` profile. dbt builds the models in the `analytics` schema of `.dlt/data/dev/warehouse.duckdb`. A dbt job that succeeds prints only a header:

```text
Starting jaffle_dbt (jaffle_dbt)  [local]
  job_ref:    jobs.__deployment__.jaffle_dbt
  trigger:    manual (jaffle_dbt)
  profile:    dev
  ...
```

To see dbt's output, with a line for each model, [set the log level to `INFO`](dbt-runner-reference.md#tips).

The `analytics` dataset now has:

- the tables `customers` and `orders`
- the views `stg_customers`, `stg_orders` and `stg_payments`
- the tables `_dlt_version` and `_dlt_loads`, where dlt records the run

To query the models, see [Read the models](#read-the-models).

### 4. Deploy the jobs and see the run

Before you deploy, keep dbt's working folders out of the deployment. dbt writes `target/`, `logs/` and `dbt_packages/` into the project folder, so add them to the `.gitignore` in the workspace folder:

```text
dbt/target/
dbt/logs/
dbt/dbt_packages/
```

`dlthub deploy` reads only this file, not a `.gitignore` in `dbt/`. If you create the file now, also list `.venv/` and `__pycache__/` in it, because a `.gitignore` [replaces the deployment's default exclusions](dbt-runner-reference.md#tips).

Then deploy the workspace and start the ingestion:

```cli
dlthub deploy
dlthub job trigger jaffle_ingest
```

`dlthub deploy` creates both jobs. Deployed jobs run with the `prod` profile, so both use Postgres. As soon as the `jaffle_ingest` job run succeeds, dltHub starts `jaffle_dbt`, and the list of job runs shows both:

```cli
dlthub job runs list
```

```text
Job name                        Run #  Status     Trigger                                        Profile    Started at    Ended at    Duration
----------------------------  -------  ---------  ---------------------------------------------  ---------  ------------  ----------  ----------
__deployment__.jaffle_dbt           1  completed  job.success:jobs.__deployment__.jaffle_ingest  prod       1m ago        1m ago      15s
__deployment__.jaffle_ingest        1  completed  pipeline_name:jaffle_ingest                    prod       1m ago        1m ago      13s
```

The **Trigger** column confirms that the success of `jaffle_ingest` started `jaffle_dbt`.

To open the latest `jaffle_dbt` job run in the web app, run:

```cli
dlthub job runs show jaffle_dbt
```

In the job run's list of pipeline runs, select the run of the `jaffle_dbt` pipeline. The **Tables** tab lists the models dbt built in `analytics`:

![Tables tab of a dbt run](https://storage.googleapis.com/dlt-blog-images/dbt_tables_on_patform.png)

For the other tabs, the row counts and the lineage view, see [What dltHub shows for a dbt run](dbt-runner-reference.md#what-dlthub-shows-for-a-dbt-run). For the other commands, see [Monitoring and debugging](../pipeline-operations/monitoring.md#inspect-runs).

## Common scenarios

The scenarios build on the example's `jaffle_dbt` job:

- [Bring your existing dbt project](#bring-your-existing-dbt-project)
- [Read the models](#read-the-models)
- [Run a part of the project](#run-a-part-of-the-project)
- [Run dbt in a chain of jobs](#run-dbt-in-a-chain-of-jobs)
- [Retry a failed dbt run](#retry-a-failed-dbt-run)
- [Run dbt in several steps](#run-dbt-in-several-steps)
- [Block bad data after a dbt run](#block-bad-data-after-a-dbt-run)
- [Build models in several schemas](#build-models-in-several-schemas)
- [Mark rows with the load id](#mark-rows-with-the-load-id)

### Bring your existing dbt project

To run a dbt project you already have:

1. Copy the project folder into the workspace, because `project_location` must be a local folder. A project that lives in a separate git repository can also be added as a git submodule.
2. Declare a job with `run.dbt`, as in [Declare the dbt job](#2-declare-the-dbt-job). Pass the `name` from your `dbt_project.yml` as the project name, and the folder as `project_location`.
3. Take the schema of each source from `var('source_dataset_name')`, as in [Put the dbt project into the workspace](#1-put-the-dbt-project-into-the-workspace). A source with a fixed schema, such as `schema: raw`, works too, but then dbt reads `raw` whatever you pass as `source_dataset`.
4. Replace checks of `target.name` with a dbt variable. Projects often switch behavior with a check such as `target.name == 'prod'`. A dbt job doesn't use your `profiles.yml`, and its target is named `analytics` by default, so that check is never true, not even on dltHub. Read a variable in the project instead:

   ```sql
   {% if var('is_production', false) %}
   ```

   Then set the variable for the `prod` profile in `.dlt/prod.config.toml`:

   ```toml
   [dbt_package_runner.package_additional_vars]
   is_production = true
   ```

   dlt passes the values under `package_additional_vars` to dbt as variables. The `dev` profile doesn't set `is_production`, so the default `false` applies on your machine.
5. Check the list in [What's different from running dbt yourself](#whats-different-from-running-dbt-yourself). In particular, a dbt job runs neither tests nor snapshots, so plan a replacement if your project relies on either.

### Read the models

After each dbt run, the dbt job records the tables and columns of the models as a dlt schema named `dbt_<project name>`. To read the models in Python, open the dataset with that schema, which is `dbt_jaffle_shop` for the example:

```py notype
models = dlt.dataset("warehouse", "analytics", schema="dbt_jaffle_shop")
print(models.row_counts().fetchall())
```

To trace each row back to a dbt run, see [Mark rows with the load id](#mark-rows-with-the-load-id).

### Run a part of the project

To run a part of the project, pass dbt's [node selection](https://docs.getdbt.com/reference/node-selection/syntax) to `run.dbt`. Without a selection, the job runs every model.

```py notype
jaffle_dbt = run.dbt(
    dbt_pipeline,
    "jaffle_shop",
    project_location="dbt",
    source_dataset="raw",
    select=["staging", "marts"],
    exclude="stg_payments",
    trigger=jaffle_ingest.success,
)
```

| Argument     | Accepts                                             | Passed to the `dbt run` command as |
| ------------ | --------------------------------------------------- | ---------------------------------- |
| `select`     | one value or a list                                 | `--select`                         |
| `exclude`    | one value or a list                                 | `--exclude`                        |
| `selector`   | the name of a selector in your `selectors.yml`      | `--selector`                       |
| `run_params` | a list of other flags, such as `["--threads", "4"]` | as they are                        |

You can't combine `selector` with `select` or `exclude`.

To run several parts of one project as separate jobs, declare one job for each part, each with a separate pipeline. Every part then has a separate name and separate runs on dltHub.

:::note
You can also set `run_params` in the [`[dbt_job]` section of your configuration](dbt-runner-reference.md#configuration). A job that sets any of these four arguments ignores `run_params` from the configuration.
:::

### Run dbt in a chain of jobs

The example starts dbt with a follow-up trigger. That is enough for a project of table and view models, which dbt rebuilds in full on every run. A project with [incremental](https://docs.getdbt.com/docs/build/incremental-models) or [microbatch](https://docs.getdbt.com/docs/build/incremental-microbatch) models needs more: each job run has to know which time interval to process, and when to rebuild the models from scratch. A follow-up job gets neither. A job on a schedule gets both, so for such a project, make the dbt job a step in a [chain of jobs](run-in-jobs.md).

In a chain, every job runs on the same schedule, and each job waits until the job before it has loaded the data of the interval. This wait is a freshness check. To make the dbt job a step of a chain, give both jobs the same schedule and the same interval start, and add a freshness check on the ingestion job to the dbt job:

```py notype
# every job of the chain has the same schedule
HOURLY = "0 * * * *"
# start of the first interval of every job
EPOCH = "2026-11-01T00:00:00+00:00"


@run.pipeline(ingest_pipeline, trigger=run.trigger.schedule(HOURLY), interval={"start": EPOCH})
def jaffle_ingest() -> None:
    print(ingest_pipeline.run(jaffle_shop()))


jaffle_dbt = run.dbt(
    dbt_pipeline,
    "jaffle_shop",
    project_location="dbt",
    source_dataset="raw",
    trigger=run.trigger.schedule(HOURLY),
    interval={"start": EPOCH},
    freshness=[jaffle_ingest.is_fresh],
)
```

[Connect the jobs with freshness checks](run-in-jobs.md#connect-the-jobs-with-freshness-checks) explains how the scheduler uses the schedule, the interval and the freshness check. One chain can mix dbt jobs and jobs with `@dlt.hub.transformation` functions.

The dbt job now does two things in each job run:

- **Passes the job run's interval to dbt.** Microbatch models build the batches of that interval and no others, while other models ignore it. There's nothing to pass yourself.
- **Holds back the downstream jobs when dbt fails.** A failed dbt run fails the job run, and the rest of the chain waits.

Be aware that a microbatch model's `lookback` and `begin` don't apply to a dbt run with an interval. [The interval of a dbt run](dbt-runner-reference.md#the-interval-of-a-dbt-run) lists this and the other rules.

#### Rebuild the models on a refresh

A [refresh run](../pipeline-operations/triggers.md#refresh-already-loaded-data) asks a job to drop its data and build it again, for example when you run the job with `--refresh`. A dbt job ignores the request by default, and its refresh run is a normal dbt run. Add `auto_full_refresh=True` to the declaration to turn a refresh run into a dbt full refresh, in which dbt rebuilds the seeds and the incremental models and builds each microbatch model again from its `begin`.

:::caution
The first job run on dltHub can be a refresh run. With `auto_full_refresh`, it then rebuilds the incremental models that dbt built before, and the rebuilt models lose every row that the sources no longer hold. Read [Refresh runs](dbt-runner-reference.md#refresh-runs) before you turn the option on for a warehouse that dbt already built.
:::

To continue a project from the data that another orchestrator built, see [Migrate a chain of jobs with existing data](run-in-jobs.md#migrate-a-chain-of-jobs-with-existing-data).

### Retry a failed dbt run

To run dbt again after a failure, set `dbt_retry` to a number of retries or a retry policy:

```py notype
jaffle_dbt = run.dbt(
    dbt_pipeline,
    "jaffle_shop",
    project_location="dbt",
    source_dataset="raw",
    dbt_retry=2,
    trigger=jaffle_ingest.success,
)
```

dbt runs again in the same job run, and dltHub shows each attempt as a pipeline run.

:::caution
A retry repeats the whole selection, not only the failed models, so a model that appends rows without a filter or a `unique_key` ends up with those rows twice. Make such a model safe to run twice before you set `dbt_retry`.
:::

Don't confuse `dbt_retry` with `retry`, which starts a new job run after a failure of dltHub or a connection error of the job, not after a failed dbt run. For the failures that `dbt_retry` doesn't retry, see [Retries](dbt-runner-reference.md#retries).

### Run dbt in several steps

Use a function when one job has to run dbt more than once or run other code around dbt, for example to build the staging models first and the marts second. Decorate the function with `run.dbt`. It receives the dbt project as its first argument, a `DbtJob`:

```py notype
from dlthub.dbt import DbtJob


@run.dbt(
    dbt_pipeline,
    "jaffle_shop",
    project_location="dbt",
    source_dataset="raw",
    trigger=jaffle_ingest.success,
)
def jaffle_dbt(dbt: DbtJob) -> None:
    dbt.run(select="staging")
    dbt.run(select="marts")
```

Each `dbt.run()` call is one dbt run and appears on dltHub as a separate pipeline run, so a job run of this job shows two runs of the `jaffle_dbt` pipeline. If a call fails, the function stops and the job run fails.

What a `dbt.run()` call runs depends on the arguments:

- **No arguments**: the call runs what the job declares.
- **`select`, `exclude` or `selector`**: the call replaces the job's whole selection.
- **`run_params`**: the call replaces the job's `run_params`.

The job takes its name from the function. Like any job function, it can also take `run_context` and values from your configuration. For all arguments of `dbt.run()`, see [`DbtJob.run` arguments](dbt-runner-reference.md#dbtjobrun-arguments).

`run.dbt` covers most jobs. If you write a job yourself with `run.pipeline`, call `dlthub.dbt.run` in it, as described in [`dlthub.dbt.run` arguments](dbt-runner-reference.md#dlthubdbtrun-arguments).

### Block bad data after a dbt run

A dbt job doesn't run `dbt test`. To keep bad data away from the downstream jobs, run [data quality checks](../data-quality/index.md) in the job's function, after `dbt.run()`:

```py notype
from dlt.hub import data_quality as dq
from dlthub.dbt import DbtJob


@run.dbt(dbt_pipeline, "jaffle_shop", project_location="dbt", source_dataset="raw")
def jaffle_dbt(dbt: DbtJob) -> None:
    dbt.run()
    models = dlt.dataset("warehouse", "analytics", schema="dbt_jaffle_shop")
    print(
        dq.run(
            models,
            checks={"orders": [dq.checks.is_primary_key("order_id")]},
            raise_on_failed_checks=True,
        )
    )
```

A failed check fails the job run after dltHub has recorded the dbt run, and the downstream jobs don't start.

Pass `dq.run` the dataset with the schema `dbt_<project name>`, as in [Read the models](#read-the-models), not the pipeline. A dbt job's pipeline has no dlt schema: from the second job run on, `dq.run` on the pipeline finds no tables and fails the job.

### Build models in several schemas

dltHub shows a dbt run against one dataset. Only the models in that dataset appear in **Tables** and have row counts, although dbt builds all models. This matters when your project builds models in more than one schema, with `+schema` or a custom `generate_schema_name` macro: set `output_datasets` to choose the dataset that dltHub shows.

For example, put the example's marts into a separate schema in `dbt_project.yml`:

```yaml
models:
  jaffle_shop:
    staging:
      +materialized: view
    marts:
      +materialized: table
      +schema: marts
```

dbt builds the marts in `analytics_marts` and keeps the staging views in `analytics`. To show the dbt run for the marts, name `analytics_marts` in your configuration:

```toml
[dbt_job.jaffle_dbt]
output_datasets = ["analytics_marts"]
```

Use the name of the schema dbt created, `analytics_marts`, not the `+schema` value `marts`. `output_datasets` takes one dataset at most.

Without `output_datasets`, the dbt job picks the dataset, and in this example it would also pick `analytics_marts`, because the marts are the project's final models. For the rules, see [Which dataset a run is reported for](dbt-runner-reference.md#which-dataset-a-run-is-reported-for).

### Mark rows with the load id

To join the rows of your models to the dbt run that wrote them, add a `_dlt_load_id` column to the models. dlt adds the same column to the rows it loads.

1. Add the `dlt_load_id()` macro to the project. Copy the macro from [Load id of the data produced by dbt](../../dlt-ecosystem/transformations/dbt/dbt.md#load-id-of-the-data-produced-by-dbt).
2. Select the macro as `_dlt_load_id` in every model:

   ```sql
   select
       order_id,
       customer_id,
       {{ dlt_load_id() }} as _dlt_load_id
   from {{ ref('stg_orders') }}
   ```

The dbt job creates one load id for each dbt run and passes it to dbt as the `load_id` variable. When the dbt run succeeds, the job also writes the load id to `_dlt_loads`, so the rows of your models join to `_dlt_loads` like rows that dlt loads.

## Next steps

- [dbt runner reference](dbt-runner-reference.md): the arguments of `run.dbt`, the configuration, how intervals, refresh runs and retries work, what dltHub shows for a dbt run, errors, and limitations.
- [Triggers and scheduling](../pipeline-operations/triggers.md): run the ingestion on a schedule, and chain more jobs after the dbt job.
- [Run transformations in jobs](run-in-jobs.md): transform data in Python and SQL with dlt, with intervals and freshness checks.
- [Explore and transform your data](explore-and-transform.md): if you don't have a dbt project yet, let the dltHub AI Harness design a data model and write the dbt project.
- [dbt model generator](dbt-transformations.md): generate a dbt project from the schema of a dlt pipeline.
- [Transform data with dbt](../../dlt-ecosystem/transformations/dbt/dbt.md): the dbt runner of open source dlt, which the dbt job builds on.
