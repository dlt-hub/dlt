---
title: dbt runner reference
description: How a dbt job runs a dbt project on dltHub, the arguments of run.dbt, the configuration, intervals, refresh runs and retries, what dltHub shows for a dbt run, errors, and limitations
keywords: [dbt, dbt core, run.dbt, DbtJob, dlthub.dbt.run, dbt_job, configuration, microbatch, full refresh, retry, troubleshooting, row counts, lineage, limitations]
---
# dbt runner reference

:::note Private preview
Running dbt projects in jobs is in private preview. Tell us how it works for you at [support@dlthub.com](mailto:support@dlthub.com).
:::

This page describes how a dbt job runs a dbt project and what you can set. You declare a dbt job with `run.dbt`. To set up a project and run it in a job, see [Run dbt projects in jobs](run-dbt-projects.md). The examples use the jaffle shop project from that page, with the pipeline `jaffle_dbt` and the dataset `analytics`.

## How dbt runs in a job

- **Connection.** dbt connects with the pipeline's destination and credentials, from the active profile's configuration. The `profile` in `dbt_project.yml` and your `profiles.yml` aren't used.
- **Sources.** dbt reads each source from the schema the project names. Take the schema from `var('source_dataset_name')` to read the dataset you name in `source_dataset`. A fixed schema such as `raw` works too, but then dbt reads `raw` whatever dataset you pass. The source dataset must be on the pipeline's destination: the same DuckDB file, or the same Postgres host, port and database. Otherwise the run is refused before dbt starts.
- **Target schema.** The pipeline's dataset is dbt's target schema. Models without a custom schema are built there. To build models in other schemas, see [Build models in several schemas](run-dbt-projects.md#build-models-in-several-schemas).
- **Target name.** The dbt target doesn't come from your `profiles.yml`. It is named `analytics` by default, regardless of what your dataset is called, so a project that checks `target.name` for a name such as `'prod'` takes its other branch. To switch behavior per environment, set a dbt variable for each dltHub profile, see step 4 of [Bring your existing dbt project](run-dbt-projects.md#bring-your-existing-dbt-project).
- **Commands.** Every dbt run executes `dbt deps`, `dbt seed` and `dbt run`. The selection and `run_params` go to `dbt run`. `dbt seed` doesn't get them and loads every seed.
- **Extra tables.** dlt adds `_dlt_version` and `_dlt_loads` to the run's dataset. Set `store_schema = false` to skip them, see [Configuration](#configuration).
- **Variables.** Every run passes `source_dataset_name`, `destination_dataset_name` and `load_id` to the project. `load_id` identifies the run like the load id of a dlt load, see [Mark rows with the load id](run-dbt-projects.md#mark-rows-with-the-load-id).
- **Models' schema.** The dbt job stores the models' schema in the run's dataset, under the name `dbt_<project name>`, see [Read the models](run-dbt-projects.md#read-the-models).

## `run.dbt` arguments

`run.dbt` makes a job that runs a dbt project and reports each dbt run as a run of a pipeline. Call it in the deployment module, `__deployment__.py`, and store the job it returns in a variable, as in `jaffle_dbt = run.dbt(...)`. Or decorate a function with it, see [Run dbt in several steps](run-dbt-projects.md#run-dbt-in-several-steps).

- **The pipeline**, the first argument, is the pipeline the dbt runs are reported as. dbt runs on the pipeline's destination with its credentials, and the pipeline's dataset is dbt's target schema.
- **`project_name`**, the second argument, is the `name` in `dbt_project.yml`. A job run fails before dbt starts if the project in the folder has another name.
- **`project_location`** is the folder with `dbt_project.yml`. A relative path starts at the workspace folder. It must be a local folder: a git URL isn't supported yet. Without it, the job reads `project_dir` from the [configuration](#configuration).
- **`source_dataset`** is the name of the dataset your sources are in, on the pipeline's destination. It becomes the `source_dataset_name` variable. It's optional: without it, the variable is the pipeline's dataset. Give the name as it is on the destination, for example `raw_data`, not `raw-data`.
- **`select`** and **`exclude`** take one value or a list, and are passed to `dbt run` as `--select` and `--exclude`.
- **`selector`** is the name of a selector in `selectors.yml`, passed as `--selector`. It can't be combined with `select` or `exclude`.
- **`run_params`** is a list of other `dbt run` flags, for example `["--threads", "4"]`. It can hold `--select`, `--exclude` or `--selector` only when the argument of the same name isn't set.
- **`auto_full_refresh`** makes a refresh run of the job a dbt full refresh, see [Refresh runs](#refresh-runs). It's off by default.
- **`dbt_retry`** runs dbt again in the same job run when it fails, see [Retries](#retries).
- **`name`** is the job's name. By default, it's the name of the decorated function, or without a function the pipeline's name with `-` replaced by `_`.
- **`section`** is the job's configuration section. By default, it's the name of the module that declares the job.
- **`trigger`**, **`execute`**, **`retry`**, **`expose`**, **`require`**, **`access`**, **`interval`**, **`freshness`**, **`refresh_propagation`** and **`auto_refresh_pipeline_mode`** work as in `run.pipeline`, see [Deployments](../pipeline-operations/deployments.md) and [Triggers and scheduling](../pipeline-operations/triggers.md).

`run.dbt` raises `ValueError` for an empty `select` or `exclude`, for a selector set together with `select` or `exclude`, and for a flag in `run_params` that is also set as an argument.

A job declared without a function gets a generated description on dltHub, for example "Runs dbt project `jaffle_shop`, selecting `staging marts`." Describe a job with a function in the function's docstring.

## `DbtJob.run` arguments

The function of a dbt job gets an instance of the `DbtJob` class as its first argument. Each `dbt.run()` runs the project and is reported as a pipeline run of its own. Without arguments, it runs what the job declares.

- **`select`**, **`exclude`** and **`selector`**: when you pass any of them, they replace the job's whole selection.
- **`run_params`** replaces the job's `run_params`.
- **`interval`** is a `(start, end)` pair that replaces the job run's interval for this call, see [The interval of a dbt run](#the-interval-of-a-dbt-run).

`dbt.run()` returns an outcome with the trace of the reported run and the results of the dbt models. When the dbt run fails, also after its retries, it raises the error, see [Troubleshooting](#troubleshooting).

`dbt.full_refresh` is `True` in a refresh run of a job with `auto_full_refresh`. Set it to `False` to make the calls that follow normal dbt runs.

## Run dbt in a script

To run a dbt project outside a job, call `dlthub.dbt.run` in a script. To run dbt in a job, declare the job with `run.dbt` instead.

```py notype
import dlt
import dlthub.dbt

dbt_pipeline = dlt.pipeline("jaffle_dbt", destination="warehouse", dataset_name="analytics")

outcome = dlthub.dbt.run(
    dbt_pipeline,
    project_dir="dbt",
    source_dataset=dlt.dataset("warehouse", "raw"),
)
```

- **The pipeline**, the first argument, is the pipeline the dbt run is reported as. dbt runs on the pipeline's destination with its credentials, and the pipeline's dataset is dbt's target schema.
- **`project_dir`** is the folder with `dbt_project.yml`, the `project_location` of `run.dbt`. A relative path starts at the workspace folder. It must be a local folder.
- **`source_dataset`** is the dataset your sources are in. Here it's a dataset, such as `dlt.dataset("warehouse", "raw")`, not its name. Its name becomes the `source_dataset_name` variable. It's optional: without it, the variable is the pipeline's dataset.
- **`run_params`** takes the flags of `dbt run`, the selection included.
- **`interval`** is a `(start, end)` pair that [microbatch models](https://docs.getdbt.com/docs/build/incremental-microbatch) get as `--event-time-start` and `--event-time-end`.
- **`raise_on_error`** is on by default: a failed dbt run raises its error. With `raise_on_error=False`, the error is in the returned outcome instead, see [Troubleshooting](#troubleshooting).
- The settings in [Configuration](#configuration) can be passed as arguments too. Without an argument, they are read from `[dbt_job]`.

`dlthub.dbt.run` returns an outcome with the trace of the reported run, the results of the dbt models, and the error if the run failed.

## Configuration

A dbt job reads the settings you don't pass as arguments from the `[dbt_job]` section of your configuration. The pipeline's section, `[dbt_job.<pipeline_name>]`, wins over `[dbt_job]`. To change a setting for one profile only, put it in that profile's configuration file.

```toml
[dbt_job]
project_dir = "dbt"

[dbt_job.jaffle_dbt]
run_params = ["--select", "marts"]
count_rows = true
```

| Setting           | Default  | Description                                                                                                                                                                                                                           |
| ----------------- | -------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `project_dir`     | required | the folder with `dbt_project.yml`, relative to the workspace folder                                                                                                                                                                   |
| `run_params`      | none     | flags of `dbt run`, for example `["--select", "marts"]` or `["--full-refresh"]`                                                                                                                                                       |
| `output_datasets` | none     | the dataset to report the run for, see [Which dataset a run is reported for](#which-dataset-a-run-is-reported-for)                                                                                                                    |
| `count_rows`      | `false`  | count the rows of tables, [incremental models](https://docs.getdbt.com/docs/build/incremental-models) and materialized views that have no row count from the adapter. The count is the table size after the run, not the rows written |
| `count_views`     | `false`  | with `count_rows`, count the rows of views too. This executes each view                                                                                                                                                               |
| `send_schema`     | `true`   | read the columns of the models from the destination and report them as a dlt schema                                                                                                                                                   |
| `store_schema`    | `true`   | store that schema in the run's dataset. This adds the `_dlt_version` and `_dlt_loads` tables to the dataset                                                                                                                           |
| `send_artifacts`  | `true`   | keep dbt's `manifest.json` and `run_results.json` with the run on dltHub                                                                                                                                                              |

`run.dbt` takes `project_location`, the selection and `run_params` as arguments. The other settings of the table are set in `[dbt_job]`. A job that sets any of `select`, `exclude`, `selector` and `run_params`, or a `dbt.run()` call that passes any of them, doesn't read `run_params` from `[dbt_job]`: a `--threads` configured there isn't passed, so set it in the job's `run_params` too.

`source_dataset`, `interval` and `raise_on_error` exist only in Python. A `source_dataset` in `[dbt_job]` is ignored.

## The interval of a dbt run

A job run has an interval, `dlt.current.interval()`. A dbt job passes it to [microbatch models](https://docs.getdbt.com/docs/build/incremental-microbatch) as `--event-time-start` and `--event-time-end`, in every `dbt.run()` and in every retry. Other models ignore it.

- **dbt gets the interval** when it starts before it ends. That's every run of a job with a [schedule or `every` trigger](../pipeline-operations/triggers.md#scheduler-driven-intervals), also when you start the job by hand or another trigger of the job starts it.
- **dbt gets no interval** when the interval starts and ends at the same time. That's a run of a job that has only a follow-up trigger, unless you start it by hand with a start. dbt then builds the batches of its own clock, as `dbt run` does on your machine.

With an interval, dbt builds the batches of that interval and no others:

- The model's `lookback` doesn't apply: rows that arrive late for an earlier batch aren't picked up.
- The model's `begin` doesn't apply: the first scheduled job run builds its interval, not the history.
- Every batch the interval touches is built as a whole. With `batch_size: day`, an interval of one hour builds that day again.

A full refresh doesn't get the job run's interval, so dbt rebuilds a microbatch model from its `begin`. With the interval, dbt would drop the table and build that interval only. A full refresh is a refresh run of a job with `auto_full_refresh`, or `--full-refresh` in the `run_params` of the job or of the call.

:::caution
Don't set `--full-refresh` in the `run_params` of `[dbt_job]`, or `DBT_FULL_REFRESH` in the environment, for a job with a schedule. The job doesn't see them and passes the interval. dbt then drops the table of a microbatch model and builds that interval only.
:::

To set the interval yourself:

- `dbt.run(interval=(start, end))` replaces the job run's interval for that call, also in a full refresh. With equal bounds, dbt gets no interval. A start after the end raises `ValueError`.
- `--event-time-start` and `--event-time-end` in the `run_params` of the job or of the call replace the job run's interval too. Together with `interval`, they raise `ValueError`. In the `run_params` of `[dbt_job]` they have no effect on a run with an interval: the job run's interval wins.

A microbatch model with `full_refresh: false` isn't rebuilt by a full refresh. In a full refresh it gets no interval either, so it builds the batches of dbt's own clock and not the job run's interval. To build that interval, run the model in a call of its own: `dbt.run(select="daily_orders", interval=dlt.current.interval())`.

## Refresh runs

With `auto_full_refresh=True`, a [refresh run](../pipeline-operations/triggers.md#refresh-already-loaded-data) of the job is a dbt full refresh: dbt rebuilds the seeds and the incremental models, as `--full-refresh` does, and rebuilds microbatch models from their `begin`. Without it, a refresh run is a normal dbt run.

- **The first job run on dltHub can be a refresh run.** With `auto_full_refresh`, it then rebuilds the incremental models that dbt built before. On a warehouse that dbt already built, the models lose the rows that their sources no longer hold.
- **`refresh_propagation="always"`** makes every job run a refresh run, and so a full refresh.
- **Every `dbt.run()` of a refresh run is a full refresh** and loads all seeds again, whatever it selects. A function that builds a range in several calls, for example one `dbt.run(interval=...)` for each day, drops the table in each call and keeps the last interval only. Set `dbt.full_refresh = False` after the first call.
- **On Postgres, dbt drops a seed's table with the views that read it.** A view that an earlier `dbt.run()` of the function built is gone, and the call that reads it fails. A view the job doesn't select is gone until a run builds it again.

## Retries

`dbt_retry` runs dbt again in the same job run when a model fails, or when dbt fails before any model ran. It takes the same values as the job's `retry` argument: a number of retries from 0 to 10, or a [retry policy](../pipeline-operations/job-configuration.md#retries). Each attempt is reported as a pipeline run.

```py notype
jaffle_dbt = run.dbt(
    dbt_pipeline,
    "jaffle_shop",
    project_location="dbt",
    # run dbt up to 2 more times in the same job run when a model fails
    dbt_retry=2,
    # start up to 3 new job runs when dltHub or the job's connection fails
    retry=3,
)
```

With a retry policy, you also set the wait between the attempts:

```py notype
jaffle_dbt = run.dbt(
    dbt_pipeline,
    "jaffle_shop",
    project_location="dbt",
    dbt_retry={"max_retries": 2, "initial_delay": 60},
)
```

A retry repeats the whole selection, not only the failed models. A model that appends rows without a filter or a `unique_key` gets its rows again. Make such a model safe to run twice before you set `dbt_retry`.

dbt isn't run again after:

- an error in the arguments or the configuration, `DbtJobConfigurationError`
- an incremental model whose columns changed, `IncrementalSchemaOutOfSyncError`: the table isn't rebuilt, so the model would fail again
- a failed report, `DbtRunReportFailed`: dbt already built the models
- a failed batch of a microbatch model in a run without an interval: another run would build only the latest batches and succeed without the failed one. With an interval, and in a full refresh that rebuilds the model, dbt is run again.

A project that doesn't compile is retried, although it fails again.

To build batches that are missing after a failure, run the job with a start and an end around them, or rebuild the model with a full refresh.

`retry` is a different argument, as the first example shows: it starts a new job run after a failure of dltHub or a connection error of the job, not after a failed dbt run.

## What dltHub shows for a dbt run

dltHub shows each dbt run as a run of the pipeline you pass to `run.dbt`. Open the job run and select the run of that pipeline in its pipeline runs. The run's details show its status, start, end and duration, the destination and dataset, and the number of rows and tables. The tabs show the dbt run:

| Tab               | What it shows                                                                                    |
| ----------------- | ------------------------------------------------------------------------------------------------ |
| **Tables**        | one row for each model dbt built in the run's dataset, with the format `sql` and **Rows Loaded** |
| **Resources**     | the models of the run                                                                            |
| **Load Packages** | the run's load package                                                                           |
| **Trace**         | the extract, normalize and load steps of the run                                                 |

**Rows Loaded** is the number of rows the dbt adapter reports for a model. Adapters report it for tables and incremental models on Postgres and BigQuery. Views, and every model on DuckDB, show **Unknown**, never 0. When some models are unknown, the run's **Rows** show **≥ N**. To count the other models, set `count_rows`, see [Configuration](#configuration).

Where the lineage view is enabled, **Workspace Explorer** > **Data Lineage** shows the dbt run between the datasets: in the example, `jaffle_ingest` writes `raw`, and `jaffle_dbt` reads `raw` and writes `analytics`. The nodes are pipelines and datasets, not dbt models. The lineage view isn't enabled in every workspace yet.

### Which dataset a run is reported for

dltHub shows a dbt run against one dataset. Only the models in that dataset appear in **Tables**, with row counts, and as the output in the lineage. The dataset is picked in this order:

1. The dataset in `output_datasets`, if you set it.
2. The pipeline's dataset, if it holds a final model: a model that no other model of the run reads.
3. The dataset with the most final models.

Failed and skipped models count too, so a failed run is reported for the same dataset as a successful one. Models of installed dbt packages don't count.

Models in the other datasets still run, but they have no row count and don't appear in **Tables**. When other datasets also hold final models, the job logs a warning that names them. For an example, see [Build models in several schemas](run-dbt-projects.md#build-models-in-several-schemas).

## Troubleshooting

A failed dbt run is reported as a failed pipeline run first. Then the error is raised, so the job run fails too, and a job that follows on its success, such as `jaffle_dbt.success`, doesn't start. In a script, `dlthub.dbt.run` with `raise_on_error=False` returns the error in the outcome instead, see [Run dbt in a script](#run-dbt-in-a-script).

| What failed                                                                                        | What you see on dltHub                                 | Raised                            |
| -------------------------------------------------------------------------------------------------- | ------------------------------------------------------ | --------------------------------- |
| a model                                                                                            | a failed run with the failed models and dbt's messages | `DBTProcessingError`              |
| dbt before any model ran: `dbt deps`, `dbt seed`, a project that doesn't compile                   | a failed run with dbt's error                          | `DBTProcessingError`              |
| an incremental model with `on_schema_change: fail` whose columns changed                           | a failed run; the table isn't rebuilt                  | `IncrementalSchemaOutOfSyncError` |
| the arguments or the `[dbt_job]` configuration, or a project with another name than `project_name` | a failed run                                           | `DbtJobConfigurationError`        |
| the report, after dbt built the models                                                             | a failed run                                           | `DbtRunReportFailed`              |
| the dbt subprocess died                                                                            | a failed run                                           | `CalledProcessError`              |

`DBTProcessingError` and `IncrementalSchemaOutOfSyncError` come from `dlt.helpers.dbt.exceptions`. Catch their base class `DBTRunnerException` to handle both. The other exceptions come from `dlthub.dbt`, except `CalledProcessError`, which comes from `subprocess`. If the project folder is neither passed nor configured, the run raises before anything is reported.

To rebuild an incremental model whose columns changed, run it once with a full refresh: add `run_params=["--full-refresh"]` and `select="<model>"` to the job for one job run, then remove them again. Without a selection, every incremental model of the project is rebuilt. To let dbt handle new columns on every run, set `on_schema_change` on the model to `append_new_columns` or `sync_all_columns` instead.

### Tips

- **`dbt deps` fails with `ModuleNotFoundError: No module named 'dlt'`.** dbt runs in a subprocess that starts `python` from the active environment. Run the commands with `uv run` or in an activated virtual environment.
- **You don't see dbt's output.** It's hidden when the log level is `WARNING` or higher. Set `log_level="INFO"` in the `[runtime]` section to see it.
- **The deployment uploads `.venv/` or `__pycache__/`.** Without a `.gitignore` in the workspace folder, the deployment skips them by default. A `.gitignore` replaces these defaults, so list them in it too.
- **Dates shift on DuckDB.** DuckDB casts a `timestamptz` to a date in your machine's time zone. Convert to UTC first, for example `cast(timezone('UTC', ordered_at) as date)`.
- **Test arguments in dbt 1.10 and later.** dbt expects the arguments of a generic test, such as the `values` of `accepted_values`, under `arguments:`.
- **Other tools don't find the models on DuckDB.** When the run script sets the DuckDB file's path in code, `dlt.attach()`, the MCP tools and the dashboard don't use that path. Read the models with `dlt.dataset()` and the same destination object the run script uses, see [Read the models](run-dbt-projects.md#read-the-models).

## Limitations

- **`dbt run` only.** Seeds are loaded with `dbt seed` before the run. Declared `unique` and `not_null` tests become hints in the dlt schema. To block bad data, run [data quality checks](run-dbt-projects.md#block-bad-data-after-a-dbt-run) after the run.
- **No snapshots.** Snapshots aren't built, so the history of a type 2 slowly changing dimension (SCD) needs another way for now, for example an incremental model that appends the changed rows.
- **Microbatch models on one thread.** A microbatch model with three or more batches to build doesn't end when dbt runs on one thread, which is the default on DuckDB ([dbt issue #11420](https://github.com/dbt-labs/dbt/issues/11420), seen on dbt Core 1.9.10 to 1.10.23, not on 1.11.17). Pass `--threads` with more than one thread in `run_params`, or set `concurrent_batches: false` on the model.
- **A DuckDB file is local.** Jobs that run on different machines, such as deployed jobs, don't share it.
- **One dataset per run.** See [Which dataset a run is reported for](#which-dataset-a-run-is-reported-for).
- **One database.** Models that dbt builds in another database with `+database` are reported as if they were in the destination's database.
- **Quoted names in another case.** A schema or a model that dbt quotes in a case the destination doesn't fold to, like `"Marts"` on Postgres, is reported in lower case and isn't found on the destination. It has no columns in the schema, `count_rows` doesn't count it, and the job logs a warning.
- **Writable project folder.** dbt writes `target/`, `logs/` and `dbt_packages/` into the project folder. The run is reported from the files dbt writes to `target/`, so `--no-write-json` is refused.
