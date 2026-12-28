---
title: dbt runner reference
description: How dlthub.dbt.run runs a dbt project in a dltHub job, its arguments and settings, what dltHub shows for a dbt run, errors, and limitations
keywords: [dbt, dbt core, dlthub.dbt.run, dbt_job, configuration, troubleshooting, row counts, lineage, limitations]
---
# dbt runner reference

:::note Private preview
Running dbt projects in jobs is in private preview. Tell us how it works for you at [support@dlthub.com](mailto:support@dlthub.com).
:::

This page describes how `dlthub.dbt.run` runs a dbt project and what you can set. To set up a project and run it in a job, see [Run dbt projects in jobs](run-dbt-projects.md). The examples use the jaffle shop project from that page, with the pipeline `jaffle_dbt` and the dataset `analytics`.

## How dbt runs in a job

- **Connection.** dbt connects with the pipeline's destination and credentials, from the active profile's settings. The `profile` in `dbt_project.yml` and your `profiles.yml` aren't used.
- **Sources.** dbt reads each source from the schema the project names. Take the schema from `var('source_dataset_name')` to read the dataset you pass as `source_dataset`. A fixed schema such as `raw` works too, but then dbt reads `raw` whatever dataset you pass. The source dataset must be on the pipeline's destination: the same DuckDB file, or the same Postgres host, port and database. Otherwise the run is refused before dbt starts.
- **Target schema.** The pipeline's dataset is dbt's target schema. Models without a custom schema are built there. To build models in other schemas, see [Build models in several schemas](run-dbt-projects.md#build-models-in-several-schemas).
- **Target name.** The dbt target is always named `analytics`, whatever your dataset is called. A project that checks `target.name`, for example for `'prod'`, takes its other branch. Use a variable instead, see step 4 of [Bring your existing dbt project](run-dbt-projects.md#bring-your-existing-dbt-project).
- **Commands.** Every run executes `dbt deps`, `dbt seed` and `dbt run`. Pass `dbt run` flags in `run_params`. `dbt seed` doesn't get them and loads every seed.
- **Extra tables.** dlt adds `_dlt_version` and `_dlt_loads` to the run's dataset. Set `store_schema = false` to skip them, see [Configuration](#configuration).
- **Variables.** Every run passes `source_dataset_name`, `destination_dataset_name` and `load_id` to the project. `load_id` identifies the run like the load id of a dlt load, see [Mark rows with the load id](run-dbt-projects.md#mark-rows-with-the-load-id).
- **Models' schema.** `dlthub.dbt.run` stores the models' schema in the run's dataset, under the name `dbt_<project name>`, see [Read the models](run-dbt-projects.md#7-read-the-models).

## `dlthub.dbt.run` arguments

- **The pipeline**, the first argument, is the pipeline the dbt run is reported as. Pass the job's pipeline, so the dbt run shows up on that job. dbt runs on the pipeline's destination with its credentials, and the pipeline's dataset is dbt's target schema.
- **`project_dir`** is the folder with `dbt_project.yml`. A relative path starts at the workspace folder. It must be a local folder.
- **`source_dataset`** is the dataset your sources are in. Its name becomes the `source_dataset_name` variable. It's optional: without it, the variable is the pipeline's dataset.
- **`interval`** gives [microbatch models](https://docs.getdbt.com/docs/build/incremental-microbatch) the job run's interval, see [Run dbt in a chain of jobs](run-dbt-projects.md#run-dbt-in-a-chain-of-jobs).
- **`raise_on_error`** is on by default: a failed dbt run raises its error. With `raise_on_error=False`, the error is in the returned outcome instead, see [Troubleshooting](#troubleshooting).
- The settings in [Configuration](#configuration) can be passed as arguments too.

`dlthub.dbt.run` returns an outcome with the trace of the reported run, the results of the dbt models, and the error if the run failed.

## Configuration

`dlthub.dbt.run` reads the arguments you don't pass from the `[dbt_job]` section of your settings. The pipeline's section, `[dbt_job.<pipeline_name>]`, wins over `[dbt_job]`. To change a setting for one profile only, put it in that profile's settings file.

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

Three arguments exist only in Python: `source_dataset`, `interval` and `raise_on_error`. A `source_dataset` in `[dbt_job]` is ignored.

## What dltHub shows for a dbt run

A dbt run is a pipeline run of the pipeline you pass to `dlthub.dbt.run`. Open the job run and select the run of that pipeline in its pipeline runs. The run's details show its status, start, end and duration, the destination and dataset, and the number of rows and tables. The tabs show the dbt run:

| Tab               | What it shows                                                                                    |
| ----------------- | ------------------------------------------------------------------------------------------------ |
| **Tables**        | one row for each model dbt built in the run's dataset, with the format `sql` and **Rows Loaded** |
| **Resources**     | the models of the run                                                                            |
| **Load Packages** | the run's load package                                                                           |
| **Trace**         | the extract, normalize and load steps of the run                                                 |

**Rows Loaded** is the number of rows the dbt adapter reports for a model. Adapters report it for tables and incremental models on Postgres and BigQuery. Views, and every model on DuckDB, show **Unknown**, never 0. When some models are unknown, the run's **Rows** show **≥ N**. To count the other models, set `count_rows`, see [Configuration](#configuration).

Where the lineage view is enabled, **Workspace Explorer** > **Data Lineage** shows the dbt run between the datasets: in the example, `jaffle_ingest` writes `raw`, and `jaffle_dbt` reads `raw` and writes `analytics`. The nodes are pipelines and datasets, not dbt models. The lineage view isn't enabled in every workspace yet.

### Which dataset a run is reported for

dltHub shows a dbt run against one dataset. Only the models in that dataset appear in **Tables**, with row counts, and as the output in the lineage. `dlthub.dbt.run` picks the dataset in this order:

1. The dataset in `output_datasets`, if you set it.
2. The pipeline's dataset, if it holds a final model: a model that no other model of the run reads.
3. The dataset with the most final models.

Failed and skipped models count too, so a failed run is reported for the same dataset as a successful one. Models of installed dbt packages don't count.

Models in the other datasets still run, but they have no row count and don't appear in **Tables**. When other datasets also hold final models, the job logs a warning that names them. For an example, see [Build models in several schemas](run-dbt-projects.md#build-models-in-several-schemas).

## Troubleshooting

A failed dbt run is reported as a failed pipeline run first. Then `dlthub.dbt.run` raises the error, so the job run fails too, and a job that follows on its success, such as `jaffle_dbt.success`, doesn't start. With `raise_on_error=False`, the error is in the returned outcome instead.

| What failed                                                                      | What you see on dltHub                                 | Raised                            |
| -------------------------------------------------------------------------------- | ------------------------------------------------------ | --------------------------------- |
| a model                                                                          | a failed run with the failed models and dbt's messages | `DBTProcessingError`              |
| dbt before any model ran: `dbt deps`, `dbt seed`, a project that doesn't compile | a failed run with dbt's error                          | `DBTProcessingError`              |
| an incremental model with `on_schema_change: fail` whose columns changed         | a failed run; the table isn't rebuilt                  | `IncrementalSchemaOutOfSyncError` |
| the arguments or the `[dbt_job]` settings                                        | a failed run                                           | `DbtJobConfigurationError`        |
| the report, after dbt built the models                                           | a failed run                                           | `DbtRunReportFailed`              |
| the dbt subprocess died                                                          | a failed run                                           | `CalledProcessError`              |

`DBTProcessingError` and `IncrementalSchemaOutOfSyncError` come from `dlt.helpers.dbt.exceptions`. Catch their base class `DBTRunnerException` to handle both. The other exceptions come from `dlthub.dbt`, except `CalledProcessError`, which comes from `subprocess`. If `project_dir` is neither passed nor configured, `dlthub.dbt.run` raises before anything is reported.

To rebuild an incremental model whose columns changed, set `run_params = ["--full-refresh", "--select", "<model>"]` in `[dbt_job.<pipeline_name>]` for one job run, then remove it again. Without `--select`, every incremental model of the project is rebuilt. To let dbt handle new columns on every run, set `on_schema_change` on the model to `append_new_columns` or `sync_all_columns` instead.

### Tips

- **`dbt deps` fails with `ModuleNotFoundError: No module named 'dlt'`.** dbt runs in a subprocess that starts `python` from the active environment. Run the commands with `uv run` or in an activated virtual environment.
- **You don't see dbt's output.** It's hidden when the log level is `WARNING` or higher. Set `log_level="INFO"` in the `[runtime]` section to see it.
- **The deployment uploads `.venv/` or `__pycache__/`.** Without a `.gitignore` in the workspace folder, the deployment skips them by default. A `.gitignore` replaces these defaults, so list them in it too.
- **Dates shift on DuckDB.** DuckDB casts a `timestamptz` to a date in your machine's time zone. Convert to UTC first, for example `cast(timezone('UTC', ordered_at) as date)`.
- **Test arguments in dbt 1.10 and later.** dbt expects the arguments of a generic test, such as the `values` of `accepted_values`, under `arguments:`.
- **Other tools don't find the models on DuckDB.** When the run script sets the DuckDB file's path in code, `dlt.attach()`, the MCP tools and the dashboard don't use that path. Read the models with `dlt.dataset()` and the same destination object the run script uses, see [Read the models](run-dbt-projects.md#7-read-the-models).

## Limitations

- **`dbt run` only.** Seeds are loaded with `dbt seed` before the run. Declared `unique` and `not_null` tests become hints in the dlt schema. To block bad data, run [data quality checks](run-dbt-projects.md#block-bad-data-after-a-dbt-run) after the run.
- **No snapshots.** Snapshots aren't built, so the history of a type 2 slowly changing dimension (SCD) needs another way for now, for example an incremental model that appends the changed rows.
- **A DuckDB file is local.** Jobs that run on different machines, such as deployed jobs, don't share it.
- **One dataset per run.** See [Which dataset a run is reported for](#which-dataset-a-run-is-reported-for).
- **One database.** Models that dbt builds in another database with `+database` are reported as if they were in the destination's database.
- **Quoted names in another case.** A schema or a model that dbt quotes in a case the destination doesn't fold to, like `"Marts"` on Postgres, is reported in lower case and isn't found on the destination. It has no columns in the schema, `count_rows` doesn't count it, and the job logs a warning.
- **Writable project folder.** dbt writes `target/`, `logs/` and `dbt_packages/` into the project folder. The run is reported from the files dbt writes to `target/`, so `--no-write-json` is refused.
