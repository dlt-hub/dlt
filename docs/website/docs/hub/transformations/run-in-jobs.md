---
title: Run transformations in jobs
description: Run an ingestion and its transformations as a chain of jobs with scheduler intervals, freshness checks, checks that stop the chain, refresh and backfill
keywords: [transformations, jobs, freshness, interval, incremental, refresh, backfill, schedule, github actions]
---
# Run transformations in jobs

A transformation is most useful when it runs by itself, right after the data that it reads arrived. On the dltHub platform you get this with a chain of [jobs](../pipeline-operations/deployments.md#jobs-and-deployments): one job loads the data, and one job runs each transformation. The scheduler gives every job run the interval that it must process, starts a transformation when the data before it is complete, holds it back when a check failed, and reloads the whole chain when you ask for a refresh.

This page builds such a chain for the costs of GitHub Actions. It has three jobs, and each one writes to a dataset of its own:

| Job                       | Reads                          | Writes                                                                                           |
| ------------------------- | ------------------------------ | ------------------------------------------------------------------------------------------------ |
| `load_github_actions`     | the GitHub REST API            | dataset `github_actions`: workflow runs, their jobs and steps, and a `runner_pricing` table      |
| `transform_actions_costs` | dataset `github_actions`       | dataset `github_actions_costs`: the table `costed_jobs` with the cost of every job               |
| `transform_daily_costs`   | dataset `github_actions_costs` | dataset `github_actions_reports`: the table `daily_costs` with one row per day and runner system |

A step of the chain can also be a dbt project, see [Run dbt in a chain of jobs](run-dbt-projects.md#run-dbt-in-a-chain-of-jobs).

## Select models when a step is a dbt project

If a step of the chain is a dbt project instead of a transformation, run only some of its models by passing dbt selection flags in `run_params` to `dlthub.dbt.run`:

```py notype
def transform_actions_costs() -> None:
    dlthub.dbt.run(
        costs_pipeline,
        project_dir="dbt",
        source_dataset=ingest_pipeline.dataset(),
        run_params=["--select", "marts"],
    )
```

`run_params` takes the flags of `dbt run`. `--select` and `--exclude` use the [model selection syntax of dbt](https://docs.getdbt.com/reference/node-selection/syntax), for example a folder (`marts`), a model name, or a model with its upstream models (`+model`). Models that the selection does not pick do not run in this job run. `dbt seed` does not get `run_params` and still loads every seed.

Combine the selection with the refresh of the job run when both apply:

```py notype
run_params=["--select", "marts"] + (["--full-refresh"] if run_context["refresh"] else [])
```

You can also set `run_params` in the `[dbt_job.<pipeline_name>]` section of your settings instead of passing it in code, see [Configuration](run-dbt-projects.md#configuration). For the dbt step itself, including its interval, freshness check and data quality checks, see [Run dbt in a chain of jobs](run-dbt-projects.md#run-dbt-in-a-chain-of-jobs).

## Give each step a pipeline and a dataset

You can keep raw data, facts and reports apart when each step of the chain has its own pipeline and its own dataset. Create the pipelines at the module level, so every job can use them:

```py notype
import dlt

ingest_pipeline = dlt.pipeline(
    "ingest_github_actions", destination="warehouse", dataset_name="github_actions"
)
costs_pipeline = dlt.pipeline(
    "transform_actions_costs", destination="warehouse", dataset_name="github_actions_costs"
)
daily_pipeline = dlt.pipeline(
    "transform_daily_costs", destination="warehouse", dataset_name="github_actions_reports"
)
```

Here all three pipelines use one named destination, `warehouse`. The three datasets are then at the same data location, and dlt runs each transformation as SQL inside the destination. A transformation reads the dataset of the pipeline before it: `costs_pipeline` runs a transformation on `ingest_pipeline.dataset()`.

## Make the transformations incremental

Every job of the chain processes one [scheduler interval](index.md#the-scheduler-interval) in each job run. You can let all incrementals of all jobs take that interval with one setting in `.dlt/config.toml`:

```toml
[jobs]
incremental_mode = "interval"
```

The first transformation computes the cost of each job from the duration of its steps and the price of its runner:

```py notype
from datetime import datetime
from typing import Any

import dlt


@dlt.hub.transformation(
    name="costed_jobs",
    write_disposition="append",
    primary_key="id",
    incremental=dlt.sources.incremental[datetime](
        "completed_at", range_start="closed", range_end="open"
    ),
)
def costed_jobs(dataset: dlt.Dataset) -> Any:
    yield dataset("""
    WITH step_time AS (
        SELECT _dlt_parent_id AS job_dlt_id, SUM(duration_sec) AS billable_sec
        FROM workflow_jobs__steps
        GROUP BY _dlt_parent_id
    )
    SELECT
        j.id, j.run_id, j.name, j.conclusion, j.started_at, j.completed_at, p.os,
        CAST(CEIL(st.billable_sec / 60.0) AS BIGINT) AS billed_minutes,
        CAST(CEIL(st.billable_sec / 60.0) AS BIGINT) * p.rate_per_minute AS estimated_cost
    FROM workflow_jobs AS j
    JOIN step_time AS st ON j._dlt_id = st.job_dlt_id
    JOIN workflow_jobs__labels AS l ON j._dlt_id = l._dlt_parent_id
    JOIN runner_pricing AS p ON l.value = p.label
    WHERE j.completed_at IS NOT NULL
    """)
```

Here the cursor is declared on the decorator, and dlt filters the result on `completed_at`. The range is closed at its start and open at its end, like the interval itself. Two intervals next to each other never share a row, so `append` does not write a job twice.

The second transformation rolls the costs up to days. Its result has a `day` column, and its input has the `completed_at` timestamp, so it [filters both](index.md#where-dlt-applies-the-filter):

```py notype
@dlt.hub.transformation(
    name="daily_costs",
    write_disposition="merge",
    primary_key=["day", "os"],
)
def daily_costs(
    dataset: dlt.Dataset,
    day: dlt.sources.incremental[datetime] = dlt.sources.incremental(
        "day", on_cursor_value_missing="exclude"
    ),
) -> Any:
    jobs = dataset.table("costed_jobs", incremental=day.with_cursor("completed_at")).to_ibis()
    yield jobs.group_by(day=jobs.completed_at.date(), os=jobs.os).aggregate(
        jobs=jobs.count(),
        billed_minutes=jobs.billed_minutes.sum(),
        estimated_cost=jobs.estimated_cost.sum(),
    )
```

Here `day.with_cursor("completed_at")` filters the `costed_jobs` table to the interval, and dlt filters the result on `day`. With `merge` and the primary key `day` and `os`, a day that is aggregated again replaces its rows.

## Connect the jobs with freshness checks

You can make a transformation wait for complete data with a [freshness check](../pipeline-operations/triggers.md#run-jobs-only-when-data-is-fresh) on the job before it. Give every job of the chain the same schedule and the same interval, and declare `freshness` on each transformation job:

```py notype
from dlt.hub import run
from dlt.hub.run import TJobRunContext

from ingestion import github_actions_source

# start of the range of every job: a refresh run starts here again
EPOCH = "2026-11-01T00:00:00+00:00"
# every job has the same schedule, so their intervals have the same bounds
HOURLY = "0 * * * *"


@run.pipeline(ingest_pipeline, trigger=run.trigger.schedule(HOURLY), interval={"start": EPOCH})
def load_github_actions(run_context: TJobRunContext) -> None:
    source = github_actions_source()
    # the pricing table lands in the ingestion dataset, where costed_jobs joins it
    source.resources.add(runner_pricing())
    print(ingest_pipeline.run(source))


@run.pipeline(
    costs_pipeline,
    trigger=run.trigger.schedule(HOURLY),
    interval={"start": EPOCH},
    freshness=[load_github_actions.is_fresh],
)
def transform_actions_costs() -> None:
    print(costs_pipeline.run(costed_jobs(ingest_pipeline.dataset())))


@run.pipeline(
    daily_pipeline,
    trigger=run.trigger.schedule(HOURLY),
    interval={"start": EPOCH},
    freshness=[transform_actions_costs.is_fresh],
)
def transform_daily_costs(rerun_lookback_days: int = 3) -> None:
    dlt.current.interval.apply_full_days().apply_lag("0 0 * * *", count=rerun_lookback_days)
    print(daily_pipeline.run(daily_costs(costs_pipeline.dataset())))
```

Here `github_actions_source` is a source that loads the workflow runs of a repository and their jobs with an incremental on `completed_at`. It takes its range from the interval like the transformations do. Each transformation job declares freshness on the job directly before it, so the rollup waits for the cost table and the cost table waits for the ingestion.

### When a job starts

A job is fresh when its latest job run completed and it processed all intervals that it is expected to process when all jobs run on time. The scheduler uses this in two places.

At every tick of the schedule, the scheduler starts the ingestion job. The transformation jobs have the same tick, but the job before them is not fresh at that moment, so their start is skipped and no job run is recorded. When the ingestion job completes its job run, it becomes fresh, and the scheduler starts `transform_actions_costs` at once. It does not wait for the next tick. When that job completes, the scheduler starts `transform_daily_costs`. A job that is paused, or that has no interval left to process, is not started.

When a job fails, it is not fresh, and the jobs after it do not run. Nothing is lost: the next job run of the failed job gets the failed interval again, together with the intervals that closed in the meantime. When it completes, each job after it gets one job run that covers the whole range that it missed. You fix the job that failed, and the rest of the chain catches up by itself. To keep a job running when a less essential job before it fails, [tolerate stale upstream data](../pipeline-operations/triggers.md#tolerate-stale-upstream-data).

The first job run of every job gets one interval from `interval.start` to the last tick. It is not a refresh: a [refresh](#backfill-the-chain) happens only when you ask for one.

### Widen the interval of an aggregation

A job with an hourly schedule gets an interval of one hour, but `daily_costs` must aggregate whole days. You can change the interval of a job run before the transformation uses it:

```py notype
dlt.current.interval.apply_full_days().apply_lag("0 0 * * *", count=rerun_lookback_days)
```

Here `apply_full_days()` moves the start and the end of the interval to day boundaries. `apply_lag()` then moves the start back by three ticks of a daily schedule, so the last three days are aggregated again in every job run. This picks up jobs that completed late.

## Stop the chain when a check fails

You can keep bad data away from the next step when you declare [data quality checks](../data-quality/index.md) on a transformation and run them inside the job, right after the pipeline run:

```py notype
from dlt.hub import data_quality as dq


@dq.with_checks(
    dq.checks.is_primary_key("id"),
    dq.checks.case("estimated_cost >= 0", name="cost_not_negative"),
)
@dlt.hub.transformation(
    name="costed_jobs",
    write_disposition="append",
    primary_key="id",
    incremental=dlt.sources.incremental[datetime](
        "completed_at", range_start="closed", range_end="open"
    ),
)
def costed_jobs(dataset: dlt.Dataset) -> Any:
    ...  # the query from above


def transform_actions_costs() -> None:
    print(costs_pipeline.run(costed_jobs(ingest_pipeline.dataset())))
    print(dq.run(costs_pipeline, raise_on_failed_checks=True))
```

Here `costed_jobs` gets two checks: `id` has no nulls and no duplicates, and no job has a negative cost. The checks are stored in the schema of `costs_pipeline`. `dq.run` finds them there, computes them on the `github_actions_costs` dataset and stores the results in it. When all checks pass, the job prints the report:

```text
Data quality results of 2 check(s) in dataset github_actions_costs, 0 failed
[pass] costed_jobs.cost_not_negative: 0 of 48 rows failed
[pass] costed_jobs.is_primary_key__id: 0 of 48 rows failed
```

With `raise_on_failed_checks=True`, `dq.run` raises `DataQualityChecksFailed` when a check fails, and this fails the job run of `transform_actions_costs`. The job is then not fresh, and `transform_daily_costs` does not start until a later job run of `transform_actions_costs` completes. The results of the checks are stored before the exception is raised. The rows that the failed job run loaded stay in the dataset as well: the check stops the chain, it does not roll the load back.

You can also pass a check at run time, for example one that belongs to this job only:

```py notype
dq.run(
    costs_pipeline,
    checks={
        "costed_jobs": [dq.checks.case("billed_minutes <= 360", name="job_within_time_limit")],
    },
    raise_on_failed_checks=True,
)
```

Here the check runs together with the two declared ones, and any of the three fails the job run. A check that you pass at run time is not stored in the schema.

## Reload the pipelines on a refresh

A refresh asks a job to load its data again from the start. By itself, the refresh signal only sets `run_context["refresh"]`. You can let it reload every pipeline that a job runs with one more setting in `.dlt/config.toml`:

```toml
[jobs]
incremental_mode = "interval"
auto_refresh_pipeline_mode = "drop_sources"
```

Here every pipeline of every job gets the [refresh mode](../../general-usage/pipeline.md#refresh-pipeline-data-and-state) `drop_sources`, but only in a job run that carries the refresh signal. The mode drops the tables and the state of the sources that the job run loads. You can use `drop_resources` or `drop_data` in the same way, and you can set the mode for a single job in the section `[jobs.<module>.<job>]`.

## Backfill the chain

You can load the whole history again with a refresh of the first job:

```cli
dlthub run load_github_actions --refresh
```

The [refresh cascade](../pipeline-operations/triggers.md#refresh-already-loaded-data) follows the freshness checks. The job run of `load_github_actions` gets the refresh signal and one interval from `EPOCH` to the last tick. When it completes, the scheduler starts `transform_actions_costs` with the refresh signal and the same full interval, and after that `transform_daily_costs`. Every job drops its tables and loads its full range once. To reload only a part of the chain, refresh the job where the reload must start.

A full interval from `EPOCH` can be large. On your machine, you can make it shorter in the ingestion job:

```py notype
def load_github_actions(run_context: TJobRunContext, epoch: str = None) -> None:
    if run_context["refresh"] and epoch:
        dlt.current.interval.update(start=epoch)
    source = github_actions_source()
    source.resources.add(runner_pricing())
    print(ingest_pipeline.run(source))
```

Here `epoch` is a job argument that you set in the configuration of your `dev` profile, or on the command line with `-c epoch=2026-11-28T00:00:00Z`. Without it the job uses the interval that it got.

## Migrate a chain of jobs with existing data

When you migrate pipelines and dbt projects from Airflow, Dagster or another orchestrator, their datasets already hold data: the rows that your ingestion pipelines loaded and the models that dbt built. This migrated data stays where it is. After the migration, the jobs continue from it: they load and transform only the data that comes after it, and they never drop it.

Two settings on every migrated job do this: `interval.start` marks where the migrated data ends, and `refresh_propagation="skip"` keeps the migrated data when an upstream job is refreshed.

### Mark where the migrated data ends

Set `interval.start` of a migrated job to the time where its migrated data ends. The first job run gets the interval from `interval.start` to the last tick of the schedule and adds its data after the migrated data. The first job run is not a refresh, so it drops nothing.

Pick a tick of the job's schedule. A start between two ticks moves back to the tick before it, and the job loads the data between that tick and your start again. dlt warns about such a start when it generates the deployment manifest. dlt reads a start without a timezone in the timezone of the job, which you set with `require={"timezone": ...}`.

### Keep the migrated data on a refresh

A refresh asks a job to drop its data and to load it again from its `interval.start`. For a migrated job, that is where the migrated data ends, so a refresh loses the migrated data for good.

With `refresh_propagation="skip"`, a refresh never drops the data of a migrated job. When an upstream job in the chain is refreshed, the migrated job keeps its data and processes its intervals again from its `interval.start`, without the refresh signal, see [Reprocess a migrated job](#reprocess-a-migrated-job). The refresh still reaches the downstream jobs after it, and they rebuild from its `interval.start`, the data that it loaded after the migration. A downstream job that must also process the migrated data declares its own `interval.start` where that data starts.

Here an Airflow DAG loaded GitHub Actions data, and a dbt project built models on it, until 2026-11-01:

```py notype
# the migrated data ends here, on a tick of the hourly schedule
MIGRATED_UNTIL = "2026-11-01T00:00:00+00:00"


@run.pipeline(
    ingest_pipeline,
    trigger=run.trigger.schedule(HOURLY),
    interval={"start": MIGRATED_UNTIL},
    refresh_propagation="skip",
)
def load_github_actions(run_context: TJobRunContext) -> None:
    print(ingest_pipeline.run(github_actions_source()))


# dbt builds only the microbatches of the job run's interval
# and keeps the rows from before MIGRATED_UNTIL
run_dbt_models = run.dbt(
    dbt_pipeline,
    "github_actions",
    project_location="dbt",
    source_dataset=ingest_pipeline.dataset_name,
    trigger=run.trigger.schedule(HOURLY),
    interval={"start": MIGRATED_UNTIL},
    freshness=[load_github_actions.is_fresh],
    refresh_propagation="skip",
)
```

Here `dbt_pipeline` and the dbt job are set up as in [Run dbt projects in jobs](run-dbt-projects.md#run-dbt-in-a-chain-of-jobs).

### Reprocess a migrated job

You can still process the data of a migrated job again. `--refresh` moves the job back to its `interval.start`, and `--refresh --start` to the time that you give. A refresh of an upstream job moves it back to its `interval.start` too. The job keeps its data, and its next job run gets one interval from that start to the last tick, without the refresh signal. The job must process these intervals again and keep the migrated data before them:

- **Ingestion job:** load with the `merge` write disposition, and take the range from the interval with `incremental_mode = "interval"`.
- **dbt job:** build microbatch models. The job passes its interval to dbt, which rebuilds only the microbatches of that interval.

The refresh reaches the downstream jobs as usual: they rebuild from the job's `interval.start`.

## Test the chain on your machine

You can run every job of the chain on your machine before you deploy it. A local run starts one job with the interval that you pass. It does not check freshness, and it does not start the next job, so you run the jobs in the order of the chain:

```cli
dlthub local run load_github_actions --start 2026-11-01T00:00:00Z --end 2026-11-02T00:00:00Z
dlthub local run transform_actions_costs --start 2026-11-01T00:00:00Z --end 2026-11-02T00:00:00Z
dlthub local run transform_daily_costs --start 2026-11-01T00:00:00Z --end 2026-11-02T00:00:00Z
```

Run the next interval in the same way, and compare the row counts of the three datasets after each step. A transformation with `append` appends the same rows again when you run the same interval twice. In this example the primary key check on `costed_jobs` then fails the local run:

```text
dlthub.data_quality._info.DataQualityChecksFailed: 1 data quality check(s) failed on dataset `github_actions_costs`:
[fail] costed_jobs.is_primary_key__id: 48 of 96 rows failed
```

To start again, run each job with `--refresh`. Each job then drops its tables and loads its full range.
