---
title: Triggers and scheduling
description: Schedule jobs on the dltHub platform with cron, intervals, follow-up chains, freshness constraints, and refresh cascades
keywords: [dlthub platform, triggers, scheduling, cron, interval, backfill, follow-up, freshness, refresh, tags]
---
# Triggers and scheduling

A **trigger** declares when a job runs. Triggers are attached to a decorated job via the `trigger=` argument and are the source of truth for scheduling on the dltHub platform — there is no separate CLI for adding or removing schedules. Change the decorator, redeploy.

```py
from dlt.hub import run
from dlt.hub.run import trigger

@run.pipeline("github_pipeline", trigger=trigger.every("5m"))
def load_commits():
    ...
```

This page covers all the trigger types and the related scheduling features.

## Basic triggers

| Trigger                                | Meaning                                                                                                              |
| -------------------------------------- | -------------------------------------------------------------------------------------------------------------------- |
| `trigger.every("5m")`                  | Recurring interval (`"5m"`, `"6h"`, seconds as float)                                                                |
| `trigger.schedule("0 * * * *")`        | Cron expression                                                                                                      |
| `trigger.once("2026-12-31T23:59:59Z")` | One-shot at a timestamp                                                                                              |
| `"*/5 * * * *"`                        | Bare cron string — auto-detected                                                                                     |
| `upstream_job.success`                 | Follow-up — fires when an upstream job completes successfully                                                        |
| `upstream_job.fail`                    | Follow-up — fires when an upstream job fails                                                                         |
| `upstream_job.completed`               | Follow-up — fires on success or failure                                                                              |
| `"job.fail:tag:ingest"`                | Follow-up on every job matching a selector, used by [agent jobs](../agents/agent-definitions.md#triggers-for-agents) |
| no `trigger=` at all                   | The job runs only when started by hand, and its runs carry a `manual:` trigger                                       |

A selector after `job.fail:` or `job.success:` takes the same forms `dlthub job trigger` takes: `tag:<tag>`, `batch:`, `*`, or a job ref. A job ref names one job: `jobs.<section>.<job>`, where the section is the module the job is declared in or the `section=` argument on its decorator. So `job.success:jobs.github_pipeline.load_commits` fires when the `load_commits` job in `github_pipeline.py` succeeds, and `job.fail:jobs.github_pipeline.*` fires on a failure of any job in that module. `dlthub job list` prints the job refs of a deployment. See [Job configuration via TOML](job-configuration.md#job-configuration-via-toml).

The runner adds the `manual:` trigger itself, so passing `trigger.manual()` raises `InvalidTrigger: manual: triggers are added automatically`. Set `expose={"manual": False}` to keep the runner from adding it.

## Multiple triggers

A job can have any number of triggers. Pass a list and inspect `run_context["trigger"]` to discover which one fired:

```py notype
from dlt.hub.run import TJobRunContext

@run.job(
    trigger=[
        trigger.schedule("0 * * * *"),
        upstream_ingest.success,
    ],
)
def transform(run_context: TJobRunContext):
    if run_context["trigger"] == "schedule":
        ...
    elif run_context["trigger"] == "followup":
        ...
```

`TJobRunContext` is a dict injected by the launcher with: `run_id`, `trigger`, `refresh`, `first_run`, the `profile` that the job runs with, the scheduler-supplied `interval_start` / `interval_end` (see [Scheduler-driven intervals](#scheduler-driven-intervals) below), and `retry` (`attempt`, `max_retries`, `previous_attempts`, and `run_number`).

A list of triggers means "any of these": the job runs whenever one of them fires, and each one starts its own run. With `trigger=[job_a.success, job_b.success, job_c.success]`, the job runs once after each upstream job succeeds, so up to three times.

## Follow-up triggers

Every decorated job exposes `.success`, `.fail`, and `.completed` trigger properties. Use them to chain jobs into a dependency graph.

```py notype
from dlt.hub.run import TJobRunContext

@run.pipeline("transform_pipeline", trigger=ingest_job.success)
def transform(run_context: TJobRunContext):
    ...
```

Follow-up triggers fire as soon as the upstream completes, with no polling and no scheduler delay. When retries are configured, on-failure triggers won't fire any follow-up until the final attempt and only if it is also a failure.

### Wait for several upstream jobs

To run a job once, after all of its upstream jobs have finished, combine a [follow-up trigger](#follow-up-triggers) and a [freshness check](#run-jobs-only-when-data-is-fresh) for each upstream job:

```py notype
@run.job(
    trigger=[job_a.success, job_b.success, job_c.success],
    freshness=[job_a.is_fresh, job_b.is_fresh, job_c.is_fresh],
)
def job_d(run_context: TJobRunContext):
    ...
```

Each upstream success tries to start `job_d`, but the freshness check skips the run while any upstream job's latest run is still running or failed. `job_d` runs once, right after the last upstream job finishes.

To run the job at a fixed time instead, keep the freshness check and give it a schedule:

```py notype
@run.job(
    trigger=trigger.schedule("0 8 * * *"),
    freshness=[job_a.is_fresh, job_b.is_fresh, job_c.is_fresh],
)
def job_d(run_context: TJobRunContext):
    ...
```

At each scheduled time, `job_d` runs only if every upstream job is fresh. Otherwise that run is skipped, and `job_d` tries again at its next scheduled time.

## Scheduler-driven intervals

For incremental pipelines, declare the overall time range with `interval=` and let the dltHub platform hand each run a `[interval_start, interval_end)` window:

```py notype
@run.pipeline(
    my_pipeline,
    interval={"start": "2026-01-01T00:00:00Z"},
    trigger=trigger.schedule("*/3 * * * *"),
)
def daily_ingest(run_context: TJobRunContext):
    start = run_context["interval_start"]
    end = run_context["interval_end"]
    # pass start/end into your source so it is a pure function of inputs
    ...
```

Behaviour:

- Each run gets the interval that just elapsed
- Missed runs are backfilled automatically — windows extend back continuously
- On refresh, the job starts again at `interval.start`, see [refresh cascade](#refresh-already-loaded-data)
- With `interval.end`, the job stops at that time. A `schedule` job moves both bounds back to its last tick at or before them. An `every` job keeps `interval.end` as declared, so its last interval can be shorter than the period. A deployment fails when the interval then ends at or before its start
- Source code stays stateless — no cursor persistence, no state lookups

### Schedule/cron and every intervals

A `schedule` trigger is defined with a cron expression and produces intervals that start and end at absolute points in time — the cron ticks. The scheduler starts a job when an interval **closes**, handing it the window that just elapsed. Take a daily schedule firing at 3am, `trigger.schedule("0 3 * * *")`: the run started on May 26th at 3:00 receives the interval from May 25th 3:00 to May 26th 3:00. The same rule applies to a newly deployed job — it does not run on deployment but starts for the first time when the current interval elapses: deploy the 3am job at noon on May 25th and the first run happens on May 26th at 3:00, covering the May 25th–26th window.

When such a job is started manually (e.g., `dlthub job trigger` or `dlthub run`), it receives the *current* interval: from the end of the last completed interval up to the most recent elapsed cron tick. In most cases these coincide — the scheduled run already covered everything up to the last tick, and the window currently in progress belongs to the next tick — so the interval is **empty**, and no job run starts. The exception is a missed or failed scheduled tick: a manual run then backfills the uncovered gap. To force already-loaded windows to be reprocessed, use a [refresh](#refresh-already-loaded-data) instead.

An `every` trigger generates relative intervals of a fixed period, starting from now rather than at absolute tick times. A newly deployed job runs for the first time once the period has elapsed: deploy `trigger.every("1h")` at 14:20 and the first run starts at 15:20 with the interval 14:20 to 15:20. When run manually, the interval spans from the end of the previous interval to now, so unlike cron jobs, manual runs of `every` jobs receive a non-empty interval. Upstream jobs can make it shorter, see [load fresh incremental data](#load-fresh-incremental-data). The interval then ends at the last whole period, counted from its start, that they have data for. When they have no data for a whole period, the job does not start. For example, a `trigger.every("1h")` job that processed data up to 12:00 starts at 13:25, after an upstream run loaded data up to 13:20. It gets the interval 12:00 to 13:00.

## Run jobs only when data is fresh

dltHub orchestrates your jobs by making sure that the data they process is fresh: loaded on time, in full and only once. You never connect jobs directly. Each job runs on its own schedule and delivers its data as you set it up. You only declare which upstream jobs a job takes its data from. dltHub can also take care of [incremental loading](#load-fresh-incremental-data) for you.

### Fresh and stale jobs

Every night at 02:00, `load_orders` loads the orders of the previous day, and `daily_report` builds a report from them. With cron, you would start the report later, for example at 04:00, and hope that the load is done by then. With dltHub, both jobs run at 02:00, and the report declares that it takes its data from `load_orders`:

```py notype
@run.pipeline("orders_pipeline", trigger=trigger.schedule("0 2 * * *"))
def load_orders(run_context: TJobRunContext):
    ...

@run.pipeline(
    "report_pipeline",
    trigger=trigger.schedule("0 2 * * *"),
    freshness=[load_orders.is_fresh],
)
def daily_report(run_context: TJobRunContext):
    ...
```

`load_orders` is **fresh** when its latest run completed and loaded all the data that its schedule asks for: once its 02:00 run completes, it stays fresh until the next 02:00. It is **stale** while it runs, when its latest run failed, or when it missed a run. The report starts only when `load_orders` is fresh. Otherwise it **waits**, and its tick is skipped.

By default, the report reads the orders incrementally: each run gets the day of orders that the load completed, and processes only that day. See [load fresh incremental data](#load-fresh-incremental-data) for the details, and [data read in full](#load-data-from-upstream-in-full) for a job that reads the whole table on every run.

At 02:00 the report waits for the load. On most nights the load completes at about 03:00, and dltHub **wakes up** the report right away. One night the load takes longer and completes at 06:00:

```mermaid
---
config:
  gantt:
    displayMode: compact
    leftPadding: 180
---
gantt
    dateFormat HH:mm
    axisFormat %H:%M
    todayMarker off
    section load_orders
    runs : 02:00, 240m
    section daily_report
    waits : done, 02:00, 240m
    runs : 06:00, 30m
```

The report waits until 06:00 and runs as soon as the load completes, instead of waiting for its next tick tomorrow. You do not have to guess how long the load takes. When the load fails, the report waits until you fix it. The next run of the load then loads all the days that it missed, and the report **catches up**: it processes all of them in one run.

### Wait for many upstream jobs

A job can take data from many upstream jobs. It starts only when all of them are fresh. Take four jobs that compute the cost of GitHub CI:

- `load_github_actions` loads the new workflow runs and jobs every hour.
- `load_runner_prices` loads the prices of the GitHub runners once a day, at 10:00. It replaces the whole price table.
- `transform_actions_costs` prices the new jobs every hour. It reads the jobs incrementally, and the whole price table on every run, so it passes `incremental=False` for `load_runner_prices`.
- `transform_daily_costs` adds up the costs of each day every hour.

```mermaid
flowchart LR
  runs["load_github_actions<br/>every hour"] --> costs["transform_actions_costs<br/>every hour"]
  prices["load_runner_prices<br/>once a day"] -. read in full .-> costs
  costs --> daily["transform_daily_costs<br/>every hour"]
```

```py notype
@run.pipeline("github_actions", trigger=trigger.schedule("0 * * * *"))
def load_github_actions(run_context: TJobRunContext):
    ...

@run.pipeline("runner_prices", trigger=trigger.schedule("0 10 * * *"))
def load_runner_prices(run_context: TJobRunContext):
    ...

@run.pipeline(
    "actions_costs",
    trigger=trigger.schedule("0 * * * *"),
    freshness=[
        load_github_actions.is_fresh,
        load_runner_prices.is_fresh(incremental=False),
    ],
)
def transform_actions_costs(run_context: TJobRunContext):
    ...

@run.pipeline(
    "daily_costs",
    trigger=trigger.schedule("0 * * * *"),
    freshness=[transform_actions_costs.is_fresh],
)
def transform_daily_costs(run_context: TJobRunContext):
    ...
```

This is one morning of the four jobs:

```mermaid
---
config:
  gantt:
    displayMode: compact
    leftPadding: 180
---
gantt
    dateFormat HH:mm
    axisFormat %H:%M
    todayMarker off
    section load_github_actions
    runs : 08:00, 20m
    fails : crit, 09:00, 20m
    catches up : 10:00, 25m
    runs : 11:00, 20m
    section load_runner_prices
    runs : 10:00, 30m
    section transform_actions_costs
    waits : done, 08:00, 20m
    runs : 08:20, 15m
    waits : done, 09:00, 90m
    catches up : 10:30, 25m
    waits : done, 11:00, 20m
    runs : 11:20, 15m
    section transform_daily_costs
    waits : done, 08:00, 35m
    runs : 08:35, 15m
    waits : done, 09:00, 115m
    catches up : 10:55, 25m
    waits : done, 11:20, 15m
    runs : 11:35, 15m
```

- **Every hour, the transformations wait for the upstream run** (grey), and dltHub wakes them up as soon as it completes.
- **At 09:00, `load_github_actions` fails** (red). Both transformations wait, through their 10:00 ticks too.
- **At 10:00, `load_github_actions` catches up**: it loads the hour that failed together with the new hour. `load_runner_prices` runs at the same time, and `transform_actions_costs` waits for the last of its two upstream jobs.
- **At 10:30, both upstream jobs are fresh.** `transform_actions_costs` wakes up and processes the two hours in one run, and `transform_daily_costs` follows.

Each job processes every hour once, and no hour is left out. This works the same with any schedules and any number of jobs. Only a [refresh](#refresh-already-loaded-data) processes data again.

### What makes a job fresh

A job is **fresh** when its latest run completed and it has the data of its last scheduled run. A job without a `schedule` or `every` trigger only needs a completed run.

A job is **stale** while it runs, when its latest run failed or was cancelled, for example at its time limit, and when it missed a scheduled run.

Good to know:

- A job that waits records no run for the tick that it skipped.
- dltHub wakes up only jobs with a `schedule` or `every` trigger, and never a paused job. A job without such a trigger starts with its [follow-up triggers](#wait-for-several-upstream-jobs).
- A job that reads the data of its upstream jobs by interval can be behind its own schedule and still be fresh, see [load fresh incremental data](#load-fresh-incremental-data).
- To let a job run while an upstream job is stale, [tolerate stale data](#tolerate-stale-upstream-data).

How a job reads the data of an upstream job decides the rest: [incrementally](#load-fresh-incremental-data), the default, or [in full](#load-data-from-upstream-in-full). [Run transformations in jobs](../transformations/run-in-jobs.md) shows a complete chain of jobs.

### Load fresh incremental data

By default, a job reads the data of an upstream job incrementally: each run processes only the interval of new data that the scheduler hands it, for example with an incremental or a dbt microbatch model. An upstream job with a `schedule` or `every` trigger then also decides where the interval of the job ends. The job processes only whole ticks of its own schedule that the upstream job has data for.

Below, `load_events` loads new events every 30 minutes, and a report processes the events of each whole hour. So each hour of the report needs two runs of `load_events`:

```py notype
@run.pipeline("events_pipeline", trigger=trigger.schedule("*/30 * * * *"))
def load_events(run_context: TJobRunContext):
    ...

@run.pipeline(
    "report_pipeline",
    trigger=trigger.schedule("0 * * * *"),
    freshness=[load_events.is_fresh],
)
def hourly_report(run_context: TJobRunContext):
    start, end = run_context["interval_start"], run_context["interval_end"]
    ...
```

```mermaid
---
config:
  gantt:
    displayMode: compact
    leftPadding: 180
---
gantt
    dateFormat HH:mm
    axisFormat %H:%M
    todayMarker off
    section load_events
    runs : 11:30, 15m
    runs : 12:00, 15m
    runs : 12:30, 15m
    fails : crit, 13:00, 15m
    fails : crit, 13:30, 15m
    catches up : 14:00, 25m
    runs : 14:30, 15m
    runs : 15:00, 15m
    section hourly_report
    waits : done, 12:00, 15m
    runs : 12:15, 15m
    waits : done, 13:00, 85m
    catches up : 14:25, 25m
    waits : done, 15:00, 15m
    runs : 15:15, 15m
```

At 12:00 the events end at 11:30, so the report waits for the second half of its hour. When the `load_events` run at 12:00 completes it, dltHub wakes up the report, which processes 11:00 to 12:00. At 13:00 and at 13:30, `load_events` fails, and the report keeps waiting, through its 14:00 tick too. The run at 14:00 loads the events from 12:30 to 14:00 at once, and the report catches up with the two hours from 12:00 to 14:00 in one run.

:::tip
Pick schedules where each tick of a job is also a tick of its upstream jobs, as above: each full hour of the report is also a tick of `load_events`. The job then runs right after the upstream run that completes its tick. With an `every` upstream job, or with ticks that are out of step, the job can wait up to one whole period of the upstream job.
:::

### Wait for incremental data to be ready

A job that reads data incrementally processes whole intervals of its own schedule, so the hourly report processes whole hours. It processes an hour only when its upstream jobs loaded all the events of that hour. dltHub knows how far each upstream job loaded: up to the end of the interval of its last completed run. Until the next hour is complete, the job waits.

The chart below shows the runs of the example above. Each run sits at the time when it started, and its arrow points back to the events that it loaded or processed:

![The runs of load_events and hourly_report, each with an arrow back to the interval of events that it loaded or processed](./images/freshness-incremental-runs.svg)

- `load_events`: runs 1 and 2 load the hour from 11:00 to 12:00, in two halves. Run 3 loads 12:00 to 12:30. Runs 4 and 5 fail (red). Run 6 loads 12:30 to 14:00 at once, and runs 7 and 8 load the hour from 14:00 to 15:00.
- `hourly_report`: run 1 at 12:15 processes 11:00 to 12:00, right after `load_events` run 2 completes that hour. After run 3, the hour from 12:00 to 13:00 is only half loaded, and it stays so while runs 4 and 5 fail. Run 2 at 14:25, right after `load_events` run 6, processes 12:00 to 14:00 at once. Run 3 at 15:15 processes 14:00 to 15:00, after `load_events` runs 7 and 8.

Each arrow of the report points back to whole hours that ended before the run: the report always waits until both halves of an hour are loaded.

More rules for incremental data:

- **A job can fall behind its own schedule when the schedules are out of step.** A daily job at 03:00 that reads a daily job at 02:00 processes the day that ends at 03:00 today only after the 02:00 run tomorrow. It still counts as fresh, and turns stale when the job at 02:00 stops running.

- **An upstream job with longer intervals makes the job process more data in one run.** An hourly job that reads a daily job runs once a day and processes the whole day in one run.
- **A new or refreshed job starts where the data of its upstream jobs starts**, at the earliest one, unless it declares its own `interval.start`. A job with a `schedule` trigger moves this start back to its last tick before it. Until an upstream job loads its first data, the job waits.
- **A run that you start manually is limited the same way.**

### Load data from upstream in full

When a job reads the whole table of an upstream job on every run, pass `incremental=False` to `is_fresh`, for example for a table of customers that the upstream job replaces or merges. It works like a `ref` in a dbt microbatch model to a model without `event_time`. The upstream job then only has to be fresh: it does not limit the interval of the job or set where a new or refreshed job starts.

Below, `load_payments` loads new payments every hour, and `load_customers` loads all customers once a day at 10:00. An hourly report processes the new payments and joins them with all customers:

```py notype
@run.pipeline(
    "report_pipeline",
    trigger=trigger.schedule("0 * * * *"),
    freshness=[
        load_payments.is_fresh,
        load_customers.is_fresh(incremental=False),
    ],
)
def payments_report(run_context: TJobRunContext):
    ...
```

The chart compares it with the same report without `incremental=False`:

```mermaid
---
config:
  gantt:
    displayMode: compact
    leftPadding: 180
---
gantt
    dateFormat HH:mm
    axisFormat %H:%M
    todayMarker off
    section load_payments
    runs : 08:00, 15m
    runs : 09:00, 15m
    runs : 10:00, 15m
    runs : 11:00, 15m
    section load_customers
    runs : 10:00, 40m
    section payments_report
    waits : done, 08:00, 15m
    runs : 08:15, 15m
    waits : done, 09:00, 15m
    runs : 09:15, 15m
    waits : done, 10:00, 40m
    runs : 10:40, 15m
    waits : done, 11:00, 15m
    runs : 11:15, 15m
    section same report, by interval
    waits : done, 08:00, 160m
    runs : 10:40, 30m
    waits : done, 11:10, 50m
```

With `incremental=False`, the report runs every hour and waits for `load_customers` only while it runs. Without it, the report reads the customers by interval too. Their data ends at the last daily load, so the report waits all day and processes the whole day in one run, right after `load_customers` completes.

### Tolerate stale upstream data

Call `is_fresh` with options to let a job run while an upstream job is behind, failed or still running. Each upstream job keeps its own options. The report below stays strict about `ingest_job`, and keeps running for up to three hours while `marketing_job` fails or runs:

```py notype
@run.pipeline(
    "report_pipeline",
    trigger=trigger.schedule("0 * * * *"),
    freshness=[
        ingest_job.is_fresh,
        marketing_job.is_fresh(
            max_stale_intervals=3, stale_on_failed=False, stale_when_running=False
        ),
    ],
)
def build_report(run_context: TJobRunContext):
    ...
```

The chart compares it with a strict report, which uses `marketing_job.is_fresh` without options:

```mermaid
---
config:
  gantt:
    displayMode: compact
    leftPadding: 180
---
gantt
    dateFormat HH:mm
    axisFormat %H:%M
    todayMarker off
    section ingest_job
    runs : 08:00, 15m
    runs : 09:00, 15m
    runs : 10:00, 15m
    runs : 11:00, 15m
    section marketing_job
    runs : 08:00, 10m
    fails : crit, 09:00, 10m
    fails : crit, 10:00, 10m
    catches up : 11:00, 20m
    section build_report
    waits : done, 08:00, 15m
    runs : 08:15, 15m
    waits : done, 09:00, 15m
    runs : 09:15, 15m
    waits : done, 10:00, 15m
    runs : 10:15, 15m
    waits : done, 11:00, 15m
    runs : 11:15, 15m
    section strict report
    waits : done, 08:00, 15m
    runs : 08:15, 15m
    waits : done, 09:00, 140m
    catches up : 11:20, 25m
```

`marketing_job` fails at 09:00 and 10:00. `build_report` keeps running every hour with the marketing data that was loaded last. The strict report waits until `marketing_job` recovers, and then catches up with three hours in one run. A failed `ingest_job` would block both reports.

:::tip
Tolerate stale data when your transformations depend on less essential ingestion jobs. In the example above, the report enriches your data with a marketing API. It keeps running when that ingestion fails or falls behind for a few hours, instead of waiting until someone fixes it. Rows that the report already wrote keep the marketing data of their run.
:::

### Finetune freshness check

Each option of `is_fresh` changes one part of the check, separately for each upstream job:

- `max_stale_intervals`: how many intervals of the upstream job may be missing before the job waits, up to 1000. An interval is one tick of the upstream `schedule` or one period of its `every` trigger. The default `0` needs the last interval. It does not apply to an upstream job without such a trigger, which is fresh after any completed run.
- `stale_on_failed=False`: the job also runs when the latest upstream run failed or was cancelled. The default `True` makes it wait.
- `stale_when_running=False`: the job also runs while the upstream job runs. The default `True` makes it wait.
- `incremental`: how the job reads the data of the upstream job, [incrementally](#load-fresh-incremental-data) or [in full](#load-data-from-upstream-in-full). The default is `True`, or `False` when `max_stale_intervals` is above `0`.

A failed, cancelled or running upstream run leaves its interval missing. So for an upstream job with a `schedule` or `every` trigger, `stale_on_failed=False` and `stale_when_running=False` work only together with `max_stale_intervals` of at least `1`, as in the example above.

Tolerating stale data is meant for upstream data that the job reads in full, so `max_stale_intervals` above `0` makes `incremental=False` the default. The job then reads the tables that the upstream job loaded last, and catches up with its next load. With `stale_when_running=False`, it may read tables that the upstream job is still loading.

:::warning
If the job reads the data of the upstream job interval by interval, set `incremental=True` together with `max_stale_intervals`. Otherwise, the job moves past the intervals that the upstream job did not load yet and never processes the rows that arrive later. With `incremental=True`, the job does not wait until the upstream job is fresh again, but it never runs ahead of its data: it processes the intervals that completed upstream runs loaded, and skips its tick when there are none.
:::

:::note
Invalidation and replacement of a single interval is not yet supported. Once done you'll be able to do:

* **Parallel backfills** — splitting a historical range into many intervals processed concurrently.
* **Partial refresh** — invalidating specific intervals so only the affected windows are reloaded.
* **Interval-based freshness** — today freshness is a single watermark: a downstream job depends only on the upstream's most recent completed interval. With interval-based freshness, every upstream interval that arrives (including late or replayed ones) would mark the matching downstream window stale, so the downstream job is re-run exactly for the affected windows instead of relying on a full refresh cascade.
:::

## Refresh already loaded data

dltHub automates refreshing data that is already loaded. The same jobs and the same code load the data again: you do not need separate refresh jobs, and you do not need to pause schedules or disable triggers. Refresh one job, and the refresh signal propagates to all jobs downstream. They wait until the new data is available, and then process it again too.

For example, this command reloads the GitHub CI chain from [wait for many upstream jobs](#wait-for-many-upstream-jobs):

```cli
dlthub run load_github_actions --refresh
```

`transform_actions_costs` and `transform_daily_costs` wait until `load_github_actions` loads its data again, and then process all of it again. `load_runner_prices` is not downstream of the refreshed job, so it keeps its data.

A backfill job with `refresh_propagation="always"` originates a refresh signal that propagates through all downstream jobs in the dependency graph. It resets `"skip"` jobs without the refresh signal and stops at `"block"` jobs. Downstream jobs receive `run_context["refresh"] = True` and react accordingly (for example `pipeline.refresh = "drop_sources"`).

Refresh policies:

| Policy     | Behaviour                                                                                                                                                 |
| ---------- | --------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `"always"` | Originate a refresh signal on every run                                                                                                                   |
| `"auto"`   | Pass through any refresh signal received from upstream (default)                                                                                          |
| `"block"`  | Stop refresh propagation here; an explicit `--refresh` of this job is ignored                                                                             |
| `"skip"`   | Reset the progress of this job without the refresh signal, so it keeps its data and processes its intervals again. Pass the refresh on to downstream jobs |

Use `"skip"` for a job with data that a refresh cannot load again, for example data migrated from another orchestrator. See [Migrate a chain of jobs with existing data](../transformations/run-in-jobs.md#migrate-a-chain-of-jobs-with-existing-data).

```py
from dlt.hub import run

@run.job(expose={"tags": ["backfill"]}, refresh_propagation="always")
def backfill():
    """Cascade a refresh; does not load data."""
```

Then trigger it from the CLI:

```cli
dlthub job trigger "tag:backfill"
dlthub run backfill --refresh    # explicit refresh on a single job
```

The cascade follows [freshness checks](#run-jobs-only-when-data-is-fresh). A refresh of a job resets the progress of that job and of every job that declares freshness on it, directly or through other jobs. A `"skip"` job is reset too, but it runs without the refresh signal and keeps its data. A `"block"` job stops the cascade. The refreshed job gets one run from its `interval.start`. When that run completes, the scheduler starts each downstream job with `run_context["refresh"] = True` and its own interval from its `interval.start`. A job without `interval.start` starts where the data of its upstream jobs starts, see [load fresh incremental data](#load-fresh-incremental-data), or gets its last interval when it has no such upstream jobs. Like other runs, a refresh run processes only data that its upstream jobs loaded. When there is none yet, it waits for them and keeps the refresh signal. A job that only follows with a [follow-up trigger](#follow-up-triggers) is started without the refresh signal.

The first run of a new job is not a refresh: it gets `run_context["first_run"] = True` and keeps the data that is already in the destination. Start it with `--refresh` for a full first load, and it gets both flags. A job is new until it completes a run or is refreshed, and a renamed job is a new job. To try the code for a first run on your machine, run `dlthub local run <job> --first-run`.

Note that the refresh signal will not drop your data automatically, you should use one of the [refresh](../../general-usage/pipeline.md#refresh-pipeline-data-and-state) options available. To apply one to every pipeline that a job runs, set `auto_refresh_pipeline_mode` for all jobs in `.dlt/config.toml`, or pass it to the job decorator:

```toml
[jobs]
auto_refresh_pipeline_mode = "drop_sources"
```

The mode applies only in runs that carry the refresh signal. An explicit `refresh=` argument on `dlt.pipeline()` wins over it. To set the refresh mode in the job code instead, read the signal from the run context:

```py notype
@run.pipeline(
    "report_pipeline",
    trigger=trigger.schedule("0 * * * *"),
    freshness=[ingest_job.is_fresh],
)
def build_report(run_context: TJobRunContext):
    ...
    report_pipeline.run(
        data_source(),
        refresh="drop_data" if run_context["refresh"] else None
    )
```

Above we tell `dlt` to truncate all tables belonging to resources in `data_source()` if the refresh signal got passed in the `refresh` flag.

## Tags and bulk triggering

Tags are labels on jobs (set via `expose={"tags": [...]}`). A tag that starts with `__` is reserved by dltHub and never acts as a trigger. See [Retries](job-configuration.md#retries). Tags are used to:

1. Group related jobs in the dashboard
2. Run bulk operations from the CLI via **selectors**

```cli
# trigger every job tagged "ingest"
dlthub job trigger "tag:ingest"

# trigger every job that has a schedule
dlthub job trigger "schedule:*"

# preview without running
dlthub job trigger "tag:ingest" --dry-run
```

## Timezone

Cron expressions default to UTC. To interpret them in a specific IANA timezone, declare it on the job:

```py notype
@run.pipeline(
    my_pipeline,
    trigger=trigger.schedule("0 9 * * *"),    # 9am
    require={"timezone": "Europe/Berlin"},    # ...in Berlin time
)
def morning_load():
    ...
```

Intervals in `run_context` remain UTC datetimes, but they align to tick boundaries in the declared timezone.

`require={"timezone": ...}` holds for the whole run, whether or not the trigger generates an
interval. This timezone is also the [context timezone](../../general-usage/schema.md#context-timezone)
for the run, so `dlt` reads a naive timestamp in it and takes the day of a `date` column in it.
When a job declares no timezone, `dlt` uses UTC.

## Next steps

- [Job configuration](job-configuration.md) — execution timeouts, dependency groups, TOML config sections
- [Deployments](deployments.md) — `dlthub deploy` and the deployment manifest
- [Monitoring and debugging](monitoring.md) — watch what triggers fire and diagnose failures
