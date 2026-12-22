---
title: Toolkits
description: The full catalog of dltHub AI Harness toolkits and how they fit into the ingest, validate, transform, deploy, observe cycle.
keywords: [ai harness, toolkits, catalog, development cycle, rest-api-pipeline, sql-database-pipeline, transformations, dbt, local-workspace, dlthub-platform, platform toolkit]
---
# Toolkits

The [dltHub AI Harness](https://dlthub.com/features/ai-harness) is a set of toolkits, each a versioned bundle of skills, rules, an MCP server, and, in some toolkits, agent definitions for [background agents](../agents/index.md). In each toolkit, a workflow ties them together and tells the agent which skill to run at each step and how to leverage the MCP. Each toolkit covers one job: build a REST API pipeline, add data-quality checks, deploy a workspace, and so on. Toolkits also act as guardrails, keeping the agent from diverging from proven dlt patterns and data-engineering best practices. Head to [Installation](installation.md#adding-feature-toolkits) to install them.

## The development cycle

Toolkits map onto a five-stage pipeline lifecycle. Each toolkit owns one stage and guides the agent through it end to end, starting from an **entry skill** and running the rest in sequence.

| Stage                   | Purpose                                                                      | Step-by-step guide                                                                                           |
| ----------------------- | ---------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------ |
| [Ingest](#ingest)       | Load data from sources (REST APIs, SQL databases, files) into a destination. | [REST API source with dltHub AI Harness](../ingestion/rest-api-source.md)                                    |
| [Validate](#validate)   | Define column-level checks and load metrics to catch bad data early.         | —                                                                                                            |
| [Transform](#transform) | Reshape raw pipeline data into a curated model for downstream use.           | [Explore and transform your data](../transformations/explore-and-transform.md)                               |
| [Deploy](#deploy)       | Ship pipelines and notebooks to a platform on a schedule.                    | [Deploy with the dltHub AI Harness](../pipeline-operations/deployments.md#deploy-with-the-dlthub-ai-harness) |
| [Observe](#observe)     | Explore loaded data and diagnose performance issues.                         | [Explore and transform your data](../transformations/explore-and-transform.md)                               |

## Ingest

### `rest-api-pipeline`

Build REST API pipelines with dlt. Scope, debug, and validate data. See the [worked example](../ingestion/rest-api-source.md).

<div class="plain-details">
<details>
<summary>Skills (entry: <code>/find-source</code>)</summary>

- `/find-source`: Find a dlt source for a given API or data provider.
- `/create-rest-api-pipeline`: Scaffold a REST API pipeline from the discovered source.
- `/debug-pipeline`: Inspect traces, load packages, and schema after a run.
- `/validate-data`: Validate schema and data after a successful load.
- `/view-data`: Query and explore loaded data via dataset API, ibis, and ReadableRelation.
- `/adjust-endpoint`: Remove dev limits, add incremental loading, and handle rate-limits.
- `/new-endpoint`: Add a new endpoint to an existing pipeline.
- `/optimize-rest-api-performance`: Parallelize resources, tune page size and concurrency.

</details>
</div>

### `sql-database-pipeline`

Connect to any SQL source, load tables to a destination, and tune performance with backends.

<div class="plain-details">
<details>
<summary>Skills (entry: <code>/find-sql-database-source</code>)</summary>

- `/find-sql-database-source`: Find and explore a SQL database source (Postgres, MySQL, MS SQL, Oracle, SQLite, any SQLAlchemy).
- `/create-sql-database-pipeline`: Scaffold a pipeline from a SQL source.
- `/debug-sql-database-pipeline`: Diagnose connection failures, driver issues, and failed jobs.
- `/validate-sql-database-data`: Validate schema and column mappings after a load.
- `/view-sql-database-data`: Query and explore loaded data.
- `/add-table`: Add a new table or view to an existing pipeline.
- `/adjust-table`: Remove dev limits, configure incremental loading and merge keys.
- `/optimize-sql-performance`: Pick a faster backend, tune chunk size, parallelize tables.

</details>
</div>

### `filesystem-pipeline`

Load files (CSV, Parquet, JSONL, or custom) from local disk, S3, GCS, Azure, or SFTP into a destination.

<div class="plain-details">
<details>
<summary>Skills (entry: <code>/create-filesystem-pipeline</code>)</summary>

- `/create-filesystem-pipeline`: Load files (CSV, Parquet, JSONL, or custom) from local disk, S3, GCS, Azure, or SFTP.
- `/add-incremental-loading`: Filter files by modification date, switch to merge with a primary key.
- `/optimize-filesystem-performance`: Faster reader, parallel reads, narrower globs, chunked streaming.

</details>
</div>

## Validate

### `data-quality`

Inspect schema for candidates, define column-level validations and load metrics, run them on every pipeline load, and diagnose failures.

<div class="plain-details">
<details>
<summary>Skills (entry: <code>/setup-data-quality</code>)</summary>

- `/setup-data-quality`: Set up data-quality workflows for a pipeline.
- `/define-data-quality-checks`: Translate business rules and schema hints into checks and metrics.
- `/run-data-quality`: Execute defined checks against a loaded pipeline.
- `/review-data-quality`: Inspect check and metric outcomes and diagnose failures.

</details>
</div>

## Transform

### `transformations`

Transform raw dlt pipeline data into a Canonical Data Model using Kimball dimensional modeling. Build the model with `@dlt.hub.transformation` functions or as a dbt project that runs with `dlthub.dbt.run`. The [worked example](../transformations/explore-and-transform.md) covers both.

<div class="plain-details">
<details>
<summary>Skills (entry: <code>/annotate-sources</code>)</summary>

- `/annotate-sources`: Annotate dlt pipeline sources for transformation.
- `/create-ontology`: Build a business entity graph (ontology) from annotated sources.
- `/generate-cdm`: Generate a Canonical Data Model in DBML using Kimball dimensional modeling.
- `/create-transformation`: Emit `@dlt.hub.transformation` functions that map source tables to CDM entities.
- `/debug-transformation`: Diagnose transformation failures, SQL dialect errors, silently dropped columns.
- `/create-incremental-transformation`: Make a transformation incremental, with the scheduler interval or a cursor that continues from the last run.
- `/create-dbt-models`: Write a dbt project whose models map source tables to CDM entities, and run it with `dlthub.dbt.run`.
- `/debug-dbt-run`: Find the cause of a failed dbt run, locally or in a job, and fix the project, the run script, or the environment.
- `/connect-dbt-project`: Run an existing dbt project with `dlthub.dbt.run`, and resync its sources when the pipeline changes. See [Run dbt projects in jobs](../transformations/run-dbt-projects.md).
- `/run-transformations-in-jobs`: Run ingestion, transformations, and dbt projects as a chain of jobs with freshness checks, refresh, and backfill. To deploy the chain, it hands over to the `dlthub-platform` toolkit.

</details>
</div>

## Deploy

Deployment uses two kinds of toolkits:

- **`local-workspace`** holds what is the same on every platform: jobs and their local runs, tests, job profiles, environments, and the check that the workspace is ready for a deployment. Every workspace has this toolkit.
- A **platform toolkit** adds only what is specific to one platform: the login, the connection, the deployment, and the operations of the deployed jobs. `dlthub-platform` deploys to the dltHub platform, and `snowflake-platform` deploys to Snowflake.

Every request to deploy, to schedule, or to run a job in production starts at `prepare-deployment` of `local-workspace`. This skill checks that the workspace is ready. If no platform toolkit is installed, `dlthub-router` installs the default one, `dlthub-platform`. It installs another platform toolkit only if you ask for it. Then the workflow of the platform toolkit continues.

```mermaid
flowchart LR
    U[Deploy request] --> P[prepare-deployment<br/>local-workspace]
    P --> D[dlthub-platform]
    P --> S[snowflake-platform]
```

### `local-workspace`

Declare, run, debug and test jobs on your machine, set up environments and job profiles, harden a workspace, and prepare it for deployment. `init` installs this toolkit, so `dlthub ai toolkit list` does not show it.

<div class="plain-details">
<details>
<summary>Skills</summary>

- `/define-and-debug-jobs-locally`: Make a pipeline, a transformation or a notebook a job in `__deployment__.py`, give it triggers, and run it with `dlthub local run`.
- `/test-jobs-locally`: Write tests and CI checks for pipelines and jobs, on the `tests` profile.
- `/configure-job-profiles`: Give jobs different credentials, settings or data access, for example DuckDB locally and a warehouse in production.
- `/setup-environment`: Declare a staging, test or ci environment next to `prod`.
- `/harden-workspace`: Restrict access to production data and check the dependencies before or after a deployment.
- `/prepare-deployment`: Check that the workspace is ready for a deployment, pick a production destination, and configure the `prod` profile. Every platform toolkit starts here.

</details>
</div>

### `dlthub-platform`

The default platform toolkit, for the dltHub platform. Deploy dltHub workspaces to the dltHub platform, run their jobs on schedules, serve notebooks and data apps, and keep the deployed jobs healthy. See the [worked example](../pipeline-operations/deployments.md#deploy-with-the-dlthub-ai-harness).

<div class="plain-details">
<details>
<summary>Skills (entry: <code>/prepare-deployment</code> of <code>local-workspace</code>)</summary>

- `/setup-remote-workspace`: Check that the workspace can deploy, that the dltHub client and the MCP tools are there, log in and connect the default environment.
- `/deploy-workspace`: Preview a deployment, deploy new jobs without a running schedule, run each of them once and switch its schedule on.
- `/maintain-dlthub-jobs`: List jobs and job runs, pause, resume, start and cancel jobs, run a refresh, set variables and secrets.
- `/schedule-batch-jobs`: Follow-up jobs, intervals, freshness checks, refresh and backfill of a chain of jobs.
- `/serve-data-apps`: Serve notebooks, Streamlit apps and MCP servers, share them with a public link.
- `/add-environment-to-dlthub`: Add a staging or ci environment with a workspace deployment of its own.
- `/debug-workspace-deployment`: Find the cause of a failed, hanging or skipped job run.
- `/daily-workspace-health`: Check what ran since yesterday, what failed, what is late and whether the data is fresh.
- `/new-pipeline-health`: Check a new pipeline in depth: traces, row metrics, the incremental filter.
- `/size-job-instance`: Decide on a bigger instance or a longer timeout for a job, with its budget math.
- `/create-background-agent`: Write an agent definition for work that runs on its own after an event.

</details>
</div>

The toolkit also ships the `job-inspector` agent definition. Declare it as a job with `run.agent("dlthub-platform:job-inspector", ...)` and it diagnoses failed job runs unattended. See [Background agents](../agents/index.md).

## Observe

### `data-exploration`

Connect to a pipeline, profile tables, plan charts, and assemble marimo dashboards. See the [worked example](../transformations/explore-and-transform.md).

<div class="plain-details">
<details>
<summary>Skills (entry: <code>/explore-data</code>)</summary>

- `/explore-data`: Connect to a pipeline, profile tables, plan charts, write an analysis plan.
- `/build-notebook`: Assemble a marimo notebook from the analysis plan and launch it.

</details>
</div>

### `performance`

Diagnose the bottleneck stage (extract, normalize, load) and apply parallelism, workers, memory buffers, file rotation, and batching.

<div class="plain-details">
<details>
<summary>Skills (entry: <code>/optimize-performance</code>)</summary>

- `/optimize-performance`: Source-agnostic tuning: parallelism, workers, memory buffers, file rotation, batching. For source-specific tuning, see the pipeline toolkit's own optimize skill.

</details>
</div>

## What's next

- [Deploy with the dltHub AI Harness](../pipeline-operations/deployments.md#deploy-with-the-dlthub-ai-harness) walks through the `dlthub-platform` toolkit end-to-end.
