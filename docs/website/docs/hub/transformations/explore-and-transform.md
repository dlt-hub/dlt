---
title: Explore and transform your data with the dltHub AI Harness
description: Explore loaded pipeline data, build interactive dashboards, and transform data into a Canonical Data Model with dlt transformations or dbt, using dltHub AI Harness toolkits
keywords: [cursor, claude, codex, llm, data exploration, transformations, dbt, marimo, dashboard, cdm, kimball, ai, workbench, toolkit]
---
# Explore and transform your data with the dltHub AI Harness

:::info
The [dltHub AI Harness](../ai-harness/introduction.md) is a part of the dltHub platform. View the license [here](https://github.com/dlt-hub/dlthub-ai-harness/blob/master/LICENSE).
:::

## Overview

Once your pipeline has loaded data, the next step is to understand it and shape it for downstream use. The [dltHub AI Harness](https://dlthub.com/features/ai-harness) provides two toolkits for this:

- **`data-exploration`** profiles your loaded data, plans charts with you, and builds an interactive [marimo](../../general-usage/dataset-access/marimo.md) dashboard.
- **`transformations`** maps your raw tables to business concepts, designs a Kimball-style Canonical Data Model (CDM), and writes the code that builds it: `@dlt.hub.transformation` functions or a dbt project.

Both toolkits work with **Claude Code**, **Cursor**, and **Codex**, and continue the workflow of the [rest-api-pipeline toolkit](../ingestion/rest-api-source.md).

You can follow everything the assistant does. It reads your data through the dlt MCP tools and stops at each decision for you to confirm. Every result goes into a plain file in your project: a chart plan, a mapping of tables to concepts, an entity graph, a data model. You can read these files, change them, and commit them, so nothing about your model is hidden in a chat history.

## Setup

If you already ran `dlthub ai init` in the [REST API pipeline guide](../ingestion/rest-api-source.md#setup), install the two toolkits:

```cli
uv run dlthub ai toolkit install data-exploration
uv run dlthub ai toolkit install transformations
```

In a new project, set up `uv` and initialize your coding assistant first, see the [setup steps](../ingestion/rest-api-source.md#setup).

:::note Building dbt models?
The `dbt` extra of `dlthub` doesn't install on Python 3.14 yet. Pin Python 3.13 in your workspace with `uv python pin 3.13`, and lower `requires-python` in `pyproject.toml` if it excludes 3.13.
:::

## Explore your data

The **data-exploration** toolkit builds a dashboard one chart at a time. You plan a chart with `/explore-data`, build the notebook with `/build-notebook`, and repeat for the next chart. For a short reference of both skills, see [`data-exploration`](../ai-harness/toolkits.md#data-exploration) in the toolkits overview.

```mermaid
stateDiagram-v2
    explore: explore-data
    build: build-notebook

    [*] --> explore
    explore --> build: chart planned
    build --> explore: add another chart
    build --> [*]: done
```

You don't need to know what you're looking for:

- **If you have a question**, like "show revenue by month", the assistant scans the schema and plans a chart for it.
- **If you just want to look around**, like "explore my GitHub data", the assistant profiles all tables, suggests 5 to 10 business questions, and plans a chart for the one you pick.

### `/explore-data` — connect and plan charts

This step plans one chart at a time. Name the pipeline, and optionally your question:

```text
/explore-data github_pipeline
```

```text
/explore-data github_pipeline -- what is the distribution of issues by label?
```

The assistant:

- Reads your tables with the dlt MCP tools, such as `list_tables` and `execute_sql_query`, so you don't copy any output by hand.
- Profiles the data and proposes a chart for you to confirm.
- Writes the SQL query and the Altair chart code.

Each chart is added to `.dlthub/explorations/<pipeline_name>/analysis_plan.md`, together with the profile of your data and any gaps it found.

### `/build-notebook` — assemble and launch the dashboard

This step turns the plan into a marimo notebook with all planned charts.

The assistant:

- Asks where to save the notebook.
- Asks before it installs missing packages.
- Validates the notebook and offers to launch it:

```cli
uv run marimo edit <pipeline_name>_dashboard.py --no-token
```

When you add a chart later, the notebook is regenerated from the plan.

## Transform your data

The **transformations** toolkit starts from your source data and the business questions you want to answer. It derives the model from an ontology, a description of the business entities in your sources and how they relate. Because you confirm each step, the model reflects your domain, not a generic template. For a short reference of all its skills, see [`transformations`](../ai-harness/toolkits.md#transformations) in the toolkits overview.

```mermaid
stateDiagram-v2
    annotate: annotate-sources
    ontology: create-ontology
    cdm: generate-cdm
    transform: create-transformation
    dbt: create-dbt-models

    [*] --> annotate
    annotate --> ontology: taxonomy.json confirmed
    ontology --> cdm: ontology confirmed
    cdm --> transform: CDM confirmed
    cdm --> dbt: CDM confirmed, dbt requested
    transform --> [*]
    dbt --> [*]
```

The first three steps design the model. The last step writes the code that builds it, with one of two engines. The assistant asks which one you want, unless you already said so:

| Engine                    | Output                                                                                         |
| ------------------------- | ---------------------------------------------------------------------------------------------- |
| `@dlt.hub.transformation` | a script of transformation functions, powered by ibis, that fills the CDM from your raw tables |
| dbt                       | a dbt project, and a script that runs it with `dlthub.dbt.run`                                 |

### `/annotate-sources` — map tables to business concepts

This step maps your source tables to business concepts. Name your sources and what you want to do with the data:

```text
/annotate-sources hubspot, luma -- track event attendance and link contacts to companies
```

The assistant:

- Finds your pipelines with `list_pipelines` and exports their schemas as DBML files.
- Proposes a name for the model and the business entities your use cases need, such as `Person` and `Company`.
- Maps each source table to an entity.
- Finds **natural keys**, columns like `email` that identify the same entity across sources.

You confirm each proposal before the assistant moves on. Your decisions are saved in `.dlthub/ontology/<cdm-name>/taxonomy.json` and in the annotated DBML files.

### `/create-ontology` — build the entity graph

This step turns the confirmed mapping into an entity graph.

The assistant:

- Asks how to resolve conflicts when two sources describe the same entity.
- Collects the attributes of each entity and defines the relationships between entities, such as `BELONGS_TO`.
- Flags use cases that none of your sources have data for.

It writes the graph to `ontology.ison` in [Graph ISON](https://graph.ison.dev/) format, and a readable summary to `ontology.md` for you to review.

### `/generate-cdm` — design the dimensional model

This step turns the ontology into a Kimball-style CDM.

The assistant:

- Classifies each entity as a dimension or a fact table.
- Agrees with you on the grain of every fact table, for example "one row per person per event attended".
- Adds surrogate keys, slowly changing dimension (SCD) types, and default rows so that foreign keys are never NULL.

It writes the model to `CDM.dbml` for you to review, then asks which engine builds it.

### `/create-transformation` — write the transformation code

This step writes `@dlt.hub.transformation` functions that fill the CDM tables from your source tables.

The assistant:

- Shows you the tables it creates and the source tables each one reads, before it runs anything.
- Runs the script, for example `transformations/person_interactions_to_cdm.py`.
- Checks that every CDM table exists, with plausible row counts, no duplicates, and no unresolved foreign keys.

The script looks like this:

```py notype
import dlt


@dlt.source
def person_interactions_to_cdm(dataset: dlt.Dataset):
    # dimensions first, facts after
    yield dim_person(dataset)
    yield dim_company(dataset)
    yield dim_event(dataset)
    yield fact_event_attendance(dataset)


@dlt.hub.transformation(write_disposition="replace")
def dim_person(dataset: dlt.Dataset):
    contacts = dataset["hubspot__contacts"].to_ibis()
    guests = dataset["luma__guests"].to_ibis()
    ...
```

### `/create-dbt-models` — build the model as a dbt project

This step builds the CDM that you confirmed in `/generate-cdm` as a dbt project. It reads the design from `CDM.dbml` and the table mappings from `/annotate-sources`, and writes three layers of dbt models:

- **Staging** models clean and rename the columns of each source table.
- **Intermediate** models join and deduplicate them.
- **Mart** models are the dimension and fact tables of the CDM.

It then runs the project with [`dlthub.dbt.run`](run-dbt-projects.md) on the destination of your pipeline.

To get dbt instead of `@dlt.hub.transformation`, tell the assistant when you ask for the model, for example with this message:

```text
Now design a data model for this shop and build it as dbt models.
```

The assistant:

- Plans the staging, intermediate, and mart models, and waits for your approval.
- Adds `dlthub[dbt]` and the dbt adapter to `pyproject.toml`, and writes the project.
- Adds a `_dlt_load_id` column to every model, so you can trace each row back to the run that wrote it.
- Shows you the run script for approval, then runs it.
- Validates the models with `dlt.dataset()`, and tells you that the tests declared in the dbt project didn't run.

For example, for shop data loaded into the dataset `shop_raw` on DuckDB, the assistant designs the CDM `shop_sales`, writes the dbt project to `dbt_shop_sales/`, and writes this run script to `transformations/shop_sales_dbt.py`:

```py notype
import dlt
import dlthub.dbt

shop_db = dlt.destinations.duckdb("shop.duckdb")
dbt_pipeline = dlt.pipeline("shop_sales_dbt", destination=shop_db, dataset_name="shop_sales")

outcome = dlthub.dbt.run(
    dbt_pipeline,
    project_dir="dbt_shop_sales",
    source_dataset=dlt.dataset(shop_db, "shop_raw"),
)
...
```

There's no `profiles.yml`. dbt uses the destination and credentials of `dbt_pipeline`, reads its sources from `shop_raw`, and builds the models in `shop_sales`. To run the models again, run the script:

```cli
uv run python transformations/shop_sales_dbt.py
```

You don't need a CDM to start. Without one, the assistant plans the marts from your prompt, tells you that the model wasn't designed first, and offers to start with `/annotate-sources`.

See [Run dbt projects in jobs](run-dbt-projects.md) to learn more about `dlthub.dbt.run` and how to [read the models](run-dbt-projects.md#7-read-the-models).

### Take the model further

Once the model works, the toolkit helps you run it in production:

- `/create-incremental-transformation` makes a transformation process only new or changed rows.
- `/run-transformations-in-jobs` runs your transformations or dbt project as jobs right after the ingestion, in a chain of jobs. See [Run transformations in jobs](run-in-jobs.md).

### When something fails

- `/debug-transformation` finds why a transformation fails or drops columns, for example a SQL dialect error on another destination, and fixes it.
- `/debug-dbt-run` finds why a dbt run fails, from the output of the run and dbt's logs. It reproduces the failed model on your destination and fixes the project. It asks you before a full refresh that rebuilds tables.

## Results

By the end of this guide, you have these files in your project:

| File                                                                   | What it holds                                       |
| ---------------------------------------------------------------------- | --------------------------------------------------- |
| `.dlthub/explorations/<pipeline_name>/analysis_plan.md`                | the profile of your data and the plan of each chart |
| `<pipeline_name>_dashboard.py`                                         | the marimo dashboard                                |
| `.dlthub/ontology/<cdm-name>/<pipeline_name>.dbml` and `taxonomy.json` | your source tables, mapped to business concepts     |
| `.dlthub/ontology/<cdm-name>/ontology.ison` and `ontology.md`          | the entity graph and its readable summary           |
| `.dlthub/ontology/<cdm-name>/CDM.dbml`                                 | the Canonical Data Model                            |
| `transformations/<cdm-name>_to_cdm.py`                                 | the `@dlt.hub.transformation` script                |
| `dbt_<cdm-name>/` and `transformations/<cdm-name>_dbt.py`              | or: the dbt project and its run script              |

Next steps:

- [Deploy and schedule your pipeline](../ingestion/rest-api-source.md#handover-to-other-toolkits) with the `dlthub-platform` toolkit
- [Replace the local destination with your data warehouse](../../walkthroughs/share-a-dataset.md)
- Run the model right after each ingestion: [transformations in jobs](run-in-jobs.md) or [dbt projects in jobs](run-dbt-projects.md)
