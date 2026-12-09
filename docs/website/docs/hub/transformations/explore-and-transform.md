---
title: Explore and Transform your data with dltHub AI Harness
description: Explore loaded pipeline data, build interactive dashboards, and transform data into a Canonical Data Model with dlt transformations or dbt, using dltHub AI Harness toolkits
keywords: [cursor, claude, codex, llm, data exploration, transformations, dbt, marimo, dashboard, cdm, kimball, ai, workbench, toolkit]
---
# Explore and Transform your data with dltHub AI Harness

:::info
The [dltHub AI Harness](../ai-harness/introduction.md) is a part of the dltHub platform. View the license [here](https://github.com/dlt-hub/dlthub-ai-harness/blob/master/LICENSE).
:::

## Overview

Once your pipeline is running and your data is loaded, the next step is to understand it and shape it for downstream use. The [dltHub AI Harness](https://dlthub.com/features/ai-harness) provides two toolkits for this phase:

- **`data-exploration`** — connects to your loaded pipeline data, profiles it, plans charts, and assembles an interactive [marimo](../../general-usage/dataset-access/marimo.md) dashboard with Altair visualizations.
- **`transformations`** — maps your raw source tables to canonical business concepts, builds a Kimball-style CDM, and generates `@dlt.hub.transformation` functions or a dbt project to populate it.

Both toolkits work with **Claude Code**, **Cursor**, and **Codex** and are designed to integrate directly into the workflow started by the [rest-api-pipeline toolkit](../ingestion/rest-api-source.md).

## Setup

### Install the toolkits

If you have already run `dlthub ai init` (as part of the [REST API pipeline guide](../ingestion/rest-api-source.md#setup)), you only need to install the toolkits:

```cli
uv run dlthub ai toolkit install data-exploration
uv run dlthub ai toolkit install transformations
```

If this is a fresh project, set up `uv`  and initialize your coding assistant first — see the [setup steps](../ingestion/rest-api-source.md#setup).

## Explore your data

The **data-exploration** toolkit connects to a dlt pipeline and builds an interactive notebook. The coding assistant adapts to the specificity of your intent:

- **High-intent** (i.e. you already know which kind of insights you want to generate from your data, e.g. "show revenue by month"): scans the schema, plans the chart, and renders it directly.
- **Low-intent** (i.e. you want to explore your data without a specific question to focus on, e.g. "explore my github data"): profiles all tables, proposes 5–10 business questions, and builds the dashboard from your selection.

### `/explore-data` — connect and plan charts

The explore-data skill connects to your pipeline, profiles the data, and plans one chart at a time. It writes an `analysis_plan.md` artifact that captures the chart spec, the SQL query, and the Altair chart code.

```text
/explore-data github_pipeline
```

```text
/explore-data github_pipeline -- what is the distribution of issues by label?
```

The skill uses the dlt MCP tools (`list_pipelines`, `list_tables`, `get_table_schema`, `execute_sql_query`) to inspect your data without you copying output manually. After each chart is planned, the coding agent will propose handing off to `/build-notebook`.

### `/build-notebook` — assemble and launch the dashboard

Reads the `analysis_plan.md` and assembles a marimo Python notebook with all planned charts, then validates and launches it:

```cli
uv run marimo edit <pipeline_name>_dashboard.py --no-token
```

The agents iterate over this loop: plan one chart with `/explore-data`, launch with `/build-notebook`, then add the next chart. Each re-invocation of `/explore-data` appends a new chart to the plan and `/build-notebook` regenerates the full notebook.

### Anatomy of the data-exploration toolkit

```mermaid
stateDiagram-v2
    explore: explore-data
    build: build-notebook

    [*] --> explore
    explore --> build: chart planned
    build --> explore: add another chart
    build --> [*]: done
```

## Transform your data

The **transformations** toolkit starts from your source data and your stated business goals, and **derives the model from an ontology** — a formal description of the business entities and relationships that exist across your sources.

The process moves through four stages: annotating sources with business concepts, building an entity graph (ontology), generating a Kimball-style Canonical Data Model (CDM), and finally writing the code that builds the model. At each stage the assistant confirms decisions with you before proceeding, so the resulting model reflects your domain — not a generic template.

The first three stages are the same whatever builds the model. For the last stage, the toolkit has two engines, and the assistant asks which one to use unless you already said so:

| Engine                    | Output                                                                                                      |
| ------------------------- | ----------------------------------------------------------------------------------------------------------- |
| `@dlt.hub.transformation` | a script of transformation functions, powered by ibis, that populates the CDM from your raw pipeline tables |
| dbt                       | a dbt project, and a script that runs it with `dlthub.dbt.run`                                              |

### `/annotate-sources` — map tables to business concepts

The first step maps your source tables to canonical business entities (e.g. `Person`, `Company`, `Event`). The assistant:

1. Confirms your pipeline names via `list_pipelines` and exports schemas as DBML files under `.dlthub/ontology/<cdm-name>/`
2. Proposes core business entities that match your stated use cases
3. Maps each source table to an entity and confirms with you
4. Identifies **natural keys** — columns like `email` that link the same entity across multiple source systems

```text
/annotate-sources hubspot, luma -- track event attendance and link contacts to companies
```

All decisions are recorded in `.dlthub/ontology/<cdm-name>/taxonomy.json` and the annotated DBML files.

### `/create-ontology` — build the entity graph

Translates the confirmed source annotations into a formal entity graph in [Graph ISON](https://graph.ison.dev/) format. For each concept it:

- Collects all contributing columns across all source tables
- Resolves cross-source attribute conflicts using the natural key strategy you confirm
- Defines relationships (`BELONGS_TO`, `ATTENDED`, `STITCHED_BY`) between entities
- Flags semantic gaps where a use case requires data that no source table provides

Output: `.dlthub/ontology/<cdm-name>/ontology.ison` + a human-readable `.dlthub/ontology/<cdm-name>/ontology.md` summary.

### `/generate-cdm` — design the dimensional model

Translates the ontology into an implementation-ready CDM schema using Kimball principles:

- Classifies entities as **dimension** or **fact** tables
- Defines an explicit grain for every fact table ("one row per person per event attended")
- Adds surrogate keys, SCD type assignments, and sentinel rows (no NULL foreign keys)
- Writes the schema to `.dlthub/ontology/<cdm-name>/CDM.dbml`

### `/create-transformation` — write the transformation code

Generates `@dlt.hub.transformation` functions that map your source tables to CDM entities using ibis:

```py notype
import dlt
import ibis

@dlt.source
def person_interactions_to_cdm():
    yield dim_person
    yield dim_company
    yield dim_event
    yield fact_event_attendance

@dlt.hub.transformation(write_disposition="replace")
def dim_person(dataset: dlt.Dataset):
    contacts = dataset["hubspot__contacts"].to_ibis()
    guests   = dataset["luma__guests"].to_ibis()
    ...
```

The output script follows naming conventions based on business domain, not source system names (e.g. `person_interactions_to_cdm.py`).

When a transformation fails or drops columns, `/debug-transformation` finds the cause, for example a SQL dialect error on another destination, and fixes the transformation.

### `/create-dbt-models` — build the model as a dbt project

Writes a dbt project with staging, intermediate, and mart models for the CDM, and runs it with [`dlthub.dbt.run`](run-dbt-projects.md) on the destination of your pipeline. Ask for dbt when you ask for the model:

```text
Now design a data model for this shop and build it as dbt models.
```

After the CDM is confirmed, the assistant:

1. Plans staging, intermediate, and mart models, checks the grain and keys against your data, and asks you to confirm.
2. Shows you the files and the run script before it writes them.
3. Adds `dlthub[dbt]` and the dbt adapter to `pyproject.toml`, and runs the project.
4. Validates the models with `dlt.dataset()`.

For example, for shop data loaded into the dataset `shop_raw` on DuckDB, the toolkit designs the CDM `shop_sales`, writes the dbt project to `dbt_shop_sales/`, and writes a run script, `transformations/shop_sales_dbt.py`:

```py notype
import dlt
import dlthub.dbt

# the models and their sources must be in the same DuckDB file
DESTINATION = dlt.destinations.duckdb("shop.duckdb")
SOURCE_DATASET = "shop_raw"

# at the module level, so that a job can run the same pipeline
dbt_pipeline = dlt.pipeline("shop_sales_dbt", destination=DESTINATION, dataset_name="shop_sales")


def run_shop_sales_dbt() -> None:
    outcome = dlthub.dbt.run(
        dbt_pipeline,
        project_dir="dbt_shop_sales",
        source_dataset=dlt.dataset(DESTINATION, SOURCE_DATASET),
        raise_on_error=False,
        count_rows=True,  # DuckDB reports no row counts
    )
    print(outcome.trace)
    if not outcome.succeeded:
        raise outcome.error


if __name__ == "__main__":
    run_shop_sales_dbt()
```

The script has no `profiles.yml`. dbt runs on the destination of `dbt_pipeline`, reads its sources from `shop_raw`, and builds the models in the dataset of the pipeline, `shop_sales`. The run is reported as a run of `dbt_pipeline`, so it shows up next to your pipeline runs.

Run the models again with the run script:

```cli
uv run python transformations/shop_sales_dbt.py
```

See [Run dbt projects in jobs](run-dbt-projects.md) for how `dlthub.dbt.run` connects dbt to your destination, and how to [read the models](run-dbt-projects.md#read-the-models).

:::note
The `dbt` extra of `dlthub` doesn't install on Python 3.14 yet. Before you ask for dbt models, pin Python 3.13 in your workspace with `uv python pin 3.13`, and lower `requires-python` in `pyproject.toml` if it excludes 3.13.
:::

Without a CDM, `/create-dbt-models` plans the marts from your business prompt. It then tells you that the model wasn't designed first, and offers `/annotate-sources`.

When a dbt run fails, `/debug-dbt-run` finds the cause in the output of the run and in the logs of dbt, reproduces a failed model on your destination, and fixes the project. It asks you before a full refresh that rebuilds tables.

### Anatomy of the transformations toolkit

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

## Results

By the end of this guide you should have:

- An interactive marimo notebook with Altair charts built from your pipeline data
- An annotated source schema and taxonomy mapping raw tables to business concepts
- A Kimball Canonical Data Model in DBML format
- A working `@dlt.hub.transformation` script, or a dbt project and its run script, that populates the CDM

Next steps:

- [Deploy and schedule your pipeline](../ingestion/rest-api-source.md#handover-to-other-toolkits) with the `dlthub-platform` toolkit
- [Replace the local destination with your data warehouse](../../walkthroughs/share-a-dataset.md)
- Run the model right after each ingestion: [transformations in jobs](run-in-jobs.md) or [dbt projects in jobs](run-dbt-projects.md)
