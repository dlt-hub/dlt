/**
 * Creating a sidebar enables you to:
 - create an ordered group of docs
 - render a sidebar for each doc of that group
 - provide next/previous navigation

 The sidebars can be generated from the filesystem, or explicitly defined here.

 Create as many sidebars as you want.
 */

// @ts-check
const fs = require("node:fs");

/** @type {import('@docusaurus/plugin-content-docs').SidebarsConfig} */
const sidebars = {
  docsSidebar: [
    {
      type: "category",
      label: "Getting started",
      items: [
        { type: "doc", id: "intro", label: "dlt" },
        "reference/installation",
        {
          type: "category",
          label: "Quickstart",
          items: [
            {
              type: "doc",
              id: "tutorial/rest-api",
              label: "REST API",
            },
            {
              type: "doc",
              id: "tutorial/sql-database",
              label: "SQL database",
            },
            {
              type: "doc",
              id: "tutorial/filesystem",
              label: "Object store & filesystem",
            },
            {
              type: "doc",
              id: "tutorial/load-data-from-an-api",
              label: "Custom Python sources",
            },
            {
              type: "doc",
              id: "walkthroughs/run-a-pipeline",
              label: "Run & troubleshoot a pipeline",
            },
          ],
        },
        {
          type: "category",
          label: "Release highlights",
          link: {
            type: "generated-index",
            title: "Release highlights",
            slug: "/release-highlights",
            keywords: ["release notes", "release highlights"],
          },
          items: [
            { type: "doc", id: "release-notes/1.33", label: "1.33" },
            { type: "doc", id: "release-notes/1.32", label: "1.32" },
            { type: "doc", id: "release-notes/1.31", label: "1.31" },
            { type: "doc", id: "release-notes/1.30", label: "1.30" },
            { type: "doc", id: "release-notes/1.29", label: "1.29" },
            { type: "doc", id: "release-notes/1.28", label: "1.28" },
            { type: "doc", id: "release-notes/1.27", label: "1.27" },
            { type: "doc", id: "release-notes/1.26", label: "1.26" },
            { type: "doc", id: "release-notes/1.25", label: "1.25" },
            { type: "doc", id: "release-notes/1.24", label: "1.24" },
            { type: "doc", id: "release-notes/1.23", label: "1.23" },
            { type: "doc", id: "release-notes/1.22", label: "1.22" },
            { type: "doc", id: "release-notes/1.21.2", label: "1.21.2" },
            { type: "doc", id: "release-notes/1.19", label: "1.19" },
            { type: "doc", id: "release-notes/1.18", label: "1.18" },
            { type: "doc", id: "release-notes/1.17", label: "1.17" },
            { type: "doc", id: "release-notes/1.16", label: "1.16" },
            { type: "doc", id: "release-notes/1.15", label: "1.15" },
            { type: "doc", id: "release-notes/1.13-1.14", label: "1.13-1.14" },
            { type: "doc", id: "release-notes/1.12.1", label: "1.12.1" },
          ],
        },
      ],
    },
    {
      type: "category",
      label: "Core concepts",
      items: [
        {
          type: "doc",
          id: "reference/explainers/how-dlt-works",
          label: "Overview",
        },
        "general-usage/glossary",
        "general-usage/source",
        "general-usage/resource",
        "general-usage/pipeline",
        "general-usage/destination",
        {
          type: "doc",
          id: "general-usage/dataset-access/dataset",
          label: "Dataset",
        },
        "general-usage/state",
        "general-usage/schema",
      ],
    },
    {
      type: "category",
      label: "Sources",
      items: [
        {
          type: "link",
          label: "11,000+ AI Context assets",
          description: "Build a custom dlt REST API source with your agent",
          href: "https://dlthub.com/context",
        },
        {
          type: "category",
          label: "REST API",
          description: "Load data from any REST API",
          link: {
            type: "doc",
            id: "dlt-ecosystem/verified-sources/rest_api/index",
          },
          items: [
            {
              type: "doc",
              id: "dlt-ecosystem/verified-sources/rest_api/basic",
              label: "Basic",
            },
            {
              type: "doc",
              id: "dlt-ecosystem/verified-sources/rest_api/advanced",
              label: "Advanced",
            },
            "dlt-ecosystem/verified-sources/openapi-generator",
          ],
        },
        {
          type: "category",
          label: "SQL database",
          description: "PostgreSQL, MySQL, MS SQL, BigQuery, Redshift, and more",
          link: {
            type: "doc",
            id: "dlt-ecosystem/verified-sources/sql_database/index",
          },
          items: [
            "dlt-ecosystem/verified-sources/sql_database/setup",
            "dlt-ecosystem/verified-sources/sql_database/configuration",
            "dlt-ecosystem/verified-sources/sql_database/usage",
            "dlt-ecosystem/verified-sources/sql_database/troubleshooting",
            "dlt-ecosystem/verified-sources/sql_database/advanced",
            "walkthroughs/add-incremental-configuration",
          ],
        },
        {
          type: "doc",
          id: "dlt-ecosystem/verified-sources/filesystem/index",
          label: "Object store & filesystem",
        },
        "dlt-ecosystem/verified-sources/arrow-pandas",
        {
          type: "category",
          label: "Verified sources",
          description: "Verified sources maintained by dltHub and the community",
          link: {
            type: "doc",
            id: "dlt-ecosystem/verified-sources/index",
          },
          items: [
            "dlt-ecosystem/verified-sources/airtable",
            "dlt-ecosystem/verified-sources/amazon_kinesis",
            "dlt-ecosystem/verified-sources/asana",
            "dlt-ecosystem/verified-sources/chess",
            "dlt-ecosystem/verified-sources/facebook_ads",
            "dlt-ecosystem/verified-sources/freshdesk",
            "dlt-ecosystem/verified-sources/github",
            "dlt-ecosystem/verified-sources/google_ads",
            "dlt-ecosystem/verified-sources/google_analytics",
            "dlt-ecosystem/verified-sources/google_sheets",
            "dlt-ecosystem/verified-sources/hubspot",
            "dlt-ecosystem/verified-sources/inbox",
            "dlt-ecosystem/verified-sources/jira",
            "dlt-ecosystem/verified-sources/kafka",
            "dlt-ecosystem/verified-sources/matomo",
            "dlt-ecosystem/verified-sources/mongodb",
            "dlt-ecosystem/verified-sources/mux",
            "dlt-ecosystem/verified-sources/notion",
            "dlt-ecosystem/verified-sources/personio",
            "dlt-ecosystem/verified-sources/pg_replication",
            "dlt-ecosystem/verified-sources/pipedrive",
            "dlt-ecosystem/verified-sources/salesforce",
            "dlt-ecosystem/verified-sources/scrapy",
            "dlt-ecosystem/verified-sources/servicenow",
            "dlt-ecosystem/verified-sources/sharepoint",
            "dlt-ecosystem/verified-sources/shopify",
            "dlt-ecosystem/verified-sources/slack",
            "dlt-ecosystem/verified-sources/strapi",
            "dlt-ecosystem/verified-sources/stripe",
            "dlt-ecosystem/verified-sources/workable",
            "dlt-ecosystem/verified-sources/zendesk",
          ],
        },
      ],
    },
    {
      type: "category",
      label: "Destinations",
      items: [
        {
          type: "doc",
          id: "dlt-ecosystem/destinations/index",
          label: "Overview",
        },
        "dlt-ecosystem/destinations/filesystem",
        "dlt-ecosystem/destinations/sqlalchemy",
        "dlt-ecosystem/destinations/athena",
        "dlt-ecosystem/destinations/bigquery",
        "dlt-ecosystem/destinations/clickhouse",
        "dlt-ecosystem/destinations/databricks",
        "dlt-ecosystem/destinations/delta-iceberg",
        "dlt-ecosystem/destinations/dremio",
        "dlt-ecosystem/destinations/duckdb",
        "dlt-ecosystem/destinations/ducklake",
        "dlt-ecosystem/destinations/huggingface",
        "dlt-ecosystem/destinations/iceberg",
        "dlt-ecosystem/destinations/lance",
        "dlt-ecosystem/destinations/lancedb",
        "dlt-ecosystem/destinations/fabric",
        "dlt-ecosystem/destinations/mssql",
        "dlt-ecosystem/destinations/motherduck",
        "dlt-ecosystem/destinations/postgres",
        "dlt-ecosystem/destinations/redshift",
        "dlt-ecosystem/destinations/snowflake",
        "dlt-ecosystem/destinations/synapse",
        "dlt-ecosystem/destinations/qdrant",
        "dlt-ecosystem/destinations/weaviate",
        "dlt-ecosystem/destinations/destination",
        "dlt-ecosystem/destinations/community-destinations",
      ],
    },
    {
      type: "category",
      label: "Configuration & secrets",
      link: {
        type: "doc",
        id: "general-usage/credentials/index",
      },
      items: [
        "general-usage/credentials/setup",
        "general-usage/credentials/advanced",
        "general-usage/credentials/vaults",
        "general-usage/credentials/complex_types",
        // Unsure item
        "walkthroughs/add_credentials",
      ],
    },
    {
      type: "category",
      label: "Load strategy",
      items: [
        {
          type: "doc",
          id: "general-usage/full-loading",
          label: "Full",
        },
        {
          type: "doc",
          id: "general-usage/merge-loading",
          label: "Merge",
        },
        {
          type: "category",
          label: "Incremental",
          items: [
            {
              type: "doc",
              id: "general-usage/incremental-loading",
              label: "Basic",
            },
            {
              type: "doc",
              id: "general-usage/incremental/cursor",
              label: "Cursor-based",
            },
            "general-usage/incremental/lag",
            {
              type: "doc",
              id: "general-usage/incremental/advanced-state",
              label: "State",
            },
            {
              type: "doc",
              id: "general-usage/incremental/troubleshooting",
              label: "Troubleshoot",
            },
          ],
        },
        "dlt-ecosystem/staging",
      ],
    },
    {
      type: "category",
      label: "Schema management",
      items: [
        "general-usage/schema-contracts",
        "general-usage/schema-evolution",
        {
          type: "doc",
          id: "general-usage/dataset-access/view-dlt-schema",
          label: "Export & visualize",
        },
        "general-usage/destination-tables",
        "walkthroughs/adjust-a-schema",
        "general-usage/naming-convention",
      ],
    },
    {
      type: "category",
      label: "Transformations",
      link: {
        type: "doc",
        id: "dlt-ecosystem/transformations/index",
      },
      items: [
        {
          type: "doc",
          id: "dlt-ecosystem/transformations/dlthub",
          label: "dltHub",
        },
        {
          type: "category",
          label: "Extract, Transform, Load (ETL)",
          items: [
            { type: "doc", id: "dlt-ecosystem/transformations/add-map", label: "Add column" },
            { type: "doc", id: "general-usage/customising-pipelines/renaming_columns", label: "Rename column" },
            { type: "doc", id: "general-usage/customising-pipelines/removing_columns", label: "Remove column" },
            {
              type: "doc",
              id: "general-usage/customising-pipelines/pseudonymizing_columns",
              label: "Pseudonymize values",
            },
            {
              type: "doc",
              id: "dlt-ecosystem/transformations/encryption",
              label: "Encrypt values",
            },
            {
              type: "category",
              label: "Data Enrichment",
              items: [
                "general-usage/data-enrichments/user_agent_device_data_enrichment",
                "general-usage/data-enrichments/currency_conversion_data_enrichment",
                "general-usage/data-enrichments/url-parser-data-enrichment",
              ],
            },
          ],
        },
        {
          type: "category",
          label: "Extract, Load, Transform (ELT)",
          items: [
            { type: "doc", id: "dlt-ecosystem/transformations/python", label: "Python" },
            { type: "doc", id: "dlt-ecosystem/transformations/sql", label: "SQL" },
            { type: "doc", id: "dlt-ecosystem/transformations/dbt/dbt", label: "dbt" },
            { type: "link", href: "https://sqlmesh.readthedocs.io/en/stable/integrations/dlt/", label: "SQLMesh" },
          ],
        },
      ],
    },
    {
      type: "category",
      label: "Data quality",
      items: [
        {
          type: "doc",
          id: "general-usage/data-quality-lifecycle",
          label: "Overview",
        },
        "general-usage/dataset-access/data-quality-dashboard",
      ],
    },
    {
      type: "category",
      label: "Deploy",
      link: {
        type: "doc",
        id: "walkthroughs/deploy-a-pipeline/index",
      },
      items: [
        {
          type: "doc",
          id: "running-in-production/running",
          label: "Adjust a pipeline for production",
        },
        {
          type: "doc",
          id: "walkthroughs/deploy-a-pipeline/deploy-with-dlthub",
          label: "dltHub",
        },
        {
          type: "category",
          label: "Snowflake",
          description: "How to run dlt in Snowflake.",
          items: [
            {
              id: "walkthroughs/run-in-snowflake/run-in-snowflake",
              type: "doc",
              label: "Run dlt",
            },
            {
              id: "walkthroughs/run-in-snowflake/database-connector-app",
              type: "doc",
              label: "Snowflake Native App",
            },
          ],
        },
        {
          type: "category",
          label: "Orchestrators",
          items: [
            {
              type: "doc",
              id: "walkthroughs/deploy-a-pipeline/orchestrate-with-dlthub",
              label: "dltHub",
            },
            {
              id: "walkthroughs/deploy-a-pipeline/deploy-with-github-actions",
              type: "doc",
              label: "GitHub Actions",
            },
            { type: "doc", id: "walkthroughs/deploy-a-pipeline/deploy-with-airflow-composer", label: "Airflow" },
            {
              type: "doc",
              id: "walkthroughs/deploy-a-pipeline/deploy-with-google-cloud-functions",
              label: "Google Cloud Functions",
            },
            {
              type: "doc",
              id: "walkthroughs/deploy-a-pipeline/deploy-with-google-cloud-run",
              label: "Google Cloud Run",
            },
            { type: "doc", id: "walkthroughs/deploy-a-pipeline/deploy-with-kestra", label: "Kestra" },
            { type: "doc", id: "walkthroughs/deploy-a-pipeline/deploy-with-dagster", label: "Dagster" },
            { type: "doc", id: "walkthroughs/deploy-a-pipeline/deploy-with-prefect", label: "Prefect" },
            { type: "doc", id: "walkthroughs/deploy-a-pipeline/deploy-with-modal", label: "Modal" },
            { type: "doc", id: "walkthroughs/deploy-a-pipeline/deploy-with-orchestra", label: "Orchestra" },
          ],
        },
      ],
    },
    {
      type: "doc",
      id: "reference/performance",
      label: "Performance",
    },
    {
      type: "category",
      label: "Reference",
      items: [
        "reference/command-line-interface",
        "reference/telemetry",
        "reference/frequently-asked-questions",
        {
          type: "doc",
          id: "dlt-ecosystem/file-formats",
          label: "File formats",
        },
      ],
    },
  ],
  hubSidebar: [
    {
      type: "category",
      label: "Getting started",
      items: [
        "hub/getting-started/introduction",
        "hub/getting-started/oss-and-dlthub",
        "hub/getting-started/installation",
        "hub/getting-started/onboarding",
        "hub/getting-started/agents",
        {
          type: "category",
          label: "Release highlights",
          link: {
            type: "generated-index",
            title: "Release highlights",
            slug: "/hub/release-highlights",
            keywords: ["release notes", "release highlights", "dlthub"],
          },
          items: [
            { type: "doc", id: "hub/release-notes/2026-11-27", label: "November 27, 2026" },
            { type: "doc", id: "hub/release-notes/2026-09-24", label: "September 24, 2026" },
            { type: "doc", id: "hub/release-notes/2026-08-31", label: "August 31, 2026" },
            { type: "doc", id: "hub/release-notes/2026-08-24", label: "August 24, 2026" },
          ],
        },
      ],
    },
    {
      type: "category",
      label: "AI Harness",
      items: [
        "hub/ai-harness/introduction",
        "hub/ai-harness/installation",
        "hub/ai-harness/toolkits",
        "hub/ai-harness/artifact-locations",
      ],
    },
    {
      type: "category",
      label: "Ingestion",
      items: [
        "hub/ingestion/init",
        "hub/ingestion/rest-api-source",
        "hub/ingestion/dashboard",
        "hub/ingestion/ms-sql",
        "hub/ingestion/playground",
        "hub/ingestion/delta",
        "hub/ingestion/iceberg",
        "hub/ingestion/snowflake-plus",
      ],
    },
    {
      type: "category",
      label: "Transformations",
      items: [
        "hub/transformations/index",
        "hub/transformations/run-in-jobs",
        "hub/transformations/dbt-runner-reference",
        "hub/transformations/run-dbt-projects",
        "hub/transformations/dbt-transformations",
        "hub/transformations/explore-and-transform",
      ],
    },
    {
      type: "category",
      label: "Pipeline operations",
      items: [
        "hub/pipeline-operations/overview",
        {
          type: "category",
          label: "Workspaces",
          items: [
            "hub/pipeline-operations/what-is-a-workspace",
            "hub/pipeline-operations/workspace-setup",
            "hub/pipeline-operations/playground-workspace",
          ],
        },
        "hub/pipeline-operations/profiles",
        "hub/pipeline-operations/secrets-management",
        "hub/pipeline-operations/environment-variables",
        "hub/pipeline-operations/deployments",
        "hub/pipeline-operations/dlthub-on-snowflake",
        "hub/pipeline-operations/triggers",
        "hub/pipeline-operations/job-configuration",
        "hub/pipeline-operations/monitoring",
      ],
    },
    {
      type: "category",
      label: "Data quality & governance",
      items: ["hub/data-quality/index", "hub/data-quality/lifecycle", "hub/data-quality/advanced"],
    },
    {
      type: "category",
      label: "Agents",
      items: [
        { type: "doc", id: "hub/agents/index", label: "Background agents" },
        { type: "doc", id: "hub/agents/agent-definitions", label: "Agent definitions" },
        { type: "doc", id: "hub/agents/job-inspector", label: "Job inspector agent" },
      ],
    },
    {
      type: "category",
      label: "Data Apps",
      items: [
        "hub/data-discovery/datasets",
        { type: "doc", id: "general-usage/dataset-access/marimo" },
        "hub/cookbook/build-streamlit-dashboard",
        "hub/data-apps/build-marimo-notebook",
      ],
    },
    {
      type: "category",
      label: "Notifications",
      items: ["hub/notifications/slack", "hub/notifications/email", "hub/notifications/usage"],
    },
    {
      type: "category",
      label: "Platform capabilities",
      items: [
        "hub/platform-capabilities/regions",
        "hub/platform-capabilities/users-and-roles",
        "hub/platform-capabilities/settings",
      ],
    },
    {
      type: "category",
      label: "Security and compliance",
      items: [
        { type: "doc", id: "hub/security/soc-2", label: "Overview" },
        {
          type: "link",
          label: "Trust Center",
          href: "https://app.eu.vanta.com/dlthub.com/trust/3kalag7qbkrdnr55t1fg2z",
        },
      ],
    },
    "hub/command-line-interface",
    {
      type: "category",
      label: "REST API reference",
      link: {
        type: "generated-index",
        title: "REST API reference",
        description: "Reference of the dltHub Runtime REST API",
        slug: "/hub/reference/api",
      },
      items: [
        "hub/reference/api/overview",
        "hub/reference/api/runtime-api",
        "hub/reference/api/dataplane-api",
        "hub/reference/api/logs-api",
        "hub/reference/api/telemetry-api",
      ],
    },
    // replaced by the generated category of all python sdk pages, see below
    "hub/reference/python-sdk/getting-started",
    "hub/license",
  ],
  cookbookSidebar: [
    {
      type: "category",
      label: "Cookbook",
      link: {
        type: "doc",
        id: "examples/index",
      },
      items: [
        "examples/arize_phoenix_export",
        "examples/backfill_in_chunks",
        "examples/chess_production",
        "examples/dlthub_cicd",
        "examples/connector_x_arrow",
        "examples/custom_config_provider",
        "examples/custom_destination_bigquery",
        "examples/custom_destination_lancedb",
        "examples/custom_naming",
        "examples/data_masking",
        "examples/google_sheets",
        "examples/incremental_loading",
        "examples/langfuse_export",
        "examples/logfire_telemetry_export",
        "examples/nested_data",
        "examples/partial_loading",
        "examples/partition_pruning",
        "examples/pdf_to_weaviate",
        "examples/postgres_to_postgres",
        "examples/propagate_hints",
        "examples/qdrant_zendesk",
        "examples/transformers",
        "walkthroughs/dispatch-to-multiple-tables",
        "walkthroughs/share-a-dataset",
        "walkthroughs/create-new-destination",
        "walkthroughs/zendesk-weaviate",
      ],
    },
  ],
  educationSidebar: [
    {
      type: "category",
      label: "Education",
      link: {
        type: "doc",
        id: "tutorial/education",
      },
      items: ["tutorial/fundamentals-course", "tutorial/advanced-course"],
    },
  ],
};

// inject api reference if it exists
if (fs.existsSync("./docs_processed/api_reference/sidebar.json")) {
  for (const item of sidebars.docsSidebar) {
    if (item.label === "Reference") {
      item.items.splice(0, 0, require("./docs_processed/api_reference/sidebar.json"));
    }
  }
}

// inject the python sdk reference pages, generated with their sidebar into docs_processed by the
// build and into docs by `make md-check`
const sdkSidebar = ["docs_processed", "docs"]
  .map((dir) => `./${dir}/hub/reference/python-sdk/sidebar.json`)
  .find((file) => fs.existsSync(file));
if (sdkSidebar) {
  const index = sidebars.hubSidebar.indexOf("hub/reference/python-sdk/getting-started");
  if (index < 0) {
    throw new Error("the python sdk placeholder is missing from hubSidebar");
  }
  sidebars.hubSidebar.splice(index, 1, require(sdkSidebar));
}

module.exports = sidebars;
