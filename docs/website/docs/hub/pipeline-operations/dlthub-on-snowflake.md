---
title: dltHub on Snowflake Container Services
description: Install the dltHub Snowflake Native App from its listing, set it up with the dltHub AI toolkit, and run your dlt pipelines on Snowpark Container Services
keywords: [snowflake, snowflake native app, snowpark container services, spcs, snowflake marketplace, listing, ai toolkit, data residency, api key, deployment, dlthub]
---
# dltHub on Snowflake Container Services

import ThemedImage from '@theme/ThemedImage';

:::note Public preview
dltHub on Snowflake is in public preview. To get access to the listing, contact us at [support@dlthub.com](mailto:support@dlthub.com).
:::

dltHub on Snowflake runs your dlt jobs inside your own Snowflake account, on Snowpark Container Services (SPCS). You [declare jobs](deployments.md#jobs-and-deployments) as in any dltHub workspace and deploy them to Snowflake instead of the dltHub platform. The compute, the data, the code, and the logs stay in your account.

This page takes you from installing the app from its Snowflake listing to your first deployed job. The recommended and easiest way is to let your coding agent guide you with the [dltHub AI toolkit for Snowflake](#1-install-the-ai-toolkit). Every step also lists the commands, so you can run them yourself.

## How it works

Three places are involved:

- **Your machine** holds your dlt workspace: the code, the configuration, and the `dlthub` CLI with the `dlthub-snowflake` package. Docker builds the container images here.
- **Your Snowflake account** holds the dltHub app, a Snowflake Native App that stores your environments and records every job run. It also holds the compute pool, the warehouse, and everything that you deploy.
- **dltHub** ([app.dlthub.com](https://app.dlthub.com)) is optional. It's only involved if you [link the app to your dltHub organization](#6-link-the-app-to-dlthub), for example to see your job runs there. The [data residency level](#data-residency-levels) decides what dltHub receives.

<div>
  <ThemedImage
    alt="Your machine deploys the dlt workspace to your Snowflake account. There, a Snowflake task starts a job service on the compute pool, which loads into your database. The dltHub app records the job runs and can send metadata to dltHub."
    sources={{
      light: 'https://storage.googleapis.com/dlt-blog-images/dlthub-on-snowflake-light.svg',
      dark: 'https://storage.googleapis.com/dlt-blog-images/dlthub-on-snowflake-dark.svg',
    }}
  />
</div>

Each batch job of your workspace becomes a Snowflake task. Each job run is a job service, a container that runs on the compute pool.

Only batch jobs run on Snowflake. Deploy skips notebooks, dashboards, apps, and MCP servers with a warning. Agent jobs are not tested on Snowflake yet.

## Data residency levels

The **data residency** level decides what leaves your Snowflake account. The admin sets the maximum for the app, and each workspace picks its own level up to that maximum. The compute, the data, the code, and the logs stay in your account at every level.

You unlock the levels as you follow the steps on this page:

| Level                | What leaves the account                                                            | What you get                                                                                                                                                         | How to unlock it                                                                                                            |
| -------------------- | ---------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------- |
| `isolated` (default) | Nothing about your jobs                                                            | Schedules, follow-up jobs, job runs, and logs, in Snowflake only. Runs that you start in dltHub are separate from the job runs on Snowflake                          | [Connect your workspace](#4-connect-your-workspace)                                                                         |
| `control_plane`      | The deployed versions of your jobs, and the start, end, and status of the job runs | Also: job runs in dltHub, [freshness checks](triggers.md#run-jobs-only-when-data-is-fresh), and [scheduler-driven intervals](triggers.md#scheduler-driven-intervals) | [Link the app to dltHub](#6-link-the-app-to-dlthub), then [switch your workspace to `control_plane`](#unlock-control_plane) |
| `observability`      | Also: the traces and schemas of the pipeline runs, and the job results             | Also: execution metrics, row counts, exceptions, schemas, and lineage in dltHub                                                                                      | With the app linked, [give the deployer role access and switch your workspace to `observability`](#unlock-observability)    |

Before you choose a level, note that:

- At `isolated`, a linked app still checks its key with dltHub at most once a day. If dltHub refuses the key, for example because it expired, no job run starts. If dltHub doesn't answer, job runs still start.
- At `isolated`, jobs that declare `freshness` can't be deployed.
- From `control_plane` up, a job run starts only if dltHub answers.
- At `observability`, exception messages and job results contain whatever your code writes into them.

## Who does what

| Step                                                              | Who                                                                | Snowflake role                         | How often          |
| ----------------------------------------------------------------- | ------------------------------------------------------------------ | -------------------------------------- | ------------------ |
| [1. Install the AI toolkit](#1-install-the-ai-toolkit)            | Everyone                                                           | None                                   | Once per workspace |
| [2. Install the app](#2-install-the-app-from-the-listing)         | Admin                                                              | `ACCOUNTADMIN`                         | Once per account   |
| [3. Set up the app](#3-set-up-the-app)                            | Admin                                                              | `ACCOUNTADMIN`                         | Once per account   |
| [4. Connect your workspace](#4-connect-your-workspace)            | Developer                                                          | Deployer role                          | Once per workspace |
| [5. Deploy and run](#5-deploy-and-run)                            | Developer                                                          | Deployer role                          | Any time           |
| [6. Link the app to dltHub](#6-link-the-app-to-dlthub) (optional) | Admin with an owner of the dltHub organization, then the developer | `ACCOUNTADMIN`, then the deployer role | Once per app       |

The **deployer role** is the Snowflake role that developers deploy with. It owns the tasks, secrets, and job services of a workspace, and the jobs run as this role. A role can deploy only after the admin has granted it access to the app, which happens in step 3.

:::warning
A job can do everything that its deployer role can do. This includes reading the secrets of every workspace that the role owns. Use a dedicated role for each workspace and environment, with only the access that your jobs need, and never `ACCOUNTADMIN`.
:::

The app also has its own roles: `ADMIN`, `WORKSPACE_DEPLOYER`, and `JOB_RUNNER`. They only control what a role can call in the app. Jobs don't run as `JOB_RUNNER`: a deployer role gets both `WORKSPACE_DEPLOYER` and `JOB_RUNNER`, and its jobs run as the deployer role. With these roles, a deployer role can read and close the job runs of every workspace of the app, so give access only to roles that you trust with all of them.

The owner of the app, which is the role that installed it, can grant the app roles. Another role can grant them only if it got them `WITH GRANT OPTION`. The admin decides which roles get access and grants it in [step 3](#grant-access-to-the-deployer-role).

## Prerequisites

Everyone needs on their machine:

- [uv](https://docs.astral.sh/uv/) and Python 3.11 or newer
- Docker with buildx 0.26 or newer. Images are built for `linux/amd64`, which is slow on Apple Silicon.
- The [Snowflake CLI](https://docs.snowflake.com/en/developer-guide/snowflake-cli/index) (`snow`)
- A dlt workspace. Developers need at least one job in `__deployment__.py`. See [Workspace setup](workspace-setup.md) and [Deployments](deployments.md#the-deployment-module).

### Prepare the database and the deployer role

The setup needs an existing database and a deployer role. To create new ones, run as `ACCOUNTADMIN`:

```sql
CREATE DATABASE IF NOT EXISTS ANALYTICS;
CREATE ROLE IF NOT EXISTS DLTHUB_DEPLOYER;
GRANT ROLE DLTHUB_DEPLOYER TO USER JANE;
GRANT USAGE ON WAREHOUSE COMPUTE_WH TO ROLE DLTHUB_DEPLOYER;
```

In production, give each environment its own database, because a deployer role can create any schema in the database of its environment. The app should be in the same Snowflake account as the data that you load.

### Add the Snowflake connections

Admins and developers each add a connection to `~/.snowflake/connections.toml`:

```toml
# for the admin
[admin]
account = "MYORG-MYACCOUNT"
user = "ADMIN_USER"
authenticator = "externalbrowser"
role = "ACCOUNTADMIN"
warehouse = "COMPUTE_WH"

# for the developer
[dlthub]
account = "MYORG-MYACCOUNT"
user = "JANE"
authenticator = "externalbrowser"
role = "DLTHUB_DEPLOYER"
warehouse = "COMPUTE_WH"
```

The developer connection must name a warehouse, because deploy runs its queries there.

Test the connection, and check that the admin connection points to the right account:

```sh
snow connection test -c dlthub
snow sql -c admin -q "select current_organization_name(), current_account_name();"
```

## 1. Install the AI toolkit

*For everyone.* The dltHub AI toolkit for Snowflake gives your coding agent the skills for every step on this page. The agent checks the current state, shows you what it will change, and asks before it changes anything in your account.

In your workspace, install the `dlthub-snowflake` package, which adds the `dlthub snowflake` commands, and then the toolkit:

```sh
uv add "dlthub-snowflake>=0.0.6a0"
uv run dlthub ai init --agent cortex
uv run dlthub ai toolkit install snowflake-platform --agent cortex
uv run dlthub ai toolkit install destination-snowflake --agent cortex
uv run dlthub ai status
```

`dlthub ai status` shows the installed toolkits and what is still missing. Restart your coding agent afterwards so that it loads the skills.

:::note
`dlthub-snowflake` is a pre-release and currently requires dlt 1.33. Its commands collide with those of `dlthub-client`, which the `hub` extra of dlt installs. If `dlthub ai status` warns about `dlthub-client`, replace `dlt[hub]` with `dlt[snowflake]`, add `dlthub` as a separate dependency, and run `uv sync`.
:::

### Choose your coding agent

We recommend [Cortex Code](https://docs.snowflake.com/en/user-guide/cortex-code/cortex-code), Snowflake's coding agent, because the toolkit is made for it. Claude Code works too: use `--agent claude` in the commands above. For other coding agents, see [AI Harness installation](../ai-harness/installation.md).

### Skills for each task

| Toolkit                 | What it covers                                                                               |
| ----------------------- | -------------------------------------------------------------------------------------------- |
| `snowflake-platform`    | App setup, workspace setup, deployment, job runs, logs, environments, and the link to dltHub |
| `destination-snowflake` | The data connection, loading, migrating tables, and semantic views                           |

Describe what you want to do, and your agent picks the right skill. You don't need to know the skill names, but you can use them to ask for a specific one:

| Who       | Task                                       | Skill                               |
| --------- | ------------------------------------------ | ----------------------------------- |
| Admin     | Install and set up the app                 | `admin-init-context-runner`         |
| Admin     | Link dltHub and set the data residency     | `admin-link-and-set-data-residency` |
| Admin     | Add environments and deployer roles        | `admin-add-environment-and-grants`  |
| Admin     | Upgrade the app and the package            | `admin-upgrade-context-runner`      |
| Developer | Connect the workspace                      | `setup-snowflake-workspace`         |
| Developer | Set up the connection to your data         | `setup-snowflake-data-connection`   |
| Developer | Deploy and run                             | `deploy-snowflake-workspace`        |
| Developer | Check job runs, logs, and failures         | `maintain-snowflake-jobs`           |
| Developer | Deploy to another environment              | `add-environment-to-snowflake`      |
| Developer | Use dltHub orchestration and observability | `connect-to-dlthub`                 |

## 2. Install the app from the listing

*For admins.* You do this step yourself in Snowsight, with the role `ACCOUNTADMIN`:

1. Open the dltHub listing in your Snowflake account and select **Get**.
2. Select a warehouse for the installation.
3. Keep the default **Application name**, `DLTHUB_ON_SNOWPARK_CONTAINER_SERVICES`, unless it's already taken.
4. Select **Get** to install the app.

To check the installation, run `SHOW APPLICATIONS;`. The app is listed with its listing as the source.

:::note
If you chose another application name, add `--app <name>` to every `admin` command on this page. Developers set the name as `dlthub_app` in step 4. The names of the objects that the setup creates then get a suffix.
:::

## 3. Set up the app

*For admins.* This step creates everything that jobs need in the default environment, `prod`, and grants the deployer role access to it. Nothing changes until you have reviewed the SQL and run the command, or approved it in your coding agent.

**With your coding agent**, ask:

```text
Use the admin-init-context-runner skill to set up the dltHub app in my Snowflake account.
My admin connection is "admin", the database is ANALYTICS, and the deployer role is DLTHUB_DEPLOYER.
```

**With the CLI**, look at the status first. It changes nothing, and its **Next steps** tell you what to run:

```sh
uv run dlthub snowflake admin status --connection admin
```

On a new installation, it says that `prod` is not set up. Preview the setup with `--dry-run`, which only writes the SQL to a folder:

```sh
uv run dlthub snowflake admin init --connection admin \
  --database ANALYTICS \
  --deployer-role DLTHUB_DEPLOYER \
  --data-residency isolated \
  --dry-run
```

Then run the same command without `--dry-run`. It also builds the base image and pushes it to your account, which can take several minutes. The command shows when each step starts and ends, but not the output of Docker.

:::note
With the [data residency level](#data-residency-levels) `isolated`, the app isn't linked to dltHub, and its page in Snowsight says so. This is expected. You can [link it later, in step 6](#6-link-the-app-to-dlthub).
:::

### What the setup creates

| Object                      | Name                        | Purpose                                                                |
| --------------------------- | --------------------------- | ---------------------------------------------------------------------- |
| Schema                      | `ANALYTICS.DLTHUB_ENV_PROD` | Holds the image repository and the network rules                       |
| Image repository            | `IMAGES` in this schema     | Stores the base image and the workspace images                         |
| Compute pool                | `DLTHUB_PROD_POOL`          | Runs the job services                                                  |
| Warehouse                   | `DLTHUB_PROD_WH`            | Runs the tasks, the procedures of the app, and the queries of the jobs |
| External access integration | `DLTHUB_PROD_ACCESS`        | Lets jobs reach any host on port 443                                   |

The compute pool and the warehouse start suspended and are billed only while they run. The compute pool grows to 10 nodes at most. The setup doesn't limit the total cost, so consider a [Snowflake budget](https://docs.snowflake.com/en/user-guide/budgets) and a resource monitor.

To keep the errors of failed job services in your event table, set the log level once per database:

```sql
ALTER DATABASE ANALYTICS SET LOG_LEVEL = ERROR;
```

### Grant access to the deployer role

You decide which role can deploy. `admin init` grants access only to the roles that you name with `--deployer-role`, and it runs the grants over your own admin connection. The role can then:

- use the app: connect workspaces, start and close job runs, and read their history
- create schemas in the database of the environment, and run tasks
- use the compute pool, the warehouse, the network integrations, and the image repository of the environment

### Check the SQL before you run it

Every `admin` command that changes your account has the option `--dry-run`. It runs nothing in Snowflake, writes the SQL to a folder, and prints the path:

```sh
uv run dlthub snowflake admin grant prod --deployer-role DLTHUB_DEPLOYER --dry-run
```

```text
grants: 10 statement(s)

dry run: did not grant ... to DLTHUB_DEPLOYER. SQL: /tmp/dlthub_admin_96chizmg/sql
```

A dry run doesn't read your account. Where the command takes a name from the app, the SQL has a placeholder, for example `<COMPUTE POOL OF ENVIRONMENT PROD>`.

To run the grants yourself, leave out `--deployer-role` in `admin init`. After the setup, replace the placeholders in the SQL of `admin grant` and run it in Snowsight. Leave out the grant on the data plane integration until you [link the app to dltHub](#6-link-the-app-to-dlthub), because the integration doesn't exist before that.

### Give more roles access

To let another role deploy to `prod`, grant it the same access:

```sh
uv run dlthub snowflake admin grant prod --connection admin --deployer-role <role>
```

### Add more environments

Each [environment](profiles.md#how-environments-work) has its own compute pool, warehouse, and integration. To add one, for example `staging`, set it up and grant a role access to it:

```sh
uv run dlthub snowflake admin environment add staging --connection admin --database <database>
uv run dlthub snowflake admin grant staging --connection admin --deployer-role <role>
```

Developers then add the environment to their workspace with `uv run dlthub profile add-environment staging` and deploy to it with `--environment staging`.

## 4. Connect your workspace

*For developers.* Get the name of the deployer role and the environment from your admin. You don't need a dltHub account or an API key for this step: a new workspace runs at the [data residency level](#data-residency-levels) `isolated`, only in Snowflake.

**With your coding agent**, ask:

```text
Use the setup-snowflake-workspace skill to connect this workspace to the dltHub app in Snowflake.
My Snowflake connection is "dlthub".
```

**With the CLI**, name the workspace and the Snowflake connection in `.dlt/config.toml`:

```toml
[workspace.settings]
name = "my_workspace"

[snowflake.deploy]
connection_name = "dlthub"
# only if the app doesn't have the default name
# dlthub_app = "<name>"
```

Then connect the workspace and check the result:

```sh
uv run dlthub snowflake info
```

This shows where the workspace deploys to: the environment, the data residency, the compute pool, the warehouse, and the secrets. Your jobs go to a schema named after the workspace, here `ANALYTICS.DLTHUB_MY_WORKSPACE`. The command also writes the workspace ID to `.dlt/config.toml`. Commit this file so that your team deploys to the same place.

:::tip Level unlocked: `isolated`
Your workspace is connected and can run jobs in Snowflake only. To unlock the next level, [link the app to dltHub](#6-link-the-app-to-dlthub).
:::

### Set up the connection to your data

With your coding agent, use the `setup-snowflake-data-connection` skill.

To set it up yourself, define a Snowflake destination without credentials in `.dlt/prod.config.toml`:

```toml
[destination.warehouse]
destination_type = "snowflake"
```

Use it in your pipeline with `destination="warehouse"`. On Snowflake, the job connects as the deployer role and loads into the database of the environment, so you don't need to store a Snowflake password or key.

### Add your secrets

You don't create Snowflake secrets by hand. Keep the credentials of your sources in `.dlt/prod.secrets.toml`, as described in [Profiles](profiles.md#settings-files), and don't commit this file.

Each deploy stores the file as a Snowflake secret in the schema of the workspace, for example `DLTHUB_PROD_SECRETS_TOML`. Your jobs read it when they run. The container image and the deployment files never contain your secrets.

:::warning
Deploy also stores the shared `.dlt/secrets.toml` as a Snowflake secret, and the secrets files of the other profiles of the environment. Keep credentials that only your machine needs in `.dlt/dev.secrets.toml`. Deploy never sends the files of local profiles.
:::

To see the names of the stored secrets, run:

```sh
uv run dlthub snowflake secrets list
```

To change a secret, edit the file and deploy again.

Jobs that only read data run with the `access` profile. If your workspace has such jobs, add the profile with `uv run dlthub profile add access`.

## 5. Deploy and run

*For developers.*

**With your coding agent**, ask:

```text
Use the prepare-deployment skill to check this workspace, then deploy it to Snowflake with new schedules paused
and run my first job.
```

**With the CLI**, preview the deployment. The plan lists the new, updated, and archived jobs, their triggers, the secrets, and the image:

```sh
uv run dlthub snowflake deploy --dry-run
```

Then deploy. With `--paused`, the schedules of new jobs don't start yet, so you can test the jobs first:

```sh
uv run dlthub snowflake deploy --paused
```

Deploy builds and pushes the image of your workspace, stores the secrets, and creates or updates one Snowflake task for each batch job. The first time, this can take several minutes.

Run a job and follow its logs:

```sh
uv run dlthub snowflake run <job> -f
```

`run` deploys your current local code first and keeps the schedules of new jobs paused. To start a job as it is already deployed, use `uv run dlthub snowflake trigger <job> -f`.

The first run takes about a minute longer, because the compute pool has to start. When the run succeeds, start the schedule of the job:

```sh
uv run dlthub snowflake job resume <job>
```

Deploy writes a Dockerfile, which you can change, and a record of each deployment to `.dlthub/snowflake/deploy/`. Commit this folder.

### Monitor your jobs

With your coding agent, use the `maintain-snowflake-jobs` skill, for example to find out why a job failed. The commands are:

| Command                                            | What it does                                            |
| -------------------------------------------------- | ------------------------------------------------------- |
| `dlthub snowflake job list`                        | Lists the jobs with their schedule and latest run       |
| `dlthub snowflake job-runs list`                   | Lists the latest job runs                               |
| `dlthub snowflake job-runs info <run_id>`          | Shows the details of a job run, with links to Snowsight |
| `dlthub snowflake logs <run_id or job>`            | Prints the logs of a job run                            |
| `dlthub snowflake job pause <job>`                 | Pauses the schedule of a job                            |
| `dlthub snowflake job-runs cancel <run_id or job>` | Cancels a job run                                       |

At `isolated`, nobody is notified when a job fails, so check `job list` regularly. To see the job runs in dltHub too, [link the app](#6-link-the-app-to-dlthub).

## 6. Link the app to dltHub

*For admins and developers, optional.* Your jobs already run without this step. Link the app to your dltHub organization to unlock the [data residency levels](#data-residency-levels) `control_plane` and `observability`. You need an **API key from an owner of the dltHub organization**.

If you want to keep everything in Snowflake, skip this step and stay at `isolated`.

:::note
An app links one dltHub organization for good. To link another one, you have to install the app again.
:::

### Create a dltHub API key

An **owner** of the dltHub organization creates the key:

1. Sign in to [app.dlthub.com](https://app.dlthub.com).
2. Open the user menu in the sidebar, go to the user settings, and select **API keys**.
3. Create a key and choose when it expires, after 365 days at most.
4. Copy the key right away. It starts with `dlt_u_`, and dltHub shows it only once.

Use a personal [API key](../platform-capabilities/settings.md#api-keys). A workspace API key, which starts with `dlt_sa_`, can't link the app.

:::warning
Note the date when the key expires. After that, the job runs of every workspace of the app stop starting, also at `isolated`, until an admin replaces the key.
:::

### Add the API key to the app

The admin adds the key in Snowsight, with the role `ACCOUNTADMIN`:

1. In the navigation menu, select **Apps**, then the dltHub app.
2. Open the **Configurations** tab.
3. At **dltHub organization key**, select **Review**. To replace an existing key, select **Update**.
4. Paste the key into **Value** and select **Save**.

Never put the key into a chat with your coding agent, a command option, a file, or an environment variable. If you prefer the terminal, skip this section: `admin connect` in the next section asks for the key and doesn't display it.

### Link the organization

**With your coding agent**, ask:

```text
Use the admin-link-and-set-data-residency skill to link the dltHub app to our dltHub organization.
My admin connection is "admin", and the maximum data residency is observability.
The API key is already in the app.
```

**With the CLI**, preview the link with the highest level that workspaces may use:

```sh
uv run dlthub snowflake admin connect --connection admin \
  --data-residency observability \
  --dry-run
```

Then run the same command without `--dry-run`. It allows the app to connect to dltHub, links the organization of the key, and sets the maximum level. It also creates a network integration for every environment, `DLTHUB_PROD_DATAPLANE` for `prod`.

If the owner of the key belongs to several dltHub organizations, the command fails and lists their IDs. Run it again with `--organization-id <id>`.

To check the link, run `admin status` again. It shows the maximum level, that the key is set, and the linked organization.

The link makes the higher levels available, but it changes nothing for your jobs yet. Each workspace stays at `isolated` until its developer switches it to [`control_plane`](#unlock-control_plane) or [`observability`](#unlock-observability).

### Unlock `control_plane`

*For developers.* At this level, dltHub receives the deployed versions of your jobs and the start, end, and status of the job runs. You see the job runs in [app.dlthub.com](https://app.dlthub.com), with the same run ID, and can use freshness checks and scheduler-driven intervals.

**With your coding agent**, ask:

```text
Use the connect-to-dlthub skill to raise the data residency of this workspace to control_plane in prod.
```

**To do it yourself**, set the level in `.dlt/prod.config.toml`:

```toml
[snowflake.deploy]
data_residency = "control_plane"
```

Then preview the change and deploy again:

```sh
uv run dlthub snowflake deploy --dry-run
uv run dlthub snowflake deploy
```

The new level applies as soon as a command connects the workspace, even `deploy --dry-run` or `info`.

:::tip Level unlocked: `control_plane`
Your next job run also appears in dltHub. To see what happens inside your pipelines, [unlock `observability`](#unlock-observability).
:::

### Unlock `observability`

*For admins and developers.* At this level, dltHub also shows what happened inside each pipeline run: the execution metrics, row counts, exceptions, schemas, and lineage. For this, dlt sends the following from the job service to dltHub:

- the trace of each pipeline run, which includes the configuration values that the run used, with secret values replaced by `<secret>`
- the schemas of the pipeline
- the results that your jobs return

The rows that you load and the logs stay in Snowflake. You can go to this level directly from `isolated`, because it includes everything from `control_plane`.

1. **The admin** checks with `admin status` that the maximum level of the app is `observability`. If it's lower, run the `admin connect` command from [Link the organization](#link-the-organization) again with `--data-residency observability`.
2. **The admin** gives every deployer role access to the network integration that `admin connect` created. Without it, deploy stops at this level:

   ```sh
   uv run dlthub snowflake admin grant prod --connection admin --deployer-role DLTHUB_DEPLOYER
   ```

3. **The developer** sets the level in `.dlt/prod.config.toml`:

   ```toml
   [snowflake.deploy]
   data_residency = "observability"
   ```

4. **The developer** deploys again:

   ```sh
   uv run dlthub snowflake deploy --dry-run
   uv run dlthub snowflake deploy
   ```

With a coding agent, the admin uses the `admin-link-and-set-data-residency` skill for the first two steps, and the developer uses the `connect-to-dlthub` skill for the last two.

:::tip Level unlocked: `observability`
After the next job run, open the run in [app.dlthub.com](https://app.dlthub.com) to see its pipeline runs. See [Monitoring](monitoring.md) for what you find there.
:::

## What accesses what

- **The task** belongs to the deployer role. It runs on the warehouse and calls a procedure in the schema of the workspace, which starts the job service on the compute pool.
- **The job service** runs as the deployer role. It pulls the workspace image from the image repository and reads the secrets of the workspace. It reaches the internet only through its external access integrations.
- **The app** stores the settings of the environments and records the job runs. It has no compute of its own and starts no containers.
- **dltHub** gets nothing about your jobs at `isolated`. From `control_plane` up, every job run starts with a call to dltHub.
- **The logs** of the job services never leave Snowflake.

## Upgrade

*For admins.* With your coding agent, use the `admin-upgrade-context-runner` skill. It guides you through the upgrade and the steps after it.

Snowflake upgrades the app automatically when dltHub releases a new version. A job run in progress can fail during an upgrade. To upgrade at a time when no job runs, run as the owner of the app:

```sql
ALTER APPLICATION DLTHUB_ON_SNOWPARK_CONTAINER_SERVICES UPGRADE;
```

To upgrade the package, run this in every workspace, and wherever you run the `admin` commands:

```sh
uv sync --upgrade-package dlthub-snowflake
```

Each version of the package has its own base image. After a package upgrade, push it for every environment:

```sh
uv run dlthub snowflake admin environment add prod --connection admin
```

The app and the package must be compatible. If they aren't, `admin status` tells you which one to upgrade.

## Troubleshooting

Start with `uv run dlthub snowflake admin status` for problems with the app, and with `uv run dlthub snowflake info` for problems with a workspace. Your coding agent can run both and explain the result.

| Problem                                                       | Solution                                                                                                                                                                      |
| ------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `invalid choice: 'snowflake'`                                 | Install `dlthub-snowflake` in the workspace, as in [step 1](#1-install-the-ai-toolkit).                                                                                       |
| `Toolkit snowflake-platform is not available for ...`         | Use Cortex Code or Claude Code, or add `--see-all` to the command. See [Choose your coding agent](#choose-your-coding-agent).                                                 |
| The agent doesn't have the Snowflake tools                    | Run `uv run dlthub ai status`, or ask your agent to. If the workspace MCP server is missing, the output shows the command that adds it.                                       |
| The Snowflake connection has no `warehouse`                   | Add `warehouse` to the connection in `~/.snowflake/connections.toml`.                                                                                                         |
| `role ... cannot call GET_WORKSPACE of the dltHub app`        | Ask an admin to run [`admin grant`](#give-more-roles-access) for the role.                                                                                                    |
| `Unknown user-defined function ...CORE.GET_ENVIRONMENTS`      | The app is too old for the package. Run `admin status`, then [upgrade](#upgrade) the app.                                                                                     |
| `environment ... is not set up in the dltHub app`             | Ask an admin to [set up the environment](#add-more-environments). If the app has another name, check `dlthub_app` in `.dlt/config.toml`.                                      |
| The app says that it's not connected to a dltHub organization | This is expected at `isolated`. To link it, follow [step 6](#6-link-the-app-to-dlthub).                                                                                       |
| The **Configurations** tab of the app shows nothing to edit   | Switch to the role that installed the app, for example `ACCOUNTADMIN`.                                                                                                        |
| `the organization key belongs to multiple organizations`      | Run `admin connect` again with `--organization-id <id>`. The error lists the IDs.                                                                                             |
| `profile access has no settings files`                        | Run `uv run dlthub profile add access`.                                                                                                                                       |
| `Failed to login ... 404 Not Found` in a job                  | Check the account of the destination. Install the app in the Snowflake account that holds your data.                                                                          |
| A password prompt on macOS refuses your Snowflake password    | With `client_store_temporary_credential = true`, the prompt asks for your macOS Keychain password. Enter that one, or remove the setting.                                     |
| `admin init` or `deploy` seems to hang                        | Wait. Building and pushing an image can take several minutes, and the command doesn't show the output of Docker.                                                              |
| A job can't reach a host on a port other than 443             | Add the host to `egress_hosts` in `[snowflake.deploy]`, for example `["db.example.com:5432"]`. If your role can't create the integration, deploy prints the SQL for an admin. |

If you set up the app in the wrong account, ask your coding agent to uninstall it with the `admin-init-context-runner` skill. Drop the secrets in the workspace schemas first, because they contain your credentials and stay after the app is removed.

If you're still stuck, contact us at [support@dlthub.com](mailto:support@dlthub.com).

## Next steps

- [Triggers and scheduling](triggers.md): schedule jobs and run them after other jobs
- [Profiles](profiles.md): separate your local and production settings
- [Snowflake destination](../../dlt-ecosystem/destinations/snowflake.md): configure how dlt loads into Snowflake
- [dltHub AI Harness](../ai-harness/introduction.md): use more toolkits with your coding agent
