---
title: Load data from a cloud storage or a file system
description: Learn how to load data files like JSON, JSONL, CSV, and Parquet from a cloud storage (AWS S3, Google Cloud Storage, Google Drive, Azure Blob Storage) or a local file system using dlt.
keywords: [dlt, tutorial, filesystem, cloud storage, file system, python, data pipeline, incremental loading, json, jsonl, csv, parquet, duckdb]
---
# Load data from a cloud storage or a file system

This tutorial is for you if you need to load data files like JSONL, CSV, and Parquet from either Cloud Storage (e.g., AWS S3, Google Cloud Storage, Google Drive, Azure Blob Storage), a remote (SFTP), or a local file system.

## What you will learn

- How to set up a file system or cloud storage as a data source
- Configuration basics for file systems and cloud storage
- Loading methods
- Incremental loading of data from file systems or cloud storage
- How to load data of any type

## 0. Prerequisites

- Python 3.10 or higher installed
- Virtual environment set up
- `dlt` installed. Follow the instructions in the [installation guide](../reference/installation) to create a new virtual environment and install dlt.

## 1. Setting up a new project

To help you get started quickly, dlt provides some handy CLI commands. One of these commands will help you set up a new dlt project:

```cli
dlt init filesystem duckdb
```

This command creates a project that loads data from a file system into a DuckDB database. You can easily switch out duckdb for any other [supported destinations](../dlt-ecosystem/destinations).
After running this command, your project will have the following structure:

```tree
filesystem_pipeline.py
requirements.txt
.dlt/
    config.toml
    secrets.toml
```

Here’s what each file does:

- `filesystem_pipeline.py`: This is the main script where you'll define your data pipeline. It contains several different examples of loading data from the filesystem source.
- `requirements.txt`: This file lists all the Python dependencies required for your project.
- `.dlt/`: This directory contains the [configuration files](../general-usage/credentials/) for your project:
  - `secrets.toml`: This file stores your API keys, tokens, and other sensitive information.
  - `config.toml`: This file contains the configuration settings for your dlt project.

:::note
When deploying your pipeline in a production environment, managing all configurations with files might not be convenient. In this case, we recommend you use environment variables to store secrets and configs instead. Read more about [configuration providers](../general-usage/credentials/setup#choose-where-to-store-configuration) available in dlt.
:::

## 2. Creating the pipeline

The filesystem source provides users with building blocks for loading data from any type of files. You can break down the data extraction into two steps:

1. Listing the files in the bucket/directory.
2. Reading the files and yielding records.

dlt's filesystem source includes several resources:

- The `filesystem` resource lists files in the directory or bucket.
- Several readers resources (`read_csv`, `read_parquet`, `read_jsonl`) read files and yield the records. These resources have a special type; they are called [transformers](../general-usage/resource#process-resources-with-dlttransformer). Transformers expect items from another resource. In this particular case, transformers expect a `FileItem` object and transform it into multiple records.

Let's initialize a source and create a pipeline for loading CSV files from a local folder into DuckDB. You can replace the code from `filesystem_pipeline.py` with the following:

```py
from pathlib import Path

import dlt
from dlt.sources.filesystem import filesystem, read_csv

data_dir = (Path(__file__).parent / "data").resolve()
files = filesystem(bucket_url=data_dir.as_uri(), file_glob="encounters*.csv")
reader = (files | read_csv()).with_name("encounters")
pipeline = dlt.pipeline(pipeline_name="hospital_data_pipeline", dataset_name="hospital_data", destination="duckdb")

info = pipeline.run(reader)
print(info)
```

What's happening in the snippet above?

1. We import the `filesystem` resource and initialize it with the local `data` folder URL and the `file_glob` parameter. dlt uses `file_glob` to filter file names in the folder. `filesystem` returns a generator object.
2. We pipe the file names yielded by the filesystem resource to the transformer resource `read_csv` to read each file and iterate over records from the file. We name this transformer resource `"encounters"` using the `with_name()` method. dlt will use the resource name `"encounters"` as a table name when loading the data.

:::note
A [transformer](../general-usage/resource#process-resources-with-dlttransformer) in dlt is a special type of resource that processes each record from another resource. This lets you chain multiple resources together.
:::

3. We create the dlt pipeline, configuring it with the name `hospital_data_pipeline` and DuckDB as the destination.
4. We call `pipeline.run()`. This is where the underlying generators are iterated:

 - dlt reads the selected local files,
 - normalizes data,
 - creates or updates the table in the destination,
 - loads the extracted data into the destination.

5. `print(info)` outputs the pipeline running stats we get from `pipeline.run()`.

## 3. Configuring the filesystem source

This tutorial uses two small synthetic CSV files so that the pipeline works without a cloud account or cloud credentials.

1. Create a `data` folder next to `filesystem_pipeline.py`:

   ```sh
   mkdir data
   ```

2. Download the sample files and save both of them in that folder:

   - [encounters-1.csv](/docs/filesystem-tutorial/encounters-1.csv)
   - [encounters-2.csv](/docs/filesystem-tutorial/encounters-2.csv)

The examples build the local `file://` URL from the script location with `Path.resolve().as_uri()`. This avoids hard-coding an operating-system-specific absolute path and works on Windows, macOS, and Linux. No entry is required in `.dlt/secrets.toml` or `.dlt/config.toml` for this local example.

To use a cloud bucket instead, configure the credentials and bucket URL as described in the [filesystem source configuration guide](../dlt-ecosystem/verified-sources/filesystem#configuration), then replace the local `data_dir.as_uri()` value in the examples with your bucket URL.

## 4. Running the pipeline

Let's verify that the pipeline is working as expected. Run the following command to execute the pipeline:

```sh
python filesystem_pipeline.py
```

You should see the output of the pipeline execution in the terminal. The output will also display the location of the DuckDB database file where the data is stored:

```sh
Pipeline hospital_data_pipeline load step finished in 4.11 seconds
1 load package(s) were loaded to destination duckdb and into dataset hospital_data
The duckdb destination used duckdb:////Users/vmishechk/PycharmProjects/dlt/hospital_data_pipeline.duckdb location to store data
Load package 1726074108.8017762 is LOADED and contains no failed jobs
```

## 5. Exploring the data

Now that the pipeline has run successfully, let's explore the data loaded into DuckDB. dlt comes with a built-in browser application that allows you to interact with the data. To enable it, run the following command:

```cli
pip install marimo
```

Next, run the following command to start the data browser:

```cli
dlt pipeline hospital_data_pipeline show
```

The command opens a new browser window with the data browser application. `hospital_data_pipeline` is the name of the pipeline defined in the `filesystem_pipeline.py` file.

You can explore the loaded data, run queries, and see some pipeline execution details.

## 6. Appending, replacing, and merging loaded data

If you try running the pipeline again with `python filesystem_pipeline.py`, you will notice that all the tables have duplicated data. This happens because by default, dlt appends the data to the destination table. It is very useful, for example, when you have daily data updates and you want to ingest them. With dlt, you can control how the data is loaded into the destination table by setting the `write_disposition` parameter in the resource configuration. The possible values are:

- `append`: Appends the data to the destination table. This is the default.
- `replace`: Replaces the data in the destination table with the new data.
- `merge`: Merges the new data with the existing data in the destination table based on the primary key.

To specify the `write_disposition`, you can set it in the `pipeline.run` command. Let's change the write disposition to `merge`. In this case, dlt will deduplicate the data before loading them into the destination.

To enable data deduplication, we also should specify a `primary_key` or `merge_key`, which will be used by dlt to define if two records are different. Both keys could consist of several columns. dlt will try to use `merge_key` and fallback to `primary_key` if it's not specified. To specify any hints about the data, including column types, primary keys, you can use the [`apply_hints`](../general-usage/resource#set-table-name-and-adjust-schema) method.

```py
from pathlib import Path

import dlt
from dlt.sources.filesystem import filesystem, read_csv

data_dir = (Path(__file__).parent / "data").resolve()
files = filesystem(bucket_url=data_dir.as_uri(), file_glob="encounters*.csv")
reader = (files | read_csv()).with_name("encounters")
reader.apply_hints(primary_key="Id")
pipeline = dlt.pipeline(pipeline_name="hospital_data_pipeline", dataset_name="hospital_data", destination="duckdb")

info = pipeline.run(reader, write_disposition="merge")
print(info)
```

:::tip
You may need to drop the previously loaded data if you loaded data several times with `append` write disposition to make sure the primary key column has unique values.
:::

You can learn more about `write_disposition` in the [write dispositions section](../general-usage/incremental-loading#the-3-write-dispositions) of the incremental loading page.

## 7. Loading data incrementally

When loading data from files, you often only want to load files that have been modified. dlt makes this easy with [incremental loading](../general-usage/incremental-loading). To load only modified files:

```py
from pathlib import Path

import dlt
from dlt.sources.filesystem import filesystem, read_csv

data_dir = (Path(__file__).parent / "data").resolve()
files = filesystem(bucket_url=data_dir.as_uri(), file_glob="encounters*.csv", incremental=dlt.sources.incremental("modification_date"))
reader = (files | read_csv()).with_name("encounters")
reader.apply_hints(primary_key="Id")
pipeline = dlt.pipeline(pipeline_name="hospital_data_pipeline", dataset_name="hospital_data", destination="duckdb")

info = pipeline.run(reader, write_disposition="merge")
print(info)
```

Here, the `incremental` cursor is applied to the `files` resource, so dlt skips files whose modification time has not changed since the previous run. The `filesystem` resource lists files matching `file_glob`; the row-level cursor on `reader` is configured separately in the next example.

But what if we not only want to process modified files but also want to load only new records? In the `encounters` table, we can see the column named `STOP` indicating the timestamp of the end of the encounter. Let's modify our code to load only those records whose `STOP` timestamp was updated since our last load.

```py
from pathlib import Path

import dlt
from dlt.sources.filesystem import filesystem, read_csv

data_dir = (Path(__file__).parent / "data").resolve()
files = filesystem(bucket_url=data_dir.as_uri(), file_glob="encounters*.csv", incremental=dlt.sources.incremental("modification_date"))
reader = (files | read_csv()).with_name("encounters")
reader.apply_hints(primary_key="Id", incremental=dlt.sources.incremental("STOP"))
pipeline = dlt.pipeline(pipeline_name="hospital_data_pipeline", dataset_name="hospital_data", destination="duckdb")

info = pipeline.run(reader, write_disposition="merge")
print(info)
```

Note that we applied incremental loading both for `files` and for `reader`. Therefore, dlt will first filter out only modified files and then filter out new records based on the `STOP` column.

If you run `dlt pipeline hospital_data_pipeline show`, you can see the pipeline now has new information in the state about the incremental variable.

To learn more about incremental loading, check out the [filesystem incremental loading section](../dlt-ecosystem/verified-sources/filesystem#5-incremental-loading).

## 8. Enrich records with the files metadata

Now let's add the file names to the actual records. This could be useful to connect the files' origins to the actual records.

Since the `filesystem` source yields information about files, we can modify the transformer to add any available metadata. Let's create a custom transformer function. We can just copy-paste the `read_csv` function from dlt code and add one column `file_name` to the dataframe:

```py notype
from pathlib import Path
from typing import Any, Iterator

import dlt
from dlt.sources import TDataItems
from dlt.sources.filesystem import FileItemDict
from dlt.sources.filesystem import filesystem


@dlt.transformer()
def read_csv_custom(items: Iterator[FileItemDict], chunksize: int = 10000, **pandas_kwargs: Any) -> Iterator[TDataItems]:
    import pandas as pd

    # Apply defaults to pandas kwargs
    kwargs = {**{"header": "infer", "chunksize": chunksize}, **pandas_kwargs}

    for file_obj in items:
        with file_obj.open() as file:
            for df in pd.read_csv(file, **kwargs):
                df["file_name"] = file_obj["file_name"]
                yield df.to_dict(orient="records")

data_dir = (Path(__file__).parent / "data").resolve()
files = filesystem(bucket_url=data_dir.as_uri(), file_glob="encounters*.csv")
files.apply_hints(incremental=dlt.sources.incremental("modification_date"))
reader = (files | read_csv_custom()).with_name("encounters")
reader.apply_hints(primary_key="Id", incremental=dlt.sources.incremental("STOP"))
pipeline = dlt.pipeline(pipeline_name="hospital_data_pipeline", dataset_name="hospital_data", destination="duckdb")

info = pipeline.run(reader, write_disposition="merge")
print(info)
```

After executing this code, you'll see a new column in the `encounters` table.

## 9. Load any other type of files

dlt natively supports three file types: CSV, Parquet, and JSONL (more details in [filesystem readers](../dlt-ecosystem/verified-sources/filesystem#2-choose-the-right-reader)). But you can easily create your own. In order to do this, you just need a function that takes as input a `FileItemDict` iterator and yields a list of records (recommended for performance) or individual records.

Let's create and apply a transformer that reads JSON files instead of CSV (the implementation for JSON is a little bit different from JSONL).

```py
from pathlib import Path
from typing import Iterator

import dlt
from dlt.common import json
from dlt.common.storages.fsspec_filesystem import FileItemDict
from dlt.common.typing import TDataItems
from dlt.sources.filesystem import filesystem

# Define a standalone transformer to read data from a JSON file.
@dlt.transformer
def read_json(items: Iterator[FileItemDict]) -> Iterator[TDataItems]:
    for file_obj in items:
        with file_obj.open() as f:
            yield json.load(f)

data_dir = (Path(__file__).parent / "data").resolve()
files_resource = filesystem(bucket_url=data_dir.as_uri(), file_glob="**/*.json")
files_resource.apply_hints(incremental=dlt.sources.incremental("modification_date"))
json_resource = files_resource | read_json()
pipeline = dlt.pipeline(pipeline_name="s3_to_duckdb", dataset_name="json_data", destination="duckdb")

info = pipeline.run(json_resource, write_disposition="replace")
print(info)
```

Check out [other examples](../dlt-ecosystem/verified-sources/filesystem#create-your-own-readers) showing how to read data from `excel` and `xml` files.

## What's next?

Congratulations on completing the tutorial! You've learned how to set up a filesystem source in dlt and run a data pipeline to load the data into DuckDB.

With your pipeline code ready, we recommend the following next steps:

- Inspect your pipeline and data in [workspace dashboard](../hub/ingestion/dashboard.md)
- [Access your data](../general-usage/dataset-access/dataset.md) using `dataset` interface
- [Explore your data and create reports](../general-usage/dataset-access/marimo) in Marimo notebooks.

Interested in learning more about dlt? Here are some suggestions:

- Learn more about the filesystem source configuration in [filesystem source](../dlt-ecosystem/verified-sources/filesystem)
- Learn more about different credential types in [Built-in credentials](../general-usage/credentials/complex_types#credentials)
- Learn how to [create a custom source](./load-data-from-an-api.md) in the advanced tutorial
