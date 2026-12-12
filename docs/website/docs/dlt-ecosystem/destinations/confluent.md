---
title: Confluent / Kafka
description: Produce rows to Kafka topics on Confluent Cloud or any Kafka cluster, with Avro or JSON Schema values registered in Schema Registry.
keywords: [confluent, kafka, schema registry, avro, json schema, destination, dlt]
---
# Confluent / Kafka

The `confluent` destination produces each row of a table as a message to a Kafka topic. It works with [Confluent Cloud](https://www.confluent.io/confluent-cloud/) and any other Kafka cluster. Message values may be plain JSON or use [Schema Registry](https://docs.confluent.io/platform/current/schema-registry/index.html) with Avro or JSON Schema.

<!--@@@DLT_DESTINATION_CAPABILITIES confluent-->

## Setup guide

1. Install `dlt` with the `confluent` extra:

```cli
pip install "dlt[confluent]"
```

2. Create a Kafka API key for your cluster and, if you use Avro or JSON Schema, a Schema Registry API key. Add them to `.dlt/secrets.toml`:

```toml
[destination.confluent.credentials]
bootstrap_servers = "pkc-xxxxx.us-east-2.aws.confluent.cloud:9092"
api_key = "<kafka api key>"
api_secret = "<kafka api secret>"

[destination.confluent.credentials.schema_registry]
url = "https://psrc-xxxxx.us-east-2.aws.confluent.cloud"
api_key = "<schema registry api key>"
api_secret = "<schema registry api secret>"
```

When `api_key` is set, dlt connects with `SASL_SSL` and the `PLAIN` mechanism, which is what Confluent Cloud expects. For a local broker without authentication, set only `bootstrap_servers`.

3. Run a pipeline:

```py
import dlt

@dlt.resource(primary_key="id")
def orders():
    yield {"id": 1, "status": "paid", "items": [{"sku": "a-1", "qty": 2}]}

pipeline = dlt.pipeline(
    pipeline_name="orders_to_kafka",
    destination=dlt.destinations.confluent(value_format="avro"),
    dataset_name="shop",
)
pipeline.run(orders())
```

The rows above are produced to the topic `shop.orders`.

## How rows map to messages

* **Topics**: each table goes to the topic `{dataset_name}.{table_name}`. Change the separator with `dataset_separator`. Without a dataset name, the topic is named after the table.
* **Message key**: the primary key of the table. A single key column is sent as a UTF-8 string, a compound key as a JSON object. Rows of tables without a primary key have no key. Use a [compacted topic](https://docs.confluent.io/kafka/design/log_compaction.html) to keep only the latest row for each key.
* **Message value**: one row. Nested data is kept inside the row (`max_table_nesting` is `0` by default), so no child tables or topics are created.
* **dlt columns and tables**: `_dlt_*` columns and dlt internal tables (state, loads, versions) are not produced. Set `skip_dlt_columns_and_tables = false` to keep them.
* **Write dispositions**: Kafka topics are append-only. All dispositions append messages; `replace` does not truncate the topic.

## Value formats

Set `value_format` to choose how message values are serialized:

| value_format | Schema Registry | Value |
| --- | --- | --- |
| `json` (default) | not used | JSON object |
| `avro` | required | Avro record, schema subject `{topic}-value` |
| `json_schema` | required | JSON object validated by a JSON Schema, subject `{topic}-value` |

Values in `avro` and `json_schema` use the [Confluent wire format](https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html#wire-format): a magic byte `0`, the 4-byte schema ID, then the serialized row. Read them with a Schema Registry aware deserializer, for example `AvroDeserializer` in `confluent-kafka` or `KafkaAvroDeserializer` in Java. A plain JSON parser cannot read `json_schema` values. `json` values have no header.

To send the schema ID in the `__value_schema_id` message header instead of the prefix, pass the serializer from `confluent-kafka` in code:

```py
from confluent_kafka.schema_registry import header_schema_id_serializer

dest = dlt.destinations.confluent(
    value_format="avro",
    serializer_config={"schema.id.serializer": header_schema_id_serializer},
)
```

dlt generates the schema from the dlt table schema and registers it with the default `TopicNameStrategy`. When columns are added, a new schema version is registered. New columns are nullable with a `null` default, so the new version stays backward compatible.

Avro types for dlt data types:

| dlt type | Avro type |
| --- | --- |
| `text`, `wei` | `string` |
| `bigint` | `long` |
| `double` | `double` |
| `bool` | `boolean` |
| `decimal` | `bytes` with `decimal` logical type |
| `timestamp` | `long` with `timestamp-micros` logical type |
| `date` | `int` with `date` logical type |
| `time` | `long` with `time-micros` logical type |
| `binary` | `bytes` |
| `json` | `string` holding JSON |

Use `serializer_config` to pass options to the Schema Registry serializer, for example to use schemas that you manage yourself:

```toml
[destination.confluent]
value_format = "avro"
serializer_config = { "auto.register.schemas" = false, "use.latest.version" = true }
```

## Topic creation

By default, dlt expects the topics to exist. Set `create_topics = true` to create missing topics before loading:

```toml
[destination.confluent]
create_topics = true
topic_partitions = 6
topic_replication_factor = 3
topic_config = { "cleanup.policy" = "compact" }
```

Without `topic_partitions` and `topic_replication_factor`, the broker defaults are used.

## Delivery guarantees

dlt flushes the producer after every `batch_size` rows (default `10000`) and saves the progress in the load package. If a load fails and is retried, dlt produces only the rows of the batches that were not confirmed. Rows of the batch that was in flight may be produced again, so delivery is **at least once**. Use message keys and compacted topics, or deduplicate in consumers, if duplicates matter.

Delivery errors that Kafka reports as retriable, and Schema Registry server errors, make the job retry. Other errors, such as authorization failures, messages that are too large, or rows that do not match a schema, fail the job.

## Additional configuration

Pass any [librdkafka producer setting](https://docs.confluent.io/platform/current/clients/librdkafka/html/md_CONFIGURATION.html) with `producer_config`:

```toml
[destination.confluent]
producer_config = { "compression.type" = "zstd", "linger.ms" = 50, "enable.idempotence" = true }
flush_timeout = 120
```

## Limitations

* Kafka topics cannot be queried, so `pipeline.dataset()` and SQL transformations do not work with this destination.
* Pipeline state and schemas are not stored in Kafka. dlt keeps them in the local pipeline working directory only, so you cannot restore a pipeline from the destination.
* Protobuf values are not supported.
