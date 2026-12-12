from types import TracebackType
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple, Type, Union

from dlt.common import logger
from dlt.common.destination import DestinationCapabilitiesContext
from dlt.common.destination.client import JobClientBase, LoadJob, PreparedTableSchema
from dlt.common.destination.exceptions import (
    DestinationTerminalException,
    DestinationTransientException,
)
from dlt.common.exceptions import MissingDependencyException
from dlt.common.json import json
from dlt.common.schema import Schema, TSchemaTables
from dlt.common.schema.utils import get_columns_names_with_prop, is_dlt_table_or_column
from dlt.common.storages.load_package import destination_state
from dlt.common.typing import TDataRecordBatch

from dlt.destinations.file_batching import JsonlFileBatchIterator
from dlt.destinations.impl.confluent.configuration import ConfluentClientConfiguration
from dlt.destinations.impl.confluent.type_mapping import (
    convert_to_json_object,
    create_avro_record_converter,
    get_avro_schema,
    get_json_schema,
)
from dlt.destinations.job_impl import BatchedFileLoadJob, FinalizedLoadJob

try:
    from confluent_kafka import KafkaError, KafkaException, Producer
    from confluent_kafka.admin import AdminClient, NewTopic
    from confluent_kafka.schema_registry import SchemaRegistryClient
    from confluent_kafka.schema_registry.error import SchemaRegistryError
    from confluent_kafka.serialization import (
        MessageField,
        SerializationContext,
        SerializationError,
    )
except ModuleNotFoundError:
    raise MissingDependencyException("dlt confluent destination", ["dlt[confluent]"])

THeaders = List[Tuple[str, Union[str, bytes, None]]]
TValueSerializer = Callable[[Dict[str, Any]], Tuple[bytes, Optional[THeaders]]]
TKeySerializer = Callable[[Dict[str, Any]], Optional[bytes]]


class ConfluentLoadJob(BatchedFileLoadJob[TDataRecordBatch]):
    file_batch_iterator_class = JsonlFileBatchIterator

    def __init__(
        self,
        file_path: str,
        config: ConfluentClientConfiguration,
        topic: str,
        destination_state: Dict[str, int],
    ) -> None:
        super().__init__(file_path, config.batch_size, destination_state)
        self._config = config
        self._topic = topic
        self._job_client: "ConfluentClient" = None

    def run(self) -> None:
        producer = self._job_client.producer
        serialize_value = self._job_client.create_value_serializer(self._load_table, self._topic)
        serialize_key = create_key_serializer(
            get_columns_names_with_prop(self._load_table, "primary_key")
        )

        def process_batch(batch: TDataRecordBatch) -> int:
            delivery_errors: List[KafkaError] = []

            def on_delivery(err: Optional[KafkaError], _msg: Any) -> None:
                if err is not None:
                    delivery_errors.append(err)

            for row in batch:
                try:
                    value, headers = serialize_value(row)
                except SchemaRegistryError as ex:
                    raise schema_registry_error_to_exception(ex) from ex
                except SerializationError as ex:
                    raise DestinationTerminalException(
                        f"Could not serialize a row for topic `{self._topic}`: {ex}"
                    ) from ex
                self._produce(producer, serialize_key(row), value, headers, on_delivery)

            undelivered = producer.flush(self._config.flush_timeout)
            self._job_client.raise_on_client_error()
            if delivery_errors:
                raise kafka_errors_to_exception(self._topic, delivery_errors)
            if undelivered:
                raise DestinationTransientException(
                    f"{undelivered} messages were not delivered to topic `{self._topic}` within"
                    f" {self._config.flush_timeout} seconds"
                )
            return len(batch)

        self._process_batches(process_batch)

    def _produce(
        self,
        producer: Producer,
        key: Optional[bytes],
        value: bytes,
        headers: Optional[THeaders],
        on_delivery: Callable[[Optional[KafkaError], Any], None],
    ) -> None:
        while True:
            try:
                producer.produce(
                    self._topic, value=value, key=key, headers=headers, on_delivery=on_delivery
                )
                break
            except BufferError:
                # local queue is full, wait for deliveries to make room
                producer.poll(1)
        producer.poll(0)


class ConfluentClient(JobClientBase):
    """Produces rows of each table as messages to a Kafka topic"""

    def __init__(
        self,
        schema: Schema,
        config: ConfluentClientConfiguration,
        capabilities: DestinationCapabilitiesContext,
    ) -> None:
        super().__init__(schema, config, capabilities)
        self.config: ConfluentClientConfiguration = config
        self._producer: Optional[Producer] = None
        self._schema_registry_client: Optional[SchemaRegistryClient] = None
        self._client_error: Optional[KafkaError] = None

    @property
    def dataset_name(self) -> str:
        return self.config.normalize_dataset_name(self.schema)

    @property
    def producer(self) -> Producer:
        if self._producer is None:
            conf = self.config.get_producer_conf()
            conf["error_cb"] = self._on_client_error
            self._producer = Producer(conf)
        return self._producer

    @property
    def schema_registry_client(self) -> SchemaRegistryClient:
        if self._schema_registry_client is None:
            # `new_client` also accepts `mock://` urls
            self._schema_registry_client = SchemaRegistryClient.new_client(
                self.config.credentials.schema_registry.to_client_conf()
            )
        return self._schema_registry_client

    def make_topic_name(self, table_name: str) -> str:
        """Returns the topic that receives the rows of `table_name`."""
        if self.dataset_name:
            return f"{self.dataset_name}{self.config.dataset_separator}{table_name}"
        return table_name

    def create_value_serializer(self, table: PreparedTableSchema, topic: str) -> TValueSerializer:
        """Returns a function that serializes a row of `table` into a message value and
        headers."""
        if self.config.value_format == "json":
            return lambda row: (json.dumpb(row), None)

        serializer: Callable[[Any, SerializationContext], bytes]
        if self.config.value_format == "avro":
            from confluent_kafka.schema_registry.avro import AvroSerializer

            avro_schema = get_avro_schema(
                table, self.dataset_name or None, self.capabilities.decimal_precision
            )
            to_record = create_avro_record_converter(table, self.capabilities.decimal_precision)
            serializer = AvroSerializer(
                self.schema_registry_client,
                json.dumps(avro_schema),
                to_dict=lambda row, _ctx: to_record(row),
                conf=self.config.serializer_config,
            )
        else:
            from confluent_kafka.schema_registry.json_schema import JSONSerializer

            serializer = JSONSerializer(
                json.dumps(get_json_schema(table)),
                self.schema_registry_client,
                to_dict=lambda row, _ctx: convert_to_json_object(row),
                conf=self.config.serializer_config,
            )

        def serialize(row: Dict[str, Any]) -> Tuple[bytes, Optional[THeaders]]:
            # `header_schema_id_serializer` writes the schema id into the headers
            headers: THeaders = []
            value = serializer(row, SerializationContext(topic, MessageField.VALUE, headers))
            return value, headers or None

        return serialize

    def raise_on_client_error(self) -> None:
        """Raises if the producer reported a fatal or an authentication error."""
        if self._client_error is not None:
            err, self._client_error = self._client_error, None
            raise DestinationTerminalException(f"Kafka producer failed: {err.str()}")

    def initialize_storage(self, truncate_tables: Iterable[str] = None) -> None:
        if truncate_tables:
            logger.warning(
                "Kafka topics cannot be truncated. Rows of tables %s are appended to their topics.",
                list(truncate_tables),
            )

    def is_storage_initialized(self) -> bool:
        return True

    def drop_storage(self) -> None:
        pass

    def update_stored_schema(
        self,
        only_tables: Iterable[str] = None,
        expected_update: TSchemaTables = None,
        force: bool = False,
        include_existing_tables: bool = False,
    ) -> Optional[TSchemaTables]:
        applied_update = super().update_stored_schema(
            only_tables, expected_update, force, include_existing_tables
        )
        if self.config.create_topics:
            table_names = only_tables or self.schema.data_table_names()
            self._create_topics(
                [self.make_topic_name(name) for name in table_names if not self._is_skipped(name)]
            )
        return applied_update

    def prepare_load_table(self, table_name: str) -> PreparedTableSchema:
        table = super().prepare_load_table(table_name)
        if self.config.skip_dlt_columns_and_tables:
            for column in list(table["columns"].keys()):
                if is_dlt_table_or_column(column, self.schema._dlt_tables_prefix):
                    table["columns"].pop(column)
        return table

    def create_load_job(
        self, table: PreparedTableSchema, file_path: str, load_id: str, restore: bool = False
    ) -> LoadJob:
        if self._is_skipped(table["name"]):
            return FinalizedLoadJob(file_path)
        return ConfluentLoadJob(
            file_path, self.config, self.make_topic_name(table["name"]), destination_state()
        )

    def complete_load(self, load_id: str) -> None:
        pass

    def __enter__(self) -> "ConfluentClient":
        return self

    def __exit__(
        self,
        exc_type: Optional[Type[BaseException]],
        exc_val: Optional[BaseException],
        exc_tb: Optional[TracebackType],
    ) -> None:
        if self._producer is not None:
            self._producer.flush(self.config.flush_timeout)
            self._producer = None
        self._schema_registry_client = None

    def _is_skipped(self, table_name: str) -> bool:
        return self.config.skip_dlt_columns_and_tables and is_dlt_table_or_column(
            table_name, self.schema._dlt_tables_prefix
        )

    def _on_client_error(self, err: KafkaError) -> None:
        if err.fatal() or err.code() == KafkaError._AUTHENTICATION:
            self._client_error = err
        else:
            logger.warning(f"Kafka producer error: {err.str()}")

    def _create_topics(self, topics: Sequence[str]) -> None:
        admin = AdminClient(self.config.credentials.to_client_conf())
        existing = admin.list_topics(timeout=self.config.flush_timeout).topics
        new_topics = [
            NewTopic(
                topic,
                num_partitions=self.config.topic_partitions or -1,
                replication_factor=self.config.topic_replication_factor or -1,
                config=self.config.topic_config or {},
            )
            for topic in topics
            if topic not in existing
        ]
        if not new_topics:
            return
        for topic, future in admin.create_topics(new_topics).items():
            try:
                future.result()
                logger.info(f"Created Kafka topic `{topic}`")
            except KafkaException as ex:
                if ex.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                    raise kafka_errors_to_exception(topic, [ex.args[0]]) from ex


def create_key_serializer(key_columns: Sequence[str]) -> TKeySerializer:
    """Returns a function that serializes the primary key of a row into a message key. Rows of
    tables without a primary key have no key."""
    if not key_columns:
        return lambda row: None
    if len(key_columns) == 1:
        column = key_columns[0]
        return lambda row: None if row.get(column) is None else str(row[column]).encode("utf-8")
    return lambda row: json.dumpb({column: row.get(column) for column in key_columns})


def kafka_errors_to_exception(topic: str, errors: Sequence[KafkaError]) -> Exception:
    """Converts Kafka errors into a terminal exception unless all errors are retriable."""
    message = f"Kafka rejected {len(errors)} message(s) for topic `{topic}`: {errors[0].str()}"
    if all(err.retriable() for err in errors):
        return DestinationTransientException(message)
    return DestinationTerminalException(message)


def schema_registry_error_to_exception(error: SchemaRegistryError) -> Exception:
    """Converts a Schema Registry error into a terminal exception unless it is a server error."""
    message = f"Schema Registry request failed: {error}"
    if error.http_status_code is None or error.http_status_code >= 500:
        return DestinationTransientException(message)
    return DestinationTerminalException(message)
