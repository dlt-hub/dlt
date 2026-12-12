from datetime import date, datetime, timezone
from typing import Any, Callable, Dict, Iterator, List, NamedTuple, Optional

import pytest

import dlt
from dlt.common.arithmetics import Decimal
from dlt.common.configuration.exceptions import ConfigurationValueError
from dlt.common.json import json
from dlt.common.utils import uniq_id
from dlt.destinations import confluent
from dlt.pipeline.exceptions import PipelineStepFailed

from tests.utils import skip_if_not_active

skip_if_not_active("confluent")

confluent_kafka = pytest.importorskip("confluent_kafka")

from confluent_kafka import KafkaError
from confluent_kafka.schema_registry import (
    SchemaRegistryClient,
    dual_schema_id_deserializer,
    header_schema_id_serializer,
)
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.schema_registry.json_schema import JSONDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

from dlt.destinations.impl.confluent import confluent_client
from dlt.destinations.impl.confluent.configuration import (
    ConfluentClientConfiguration,
    ConfluentCredentials,
)
from dlt.destinations.impl.confluent.type_mapping import (
    create_avro_record_converter,
    get_avro_schema,
)


class ProducedMessage(NamedTuple):
    topic: str
    key: Optional[bytes]
    value: bytes
    headers: Optional[List[Any]] = None


class FakeProducer:
    """Delivers messages on flush, optionally failing each delivery with `error`."""

    def __init__(self, recorder: "ProducerRecorder", conf: Dict[str, Any]) -> None:
        self._recorder = recorder
        self._pending: List[Any] = []
        recorder.confs.append(conf)

    def produce(
        self,
        topic: str,
        value: bytes = None,
        key: bytes = None,
        headers: List[Any] = None,
        on_delivery: Callable[[Any, Any], None] = None,
    ) -> None:
        self._pending.append((ProducedMessage(topic, key, value, headers), on_delivery))

    def poll(self, timeout: float = None) -> int:
        return 0

    def flush(self, timeout: float = None) -> int:
        self._recorder.flushes += 1
        for message, on_delivery in self._pending:
            if self._recorder.error is not None:
                on_delivery(self._recorder.error, None)
            else:
                self._recorder.messages.append(message)
                on_delivery(None, None)
        self._pending = []
        return 0


class ProducerRecorder:
    def __init__(self) -> None:
        self.messages: List[ProducedMessage] = []
        self.confs: List[Dict[str, Any]] = []
        self.flushes = 0
        self.error: Optional[KafkaError] = None

    def messages_for(self, topic: str) -> List[ProducedMessage]:
        return [m for m in self.messages if m.topic == topic]


@pytest.fixture
def producer(monkeypatch: pytest.MonkeyPatch) -> ProducerRecorder:
    recorder = ProducerRecorder()
    monkeypatch.setattr(confluent_client, "Producer", lambda conf: FakeProducer(recorder, conf))
    return recorder


@pytest.fixture
def schema_registry(monkeypatch: pytest.MonkeyPatch) -> Iterator[SchemaRegistryClient]:
    # share one mock registry so the test can read schemas registered by the destination
    registry = SchemaRegistryClient.new_client({"url": "mock://"})
    monkeypatch.setattr(SchemaRegistryClient, "new_client", staticmethod(lambda conf: registry))
    yield registry


ROWS = [
    {
        "id": 1,
        "name": "alice",
        "amount": Decimal("1.5"),
        "score": 0.5,
        "active": True,
        "created_at": datetime(2026, 1, 2, 3, 4, 5, 123456, tzinfo=timezone.utc),
        "birthday": date(1990, 5, 17),
        "payload": b"\x00\x01",
        "tags": {"plan": "pro", "seats": [1, 2]},
    },
    {
        "id": 2,
        "name": None,
        "amount": Decimal("2"),
        "score": 1.0,
        "active": False,
        "created_at": datetime(2026, 2, 3, tzinfo=timezone.utc),
        "birthday": date(2000, 1, 1),
        "payload": b"\x02",
        "tags": {"plan": "free", "seats": []},
    },
]


@dlt.resource(primary_key="id", columns={"name": {"data_type": "text", "nullable": True}})
def users() -> Iterator[Dict[str, Any]]:
    yield from ROWS


def assert_confluent_wire_format(messages: List[ProducedMessage], schema_id: int) -> None:
    """Asserts that values start with the magic byte and the big endian schema id."""
    assert messages
    for message in messages:
        assert message.value[0] == 0
        assert int.from_bytes(message.value[1:5], "big") == schema_id


def _make_pipeline(**destination_kwargs: Any) -> dlt.Pipeline:
    destination_kwargs.setdefault(
        "credentials",
        {"bootstrap_servers": "localhost:9092", "schema_registry": {"url": "mock://"}},
    )
    return dlt.pipeline(
        pipeline_name="confluent_" + uniq_id(),
        destination=confluent(**destination_kwargs),
        dataset_name="shop",
    )


def test_produce_json(producer: ProducerRecorder) -> None:
    pipeline = _make_pipeline(batch_size=1)
    pipeline.run(users())

    messages = producer.messages_for("shop.users")
    assert [m.key for m in messages] == [b"1", b"2"]
    first = json.loadb(messages[0].value)
    # nested data stays in the message and dlt columns are skipped
    assert first["tags"] == {"plan": "pro", "seats": [1, 2]}
    assert not [c for c in first if c.startswith("_dlt")]
    assert first["created_at"].startswith("2026-01-02T03:04:05.123456")
    # dlt tables are not produced
    assert {m.topic for m in producer.messages} == {"shop.users"}
    # every row is flushed as a separate batch
    assert producer.flushes >= 2


def test_produce_avro(producer: ProducerRecorder, schema_registry: SchemaRegistryClient) -> None:
    pipeline = _make_pipeline(value_format="avro")
    pipeline.run(users())

    registered = schema_registry.get_latest_version("shop.users-value")
    avro_schema = json.loads(registered.schema.schema_str)
    assert avro_schema["name"] == "users"
    assert avro_schema["namespace"] == "shop"
    fields = {f["name"]: f["type"] for f in avro_schema["fields"]}
    assert fields["id"] == "long"
    assert fields["name"] == ["null", "string"]

    assert_confluent_wire_format(producer.messages_for("shop.users"), registered.schema_id)
    deserialize = AvroDeserializer(schema_registry)
    ctx = SerializationContext("shop.users", MessageField.VALUE)
    records = [deserialize(m.value, ctx) for m in producer.messages_for("shop.users")]
    assert records[0]["id"] == 1
    assert records[0]["amount"] == Decimal("1.5")
    assert records[0]["created_at"] == ROWS[0]["created_at"]
    assert records[0]["birthday"] == ROWS[0]["birthday"]
    assert records[0]["payload"] == ROWS[0]["payload"]
    assert json.loads(records[0]["tags"]) == ROWS[0]["tags"]
    assert records[1]["name"] is None


def test_produce_avro_schema_id_in_headers(
    producer: ProducerRecorder, schema_registry: SchemaRegistryClient
) -> None:
    pipeline = _make_pipeline(
        value_format="avro",
        serializer_config={"schema.id.serializer": header_schema_id_serializer},
    )
    pipeline.run(users())

    messages = producer.messages_for("shop.users")
    # no wire format prefix, the schema guid goes to the headers
    assert messages[0].value[0] != 0
    assert [name for name, _ in messages[0].headers] == ["__value_schema_id"]
    deserialize = AvroDeserializer(
        schema_registry, conf={"schema.id.deserializer": dual_schema_id_deserializer}
    )
    ctx = SerializationContext("shop.users", MessageField.VALUE, messages[0].headers)
    assert deserialize(messages[0].value, ctx)["id"] == 1


def test_produce_json_schema(
    producer: ProducerRecorder, schema_registry: SchemaRegistryClient
) -> None:
    pipeline = _make_pipeline(value_format="json_schema")
    pipeline.run(users())

    registered = schema_registry.get_latest_version("shop.users-value")
    assert registered.schema.schema_type == "JSON"
    json_schema = json.loads(registered.schema.schema_str)
    assert json_schema["properties"]["id"] == {"type": "integer"}
    assert json_schema["properties"]["tags"] == {}

    assert_confluent_wire_format(producer.messages_for("shop.users"), registered.schema_id)
    deserialize = JSONDeserializer(None, schema_registry_client=schema_registry)
    ctx = SerializationContext("shop.users", MessageField.VALUE)
    records = [deserialize(m.value, ctx) for m in producer.messages_for("shop.users")]
    assert records[0]["tags"] == ROWS[0]["tags"]
    assert records[0]["birthday"] == "1990-05-17"


def test_delivery_error_fails_job(producer: ProducerRecorder) -> None:
    producer.error = KafkaError(KafkaError.MSG_SIZE_TOO_LARGE)
    pipeline = _make_pipeline()
    with pytest.raises(PipelineStepFailed) as py_ex:
        pipeline.run(users())
    # a non retriable delivery error fails the job terminally
    assert "Message size too large" in str(py_ex.value)
    assert producer.messages == []


def test_schema_registry_required() -> None:
    pipeline = _make_pipeline(
        value_format="avro", credentials={"bootstrap_servers": "localhost:9092"}
    )
    with pytest.raises(PipelineStepFailed) as py_ex:
        pipeline.run(users())
    assert isinstance(py_ex.value.exception, ConfigurationValueError)


def test_producer_conf() -> None:
    credentials = ConfluentCredentials(
        bootstrap_servers="pkc-1.confluent.cloud:9092", api_key="key", api_secret="secret"
    )
    config = ConfluentClientConfiguration(
        credentials=credentials, producer_config={"compression.type": "zstd"}
    )
    assert config.get_producer_conf() == {
        "bootstrap.servers": "pkc-1.confluent.cloud:9092",
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": "key",
        "sasl.password": "secret",
        "compression.type": "zstd",
    }
    # no authentication for a local broker
    assert ConfluentCredentials(bootstrap_servers="localhost:9092").to_client_conf() == {
        "bootstrap.servers": "localhost:9092"
    }


def test_avro_record_converter() -> None:
    table: Any = {
        "name": "prices",
        "columns": {
            "price": {"name": "price", "data_type": "decimal", "precision": 10, "scale": 2},
            "meta": {"name": "meta", "data_type": "json", "nullable": False},
            "untyped": {"name": "untyped"},
        },
    }
    avro_schema = get_avro_schema(table, None, (38, 9))
    assert avro_schema["fields"] == [
        {
            "name": "price",
            "type": [
                "null",
                {"type": "bytes", "logicalType": "decimal", "precision": 10, "scale": 2},
            ],
            "default": None,
        },
        {"name": "meta", "type": "string"},
    ]
    convert = create_avro_record_converter(table, (38, 9))
    # decimals are rescaled to the schema scale, floats are not converted to binary decimals
    assert convert({"price": Decimal("1.5"), "meta": {"a": 1}}) == {
        "price": Decimal("1.50"),
        "meta": '{"a":1}',
    }
    assert convert({"price": 0.1, "meta": []})["price"] == Decimal("0.10")
