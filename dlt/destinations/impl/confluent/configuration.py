import dataclasses
from typing import Any, Dict, Final, Literal, Optional

from typing_extensions import Annotated

from dlt.common.configuration import configspec, ConfigurationValueError, NotResolved
from dlt.common.configuration.specs.base_configuration import CredentialsConfiguration
from dlt.common.destination.client import (
    DestinationClientConfiguration,
    DestinationClientDwhConfiguration,
)
from dlt.common.typing import TSecretStrValue
from dlt.common.utils import digest128

TValueFormat = Literal["json", "avro", "json_schema"]


@configspec
class SchemaRegistryCredentials(CredentialsConfiguration):
    url: str = None
    """Schema Registry endpoint, ie. `https://psrc-xxxxx.us-east-2.aws.confluent.cloud`"""
    api_key: Optional[str] = None
    """Schema Registry API key, used as basic auth user name"""
    api_secret: Optional[TSecretStrValue] = None
    """Schema Registry API secret, used as basic auth password"""

    def to_client_conf(self) -> Dict[str, Any]:
        """Returns configuration for `confluent_kafka.schema_registry.SchemaRegistryClient`."""
        conf: Dict[str, Any] = {"url": self.url}
        if self.api_key:
            conf["basic.auth.user.info"] = f"{self.api_key}:{self.api_secret or ''}"
        return conf

    def __str__(self) -> str:
        return self.url or ""


@configspec
class ConfluentCredentials(CredentialsConfiguration):
    bootstrap_servers: str = None
    """Comma separated list of brokers, ie. `pkc-xxxxx.us-east-2.aws.confluent.cloud:9092`"""
    api_key: Optional[str] = None
    """Kafka cluster API key, used as SASL user name"""
    api_secret: Optional[TSecretStrValue] = None
    """Kafka cluster API secret, used as SASL password"""
    security_protocol: Optional[str] = None
    """Defaults to `SASL_SSL` when `api_key` is set, otherwise to the librdkafka default"""
    sasl_mechanism: str = "PLAIN"
    schema_registry: Optional[SchemaRegistryCredentials] = None
    """Schema Registry credentials, required for `avro` and `json_schema` value formats"""

    def to_client_conf(self) -> Dict[str, Any]:
        """Returns librdkafka configuration with connection and authentication settings."""
        conf: Dict[str, Any] = {"bootstrap.servers": self.bootstrap_servers}
        if self.api_key:
            conf["security.protocol"] = self.security_protocol or "SASL_SSL"
            conf["sasl.mechanisms"] = self.sasl_mechanism
            conf["sasl.username"] = self.api_key
            conf["sasl.password"] = self.api_secret or ""
        elif self.security_protocol:
            conf["security.protocol"] = self.security_protocol
        return conf

    def __str__(self) -> str:
        return self.bootstrap_servers or ""


@configspec
class ConfluentClientConfiguration(DestinationClientDwhConfiguration):
    destination_type: Final[str] = dataclasses.field(default="confluent", init=False, repr=False, compare=False)  # type: ignore[misc]
    credentials: ConfluentCredentials = None

    # make it optional so topics may be named after tables only
    dataset_name: Annotated[Optional[str], NotResolved()] = dataclasses.field(
        default=None, init=False, repr=False, compare=False
    )
    dataset_separator: str = "."
    """Separates dataset name and table name in a topic name"""

    value_format: TValueFormat = "json"
    """Message value format: `json` (no schema), `avro` or `json_schema` (both use Schema Registry)"""
    batch_size: int = 10000
    """Number of rows produced before the producer is flushed and the progress is saved"""
    flush_timeout: float = 60.0
    """Seconds to wait for delivery reports of a batch"""
    skip_dlt_columns_and_tables: bool = True
    """Skips dlt internal tables and removes `_dlt_*` columns from messages"""

    create_topics: bool = False
    """Creates missing topics before loading"""
    topic_partitions: Optional[int] = None
    """Number of partitions of created topics, broker default if not set"""
    topic_replication_factor: Optional[int] = None
    """Replication factor of created topics, broker default if not set"""
    topic_config: Optional[Dict[str, str]] = None
    """Configuration of created topics, ie. `{"cleanup.policy": "compact"}`"""

    producer_config: Optional[Dict[str, Any]] = None
    """Additional librdkafka producer settings, ie. `{"compression.type": "zstd"}`"""
    serializer_config: Optional[Dict[str, Any]] = None
    """Additional Schema Registry serializer settings, ie. `{"auto.register.schemas": False}`"""

    def on_resolved(self) -> None:
        if self.value_format != "json" and not self.credentials.schema_registry:
            raise ConfigurationValueError(
                f"Value format `{self.value_format}` requires Schema Registry. Configure"
                " `credentials.schema_registry` of the confluent destination."
            )

    def get_producer_conf(self) -> Dict[str, Any]:
        """Returns librdkafka producer configuration."""
        conf = self.credentials.to_client_conf()
        conf.update(self.producer_config or {})
        return conf

    def fingerprint(self) -> str:
        """Returns a fingerprint of the bootstrap servers."""
        if self.credentials and self.credentials.bootstrap_servers:
            return digest128(self.credentials.bootstrap_servers)
        return ""

    def can_write_from(self, other: DestinationClientConfiguration) -> bool:
        """Kafka cannot execute SQL models."""
        return False

    def can_read_from(self, other: DestinationClientConfiguration) -> bool:
        """Kafka cannot be queried."""
        return False

    def __str__(self) -> str:
        return str(self.credentials) if self.credentials else ""
