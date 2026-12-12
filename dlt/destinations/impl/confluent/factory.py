from typing import TYPE_CHECKING, Any, Dict, Type, Union

from dlt.common.destination import Destination, DestinationCapabilitiesContext

from dlt.destinations.impl.confluent.configuration import (
    ConfluentClientConfiguration,
    ConfluentCredentials,
    TValueFormat,
)

if TYPE_CHECKING:
    from dlt.destinations.impl.confluent.confluent_client import ConfluentClient


class confluent(Destination[ConfluentClientConfiguration, "ConfluentClient"]):
    spec = ConfluentClientConfiguration

    def _raw_capabilities(self) -> DestinationCapabilitiesContext:
        caps = DestinationCapabilitiesContext.generic_capabilities("typed-jsonl")
        caps.supported_loader_file_formats = ["typed-jsonl"]
        caps.supports_ddl_transactions = False
        caps.supports_transactions = False
        caps.supports_multiple_statements = False
        # nested data stays in the message instead of going to separate topics
        caps.max_table_nesting = 0
        # kafka limit for topic names
        caps.max_identifier_length = 249
        return caps

    @property
    def client_class(self) -> Type["ConfluentClient"]:
        from dlt.destinations.impl.confluent.confluent_client import ConfluentClient

        return ConfluentClient

    def __init__(
        self,
        credentials: Union[ConfluentCredentials, Dict[str, Any]] = None,
        value_format: TValueFormat = None,
        create_topics: bool = None,
        destination_name: str = None,
        environment: str = None,
        **kwargs: Any,
    ) -> None:
        """Configure the Confluent destination that produces rows to Kafka topics.

        All arguments provided here supersede other configuration sources such as environment variables and dlt config files.

        Args:
            credentials (Union[ConfluentCredentials, Dict[str, Any]], optional): Kafka cluster and Schema Registry credentials.
            value_format (TValueFormat, optional): Message value format: `json`, `avro` or `json_schema`. The last two register schemas in Schema Registry.
            create_topics (bool, optional): Creates missing topics before loading.
            destination_name (str, optional): Name of the destination, can be used in config section to differentiate between multiple of the same type
            environment (str, optional): Environment of the destination
            **kwargs (Any, optional): Additional arguments passed to the destination config
        """
        super().__init__(
            credentials=credentials,
            value_format=value_format,
            create_topics=create_topics,
            destination_name=destination_name,
            environment=environment,
            **kwargs,
        )


confluent.register()
