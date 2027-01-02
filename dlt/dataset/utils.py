from copy import copy
from typing import Dict, Iterable, Optional, Sequence, Tuple, Union
from dlt.common.exceptions import MissingDependencyException
from dlt.common.destination import AnyDestination, Destination
from dlt.common.destination.client import (
    JobClientBase,
    DestinationClientDwhConfiguration,
    DestinationClientStagingConfiguration,
    DestinationClientConfiguration,
    DestinationClientDwhWithStagingConfiguration,
)
from dlt.common.schema import Schema
from dlt.dataset.exceptions import DefaultSchemaNotInMainDataset

TDatasetSchemaArg = Union[Schema, str, Sequence[Union[Schema, str]], None]
"""A dlt schema, the name of a schema stored in the dataset, or a sequence of both"""


def schema_arg_as_list(schema: TDatasetSchemaArg) -> Sequence[Union[Schema, str]]:
    if schema is None:
        return []
    return [schema] if isinstance(schema, (str, Schema)) else schema


def get_schema_name(schema: Union[Schema, str]) -> str:
    return schema if isinstance(schema, str) else schema.name


def find_table_schema(schemas: Sequence[Schema], table_name: str) -> Schema:
    """Find the first of `schemas` that has `table_name`.

    Raises:
        ValueError: If no schema has the table.
    """
    for schema in schemas:
        if table_name in schema.tables:
            return schema
    raise ValueError(f"Table `{table_name}` not found in dataset schema")


def normalize_dataset_name(destination: Optional[AnyDestination], dataset_name: str) -> str:
    """Returns the name of the dataset that `destination` creates for `dataset_name`."""
    if not destination:
        return dataset_name
    config = destination.configuration(
        get_destination_client_initial_config(destination, dataset_name), accept_partial=True
    )
    if not isinstance(config, DestinationClientDwhConfiguration):
        return dataset_name
    return config.normalize_dataset_name(Schema("main"))


def check_schema_dataset_names(
    destination: Optional[AnyDestination],
    dataset_name: str,
    default_schema_name: Optional[str],
    schema_dataset_names: Optional[Dict[str, str]],
) -> None:
    """Checks that the default schema stays in `dataset_name`.

    Raises:
        DefaultSchemaNotInMainDataset: If the default schema is mapped to another dataset.
    """
    if not schema_dataset_names:
        return
    mapped_dataset_name = schema_dataset_names.get(default_schema_name, dataset_name)
    # a mapped name is used as it is, `dataset_name` is normalized
    if mapped_dataset_name != dataset_name and mapped_dataset_name != normalize_dataset_name(
        destination, dataset_name
    ):
        raise DefaultSchemaNotInMainDataset(default_schema_name, mapped_dataset_name, dataset_name)


def get_destination_for_schemas(
    destination: AnyDestination,
    schema_names: Sequence[str],
    schema_dataset_names: Optional[Dict[str, str]],
) -> AnyDestination:
    """Returns the destination that reads the dataset that stores `schema_names`. A dataset of
    schemas in `schema_dataset_names` keeps its name as it is."""
    if not schema_names or not set(schema_names).issubset(schema_dataset_names or {}):
        return destination
    destination = copy(destination)
    # an explicit value wins over configured ones
    destination.config_params = {
        **destination.config_params,
        "enable_dataset_name_normalization": False,
    }
    return destination


def get_destination_client_initial_config(
    destination: AnyDestination,
    dataset_name: str,
    multi_dataset_default_schema_name: str = None,
    as_staging: bool = False,
    schema_dataset_names: Optional[Dict[str, str]] = None,
) -> DestinationClientConfiguration:
    client_spec = destination.spec

    # this client supports many schemas and datasets
    if issubclass(client_spec, DestinationClientDwhConfiguration):
        if issubclass(client_spec, DestinationClientStagingConfiguration):
            config: DestinationClientDwhConfiguration = client_spec(
                as_staging_destination=as_staging
            )
        else:
            config = client_spec()
        config._bind_dataset_name(
            dataset_name,
            default_schema_name=multi_dataset_default_schema_name,
            schema_dataset_names=schema_dataset_names,
        )
    else:
        config = client_spec()  # type: ignore[assignment]

    return config


def get_schema_locations(
    destination: AnyDestination,
    dataset_name: str,
    schema_names: Iterable[str],
    default_schema_name: Optional[str],
    schema_dataset_names: Optional[Dict[str, str]],
    use_single_dataset: bool,
) -> Dict[str, str]:
    """Returns the name of the dataset that stores each of `schema_names`, before normalization,
    as `get_destination_clients` names it. A destination without datasets stores all of them in
    `dataset_name`.

    Raises:
        DefaultSchemaNotInMainDataset: If the default schema is mapped to another dataset.
    """
    check_schema_dataset_names(destination, dataset_name, default_schema_name, schema_dataset_names)
    config = get_destination_client_initial_config(
        destination,
        dataset_name,
        multi_dataset_default_schema_name=None if use_single_dataset else default_schema_name,
        schema_dataset_names=schema_dataset_names,
    )
    if not isinstance(config, DestinationClientDwhConfiguration):
        return dict.fromkeys(schema_names, dataset_name)
    locations = {name: config._make_dataset_name(name) for name in schema_names}
    if schema_dataset_names:
        normalized_dataset_name = normalize_dataset_name(destination, dataset_name)
        for schema_name, location in locations.items():
            if location == normalized_dataset_name:
                locations[schema_name] = dataset_name
    return locations


def get_destination_clients(
    schema: Schema,
    destination: AnyDestination = None,
    destination_dataset_name: str = None,
    multi_dataset_default_schema_name: str = None,
    staging: AnyDestination = None,
    staging_dataset_name: str = None,
    schema_dataset_names: Optional[Dict[str, str]] = None,
) -> Tuple[JobClientBase, JobClientBase]:
    """Creates destination and/or staging job clients and binds them to `schema` and dataset names.
    Configuration in destination SPEC will be resolved.

    if `multi_dataset_default_schema_name` is set, each `schema` gets own dataset name
    as `dataset_name__{schema.name}`, except the default schema that gets `dataset_name`

    `schema_dataset_names` replaces those names: a mapped schema gets the dataset name mapped to it,
    as it is, any other `dataset_name`.
    """

    destination = Destination.from_reference(destination) if destination else None
    staging = Destination.from_reference(staging) if staging else None

    try:
        # resolve staging config in order to pass it to destination client config
        staging_client = None
        if staging:
            staging_initial_config = get_destination_client_initial_config(
                staging,
                dataset_name=staging_dataset_name,
                multi_dataset_default_schema_name=multi_dataset_default_schema_name,
                as_staging=True,
                schema_dataset_names=schema_dataset_names,
            )
            # create the client - that will also resolve the config
            staging_client = staging.client(schema, staging_initial_config)

        initial_config = get_destination_client_initial_config(
            destination,
            dataset_name=destination_dataset_name,
            multi_dataset_default_schema_name=multi_dataset_default_schema_name,
            schema_dataset_names=schema_dataset_names,
        )

        # attach the staging client config to destination client config - if its type supports it
        if (
            staging_client
            and isinstance(initial_config, DestinationClientDwhWithStagingConfiguration)
            and isinstance(staging_client.config, DestinationClientStagingConfiguration)
        ):
            initial_config.staging_config = staging_client.config
        # create instance with initial_config properly set
        client = destination.client(schema, initial_config)
        return client, staging_client
    except ModuleNotFoundError:
        # TODO: support destinations defined in other packages ie. by importing
        # top level module of destination type and getting PKG_NAME from version module of it
        from dlt import version

        client_spec = destination.spec()
        raise MissingDependencyException(
            f"{client_spec.destination_type} destination",
            [f"{version.DLT_PKG_NAME}[{client_spec.destination_type}]"],
            "Dependencies for specific destinations are available as extras of dlt",
        )
