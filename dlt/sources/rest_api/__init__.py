"""Generic API Source"""

from typing import TYPE_CHECKING, List, Optional, Union

import dlt
from dlt.common.utils import TLazyNames, make_lazy_getattr
from dlt.extract import decorators
from dlt.extract.resource import DltResource
from dlt.sources.rest_api.typing import ClientConfig, EndpointResource, EndpointResourceBase

if TYPE_CHECKING:
    from dlt.sources.helpers.rest_client.auth import (
        APIKeyAuth,
        AuthConfigBase,
        BearerTokenAuth,
        HttpBasicAuth,
        OAuth2ClientCredentials,
    )
    from requests.auth import (
        AuthBase,
    )
    from dlt.sources.rest_api.typing import (
        AuthConfig,
        Endpoint,
        IncrementalParamConfig,
        ParamBindType,
        ProcessingSteps,
        RESTAPIConfig,
        ResolveParamConfig,
        ResolvedParam,
    )
    from dlt.sources.helpers.rest_client.paginators import (
        BasePaginator,
    )
    from dlt.extract import (
        DltSource,
        Incremental,
    )
    from dlt.sources.helpers.rest_client.typing import (
        HTTPMethodBasic,
    )
    from dlt.sources.rest_api.config_setup import (
        IncrementalParam,
        build_resource_dependency_graph,
        convert_incremental_values,
        create_auth,
        create_paginator,
        create_response_hooks,
        expand_placeholders,
        paginate_dependent_resource,
        paginate_resource,
        process_parent_data_item,
        record_endpoint_input,
        setup_incremental_object,
    )
    from dlt.sources.rest_api.resources import (
        MIN_SECRET_MASKING_LENGTH,
        PARAM_TYPES,
        SENSITIVE_KEYS,
        _mask_secret,
        _mask_secrets,
        _mask_secrets_dict,
        _validate_config,
        _validate_param_type,
        create_resources,
        rest_api_resources,
        rest_api_source,
    )
    from dlt.sources.helpers.rest_client import (
        RESTClient,
    )
    from dlt.sources.helpers.rest_client.redaction import (
        SENSITIVE_PARAMS,
    )
    from dlt.common.schema.schema import (
        Schema,
    )
    from dlt.common.schema.typing import (
        TSchemaContract,
    )
    from dlt.common.exceptions import (
        ValueErrorWithKnownValues,
    )
    from dlt.sources.rest_api.utils import (
        check_connection,
    )
    from dlt.common.utils import (
        exclude_keys,
    )
    from dlt.common import (
        jsonpath,
    )
    from dlt.common.validation import (
        validate_dict,
    )

_LAZY_NAMES: TLazyNames = {
    "APIKeyAuth": ("dlt.sources.helpers.rest_client.auth", "APIKeyAuth"),
    "AuthConfigBase": ("dlt.sources.helpers.rest_client.auth", "AuthConfigBase"),
    "BearerTokenAuth": ("dlt.sources.helpers.rest_client.auth", "BearerTokenAuth"),
    "HttpBasicAuth": ("dlt.sources.helpers.rest_client.auth", "HttpBasicAuth"),
    "OAuth2ClientCredentials": ("dlt.sources.helpers.rest_client.auth", "OAuth2ClientCredentials"),
    "AuthBase": ("requests.auth", "AuthBase"),
    "AuthConfig": ("dlt.sources.rest_api.typing", "AuthConfig"),
    "Endpoint": ("dlt.sources.rest_api.typing", "Endpoint"),
    "IncrementalParamConfig": ("dlt.sources.rest_api.typing", "IncrementalParamConfig"),
    "ParamBindType": ("dlt.sources.rest_api.typing", "ParamBindType"),
    "ProcessingSteps": ("dlt.sources.rest_api.typing", "ProcessingSteps"),
    "RESTAPIConfig": ("dlt.sources.rest_api.typing", "RESTAPIConfig"),
    "ResolveParamConfig": ("dlt.sources.rest_api.typing", "ResolveParamConfig"),
    "ResolvedParam": ("dlt.sources.rest_api.typing", "ResolvedParam"),
    "BasePaginator": ("dlt.sources.helpers.rest_client.paginators", "BasePaginator"),
    "DltSource": ("dlt.extract", "DltSource"),
    "Incremental": ("dlt.extract", "Incremental"),
    "HTTPMethodBasic": ("dlt.sources.helpers.rest_client.typing", "HTTPMethodBasic"),
    "IncrementalParam": ("dlt.sources.rest_api.config_setup", "IncrementalParam"),
    "build_resource_dependency_graph": (
        "dlt.sources.rest_api.config_setup",
        "build_resource_dependency_graph",
    ),
    "convert_incremental_values": (
        "dlt.sources.rest_api.config_setup",
        "convert_incremental_values",
    ),
    "create_auth": ("dlt.sources.rest_api.config_setup", "create_auth"),
    "create_paginator": ("dlt.sources.rest_api.config_setup", "create_paginator"),
    "create_response_hooks": ("dlt.sources.rest_api.config_setup", "create_response_hooks"),
    "expand_placeholders": ("dlt.sources.rest_api.config_setup", "expand_placeholders"),
    "paginate_dependent_resource": (
        "dlt.sources.rest_api.config_setup",
        "paginate_dependent_resource",
    ),
    "paginate_resource": ("dlt.sources.rest_api.config_setup", "paginate_resource"),
    "process_parent_data_item": ("dlt.sources.rest_api.config_setup", "process_parent_data_item"),
    "record_endpoint_input": ("dlt.sources.rest_api.config_setup", "record_endpoint_input"),
    "setup_incremental_object": ("dlt.sources.rest_api.config_setup", "setup_incremental_object"),
    "MIN_SECRET_MASKING_LENGTH": ("dlt.sources.rest_api.resources", "MIN_SECRET_MASKING_LENGTH"),
    "PARAM_TYPES": ("dlt.sources.rest_api.resources", "PARAM_TYPES"),
    "SENSITIVE_KEYS": ("dlt.sources.rest_api.resources", "SENSITIVE_KEYS"),
    "_mask_secret": ("dlt.sources.rest_api.resources", "_mask_secret"),
    "_mask_secrets": ("dlt.sources.rest_api.resources", "_mask_secrets"),
    "_mask_secrets_dict": ("dlt.sources.rest_api.resources", "_mask_secrets_dict"),
    "_validate_config": ("dlt.sources.rest_api.resources", "_validate_config"),
    "_validate_param_type": ("dlt.sources.rest_api.resources", "_validate_param_type"),
    "create_resources": ("dlt.sources.rest_api.resources", "create_resources"),
    "rest_api_resources": ("dlt.sources.rest_api.resources", "rest_api_resources"),
    "rest_api_source": ("dlt.sources.rest_api.resources", "rest_api_source"),
    "RESTClient": ("dlt.sources.helpers.rest_client", "RESTClient"),
    "SENSITIVE_PARAMS": ("dlt.sources.helpers.rest_client.redaction", "SENSITIVE_PARAMS"),
    "Schema": ("dlt.common.schema.schema", "Schema"),
    "TSchemaContract": ("dlt.common.schema.typing", "TSchemaContract"),
    "ValueErrorWithKnownValues": ("dlt.common.exceptions", "ValueErrorWithKnownValues"),
    "check_connection": ("dlt.sources.rest_api.utils", "check_connection"),
    "exclude_keys": ("dlt.common.utils", "exclude_keys"),
    "jsonpath": ("dlt.common", "jsonpath"),
    "validate_dict": ("dlt.common.validation", "validate_dict"),
}

if not TYPE_CHECKING:
    __getattr__, __dir__ = make_lazy_getattr(__name__, _LAZY_NAMES)


@decorators.source
def rest_api(
    client: ClientConfig = dlt.config.value,
    resources: List[Union[str, EndpointResource, DltResource]] = dlt.config.value,
    resource_defaults: Optional[EndpointResourceBase] = None,
) -> List[DltResource]:
    """Creates and configures a REST API source with default settings"""
    from dlt.sources.rest_api.resources import rest_api_resources

    return rest_api_resources(
        {
            "client": client,
            "resources": resources,
            "resource_defaults": resource_defaults,
        }
    )
