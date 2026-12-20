from typing import TYPE_CHECKING

from dlt.common.utils import TLazyNames, make_lazy_getattr

if TYPE_CHECKING:
    from dlt.common.configuration.specs.base_configuration import (
        BaseConfiguration,
        CredentialsConfiguration,
        CredentialsWithDefault,
        ContainerInjectableContext,
        extract_inner_hint,
        is_base_configuration_inner_hint,
        configspec,
    )
    from dlt.common.configuration.specs.config_section_context import ConfigSectionContext
    from dlt.common.configuration.specs.gcp_credentials import (
        GcpServiceAccountCredentialsWithoutDefaults,
        GcpServiceAccountCredentials,
        GcpOAuthCredentialsWithoutDefaults,
        GcpOAuthCredentials,
        GcpCredentials,
        GcpServiceAccountCredentialsWithoutDefaults as GcpClientCredentials,
        GcpServiceAccountCredentials as GcpClientCredentialsWithDefault,
    )
    from dlt.common.configuration.specs.connection_string_credentials import (
        ConnectionStringCredentials,
    )
    from dlt.common.configuration.specs.api_credentials import OAuth2Credentials
    from dlt.common.configuration.specs.aws_credentials import (
        AwsCredentials,
        AwsCredentialsWithoutDefaults,
    )
    from dlt.common.configuration.specs.azure_credentials import (
        AzureCredentials,
        AzureCredentialsWithoutDefaults,
        AzureServicePrincipalCredentials,
        AzureServicePrincipalCredentialsWithoutDefaults,
        AnyAzureCredentials,
    )
    from dlt.common.configuration.specs.hf_credentials import HfCredentials
    from dlt.common.configuration.specs.sftp_credentials import SFTPCredentials
    from dlt.common.configuration.specs.pluggable_run_context import PluggableRunContext
    from dlt.common.configuration.specs.timezone_context import TimezoneContext
    from dlt.common.configuration.specs.runtime_configuration import (
        RuntimeConfiguration,
        RunConfiguration,
    )

_LAZY_NAMES: TLazyNames = {
    "BaseConfiguration": ("dlt.common.configuration.specs.base_configuration", "BaseConfiguration"),
    "CredentialsConfiguration": (
        "dlt.common.configuration.specs.base_configuration",
        "CredentialsConfiguration",
    ),
    "CredentialsWithDefault": (
        "dlt.common.configuration.specs.base_configuration",
        "CredentialsWithDefault",
    ),
    "ContainerInjectableContext": (
        "dlt.common.configuration.specs.base_configuration",
        "ContainerInjectableContext",
    ),
    "extract_inner_hint": (
        "dlt.common.configuration.specs.base_configuration",
        "extract_inner_hint",
    ),
    "is_base_configuration_inner_hint": (
        "dlt.common.configuration.specs.base_configuration",
        "is_base_configuration_inner_hint",
    ),
    "configspec": ("dlt.common.configuration.specs.base_configuration", "configspec"),
    "ConfigSectionContext": (
        "dlt.common.configuration.specs.config_section_context",
        "ConfigSectionContext",
    ),
    "GcpServiceAccountCredentialsWithoutDefaults": (
        "dlt.common.configuration.specs.gcp_credentials",
        "GcpServiceAccountCredentialsWithoutDefaults",
    ),
    "GcpServiceAccountCredentials": (
        "dlt.common.configuration.specs.gcp_credentials",
        "GcpServiceAccountCredentials",
    ),
    "GcpOAuthCredentialsWithoutDefaults": (
        "dlt.common.configuration.specs.gcp_credentials",
        "GcpOAuthCredentialsWithoutDefaults",
    ),
    "GcpOAuthCredentials": (
        "dlt.common.configuration.specs.gcp_credentials",
        "GcpOAuthCredentials",
    ),
    "GcpCredentials": ("dlt.common.configuration.specs.gcp_credentials", "GcpCredentials"),
    "ConnectionStringCredentials": (
        "dlt.common.configuration.specs.connection_string_credentials",
        "ConnectionStringCredentials",
    ),
    "OAuth2Credentials": ("dlt.common.configuration.specs.api_credentials", "OAuth2Credentials"),
    "AwsCredentials": ("dlt.common.configuration.specs.aws_credentials", "AwsCredentials"),
    "AwsCredentialsWithoutDefaults": (
        "dlt.common.configuration.specs.aws_credentials",
        "AwsCredentialsWithoutDefaults",
    ),
    "AzureCredentials": ("dlt.common.configuration.specs.azure_credentials", "AzureCredentials"),
    "AzureCredentialsWithoutDefaults": (
        "dlt.common.configuration.specs.azure_credentials",
        "AzureCredentialsWithoutDefaults",
    ),
    "AzureServicePrincipalCredentials": (
        "dlt.common.configuration.specs.azure_credentials",
        "AzureServicePrincipalCredentials",
    ),
    "AzureServicePrincipalCredentialsWithoutDefaults": (
        "dlt.common.configuration.specs.azure_credentials",
        "AzureServicePrincipalCredentialsWithoutDefaults",
    ),
    "AnyAzureCredentials": (
        "dlt.common.configuration.specs.azure_credentials",
        "AnyAzureCredentials",
    ),
    "HfCredentials": ("dlt.common.configuration.specs.hf_credentials", "HfCredentials"),
    "SFTPCredentials": ("dlt.common.configuration.specs.sftp_credentials", "SFTPCredentials"),
    "GcpClientCredentials": (
        "dlt.common.configuration.specs.gcp_credentials",
        "GcpServiceAccountCredentialsWithoutDefaults",
    ),
    "GcpClientCredentialsWithDefault": (
        "dlt.common.configuration.specs.gcp_credentials",
        "GcpServiceAccountCredentials",
    ),
    "PluggableRunContext": (
        "dlt.common.configuration.specs.pluggable_run_context",
        "PluggableRunContext",
    ),
    "TimezoneContext": ("dlt.common.configuration.specs.timezone_context", "TimezoneContext"),
    "RuntimeConfiguration": (
        "dlt.common.configuration.specs.runtime_configuration",
        "RuntimeConfiguration",
    ),
    "RunConfiguration": (
        "dlt.common.configuration.specs.runtime_configuration",
        "RunConfiguration",
    ),
}

if not TYPE_CHECKING:
    __getattr__, __dir__ = make_lazy_getattr(__name__, _LAZY_NAMES)


__all__ = [
    "RuntimeConfiguration",
    "RunConfiguration",
    "BaseConfiguration",
    "CredentialsConfiguration",
    "CredentialsWithDefault",
    "ContainerInjectableContext",
    "extract_inner_hint",
    "is_base_configuration_inner_hint",
    "configspec",
    "PluggableRunContext",
    "TimezoneContext",
    "ConfigSectionContext",
    "GcpServiceAccountCredentialsWithoutDefaults",
    "GcpServiceAccountCredentials",
    "GcpOAuthCredentialsWithoutDefaults",
    "GcpOAuthCredentials",
    "GcpCredentials",
    "ConnectionStringCredentials",
    "OAuth2Credentials",
    "AwsCredentials",
    "AwsCredentialsWithoutDefaults",
    "AzureCredentials",
    "AzureCredentialsWithoutDefaults",
    "AzureServicePrincipalCredentials",
    "AzureServicePrincipalCredentialsWithoutDefaults",
    "AnyAzureCredentials",
    "GcpClientCredentials",
    "GcpClientCredentialsWithDefault",
    "HfCredentials",
    "SFTPCredentials",
]
