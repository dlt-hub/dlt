from typing import TYPE_CHECKING

from dlt.common.configuration.providers.provider import (
    ConfigProvider,
    EXPLICIT_VALUES_PROVIDER_NAME,
)
from dlt.common.utils import TLazyNames, make_lazy_getattr

if TYPE_CHECKING:
    from dlt.common.configuration.providers.environ import EnvironProvider
    from dlt.common.configuration.providers.dictionary import DictionaryProvider
    from dlt.common.configuration.providers.toml import (
        SecretsTomlProvider,
        ConfigTomlProvider,
        SettingsTomlProvider,
        CONFIG_TOML,
        SECRETS_TOML,
        StringTomlProvider,
    )
    from dlt.common.configuration.providers.doc import CustomLoaderDocProvider
    from dlt.common.configuration.providers.vault import SECRETS_TOML_KEY, VaultDocProvider
    from dlt.common.configuration.providers.google_secrets import GoogleSecretsProvider
    from dlt.common.configuration.providers.aws_secrets import AwsSecretsManagerProvider
    from dlt.common.configuration.providers.context import ContextProvider

_LAZY_NAMES: TLazyNames = {
    "EnvironProvider": ("dlt.common.configuration.providers.environ", "EnvironProvider"),
    "DictionaryProvider": ("dlt.common.configuration.providers.dictionary", "DictionaryProvider"),
    "SecretsTomlProvider": ("dlt.common.configuration.providers.toml", "SecretsTomlProvider"),
    "ConfigTomlProvider": ("dlt.common.configuration.providers.toml", "ConfigTomlProvider"),
    "SettingsTomlProvider": ("dlt.common.configuration.providers.toml", "SettingsTomlProvider"),
    "CONFIG_TOML": ("dlt.common.configuration.providers.toml", "CONFIG_TOML"),
    "SECRETS_TOML": ("dlt.common.configuration.providers.toml", "SECRETS_TOML"),
    "StringTomlProvider": ("dlt.common.configuration.providers.toml", "StringTomlProvider"),
    "CustomLoaderDocProvider": (
        "dlt.common.configuration.providers.doc",
        "CustomLoaderDocProvider",
    ),
    "SECRETS_TOML_KEY": ("dlt.common.configuration.providers.vault", "SECRETS_TOML_KEY"),
    "VaultDocProvider": ("dlt.common.configuration.providers.vault", "VaultDocProvider"),
    "GoogleSecretsProvider": (
        "dlt.common.configuration.providers.google_secrets",
        "GoogleSecretsProvider",
    ),
    "AwsSecretsManagerProvider": (
        "dlt.common.configuration.providers.aws_secrets",
        "AwsSecretsManagerProvider",
    ),
    "ContextProvider": ("dlt.common.configuration.providers.context", "ContextProvider"),
}

if not TYPE_CHECKING:
    __getattr__, __dir__ = make_lazy_getattr(__name__, _LAZY_NAMES)

__all__ = [
    "ConfigProvider",
    "EnvironProvider",
    "DictionaryProvider",
    "SecretsTomlProvider",
    "ConfigTomlProvider",
    "SettingsTomlProvider",
    "CONFIG_TOML",
    "SECRETS_TOML",
    "StringTomlProvider",
    "SECRETS_TOML_KEY",
    "ContextProvider",
    "CustomLoaderDocProvider",
    "VaultDocProvider",
    "GoogleSecretsProvider",
    "AwsSecretsManagerProvider",
    "EXPLICIT_VALUES_PROVIDER_NAME",
]
