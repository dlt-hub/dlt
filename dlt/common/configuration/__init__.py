from typing import TYPE_CHECKING

from dlt.common.configuration.exceptions import (
    ConfigFieldMissingException,
    ConfigValueCannotBeCoercedException,
    ConfigFileNotFoundException,
    ConfigurationValueError,
)
from dlt.common.utils import TLazyNames, make_lazy_getattr

if TYPE_CHECKING:
    from dlt.common.configuration.specs.base_configuration import (
        configspec,
        is_valid_hint,
        is_secret_hint,
        resolve_type,
        NotResolved,
    )
    from dlt.common.configuration.specs import known_sections
    from dlt.common.configuration.resolve import resolve_configuration, inject_section
    from dlt.common.configuration.inject import (
        with_config,
        last_config,
        get_fun_spec,
        create_resolved_partial,
    )

_LAZY_NAMES: TLazyNames = {
    "configspec": ("dlt.common.configuration.specs.base_configuration", "configspec"),
    "is_valid_hint": ("dlt.common.configuration.specs.base_configuration", "is_valid_hint"),
    "is_secret_hint": ("dlt.common.configuration.specs.base_configuration", "is_secret_hint"),
    "resolve_type": ("dlt.common.configuration.specs.base_configuration", "resolve_type"),
    "NotResolved": ("dlt.common.configuration.specs.base_configuration", "NotResolved"),
    "known_sections": ("dlt.common.configuration.specs.known_sections", None),
    "resolve_configuration": ("dlt.common.configuration.resolve", "resolve_configuration"),
    "inject_section": ("dlt.common.configuration.resolve", "inject_section"),
    "with_config": ("dlt.common.configuration.inject", "with_config"),
    "last_config": ("dlt.common.configuration.inject", "last_config"),
    "get_fun_spec": ("dlt.common.configuration.inject", "get_fun_spec"),
    "create_resolved_partial": ("dlt.common.configuration.inject", "create_resolved_partial"),
}

if not TYPE_CHECKING:
    __getattr__, __dir__ = make_lazy_getattr(__name__, _LAZY_NAMES)


__all__ = [
    "configspec",
    "is_valid_hint",
    "is_secret_hint",
    "NotResolved",
    "resolve_type",
    "known_sections",
    "resolve_configuration",
    "inject_section",
    "with_config",
    "last_config",
    "get_fun_spec",
    "create_resolved_partial",
    "ConfigFieldMissingException",
    "ConfigValueCannotBeCoercedException",
    "ConfigFileNotFoundException",
    "ConfigurationValueError",
]
