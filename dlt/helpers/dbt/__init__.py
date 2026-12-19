from typing import TYPE_CHECKING

from dlt.common.utils import TLazyNames, make_lazy_getattr

if TYPE_CHECKING:
    from dlt.helpers.dbt.package import (
        DEFAULT_DBT_VERSION,
        DBT_DESTINATION_MAP,
        SNOWFLAKE_AUTHENTICATOR_PROFILES,
        _create_dbt_deps,
        _default_profile_name,
        create_venv,
        package_runner,
        restore_venv,
    )
    from dlt.helpers.dbt.runner import DBTPackageRunner, create_runner

_LAZY_NAMES: TLazyNames = {
    "DEFAULT_DBT_VERSION": ("dlt.helpers.dbt.package", "DEFAULT_DBT_VERSION"),
    "DBT_DESTINATION_MAP": ("dlt.helpers.dbt.package", "DBT_DESTINATION_MAP"),
    "SNOWFLAKE_AUTHENTICATOR_PROFILES": (
        "dlt.helpers.dbt.package",
        "SNOWFLAKE_AUTHENTICATOR_PROFILES",
    ),
    "_create_dbt_deps": ("dlt.helpers.dbt.package", "_create_dbt_deps"),
    "_default_profile_name": ("dlt.helpers.dbt.package", "_default_profile_name"),
    "create_venv": ("dlt.helpers.dbt.package", "create_venv"),
    "package_runner": ("dlt.helpers.dbt.package", "package_runner"),
    "restore_venv": ("dlt.helpers.dbt.package", "restore_venv"),
    "DBTPackageRunner": ("dlt.helpers.dbt.runner", "DBTPackageRunner"),
    "create_runner": ("dlt.helpers.dbt.runner", "create_runner"),
}

if not TYPE_CHECKING:
    __getattr__, __dir__ = make_lazy_getattr(
        __name__, _LAZY_NAMES, moved_to="dlt.helpers.dbt.package"
    )
