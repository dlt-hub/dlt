from typing import Optional, Sequence

from dlt.common.typing import StrAny, TSecretStrValue
from dlt.common.configuration import configspec
from dlt.common.configuration.specs import BaseConfiguration, RuntimeConfiguration

DBT_SEND_ANONYMOUS_USAGE_STATS_ENV = "DBT_SEND_ANONYMOUS_USAGE_STATS"
DBT_TARGET_ENV = "DBT_TARGET"
"""dbt's environment variable of `--target`"""
DBT_LOG_PATH_ENV = "DBT_LOG_PATH"
"""dbt's environment variable of `--log-path`"""
DBT_LOG_FORMAT_FILE_ENV = "DBT_LOG_FORMAT_FILE"
"""dbt's environment variable of `--log-format-file`"""
DBT_FULL_REFRESH_ENV = "DBT_FULL_REFRESH"
"""dbt's environment variable of `--full-refresh`"""
DUCKLAKE_ATTACH_STATEMENTS_ENV = "DLT_DUCKLAKE_ATTACH_STATEMENTS"
"""JSON list of statements that attach the ducklake to the dbt connection"""
DBT_LOAD_ID_ENV = "DBT_ENV_CUSTOM_ENV_DLT_LOAD_ID"
"""load id of the data that a dbt command produces"""
METADATA_LOAD_ID_KEY = "DLT_LOAD_ID"
"""key of the load id in `metadata.env` of dbt's artifacts: dbt strips the prefix"""


@configspec
class DBTRunnerConfiguration(BaseConfiguration):
    package_location: str = None
    package_repository_branch: Optional[str] = None
    # the default is empty value which will disable custom SSH KEY
    package_repository_ssh_key: Optional[TSecretStrValue] = ""
    package_subdir: Optional[str] = None
    """Folder of `dbt_project.yml` in the git repository or in the local folder of the package.
    Only this folder of a repository is checked out"""
    package_target_path: Optional[str] = None
    """Target path of all dbt commands, absolute or relative to the package. Replaces
    `DBT_TARGET_PATH` and `target-path` of `dbt_project.yml`, which apply when it is not set"""
    package_log_path: Optional[str] = None
    """Log path of all dbt commands, absolute or relative to the package. Replaces
    `DBT_LOG_PATH`"""
    package_log_format_file: Optional[str] = None
    """Format of dbt's log file, ie. `json`. Replaces `DBT_LOG_FORMAT_FILE`"""
    package_profiles_dir: Optional[str] = None
    """Folder with `profiles.yml`. Defaults to the profile of the destination that the runner
    writes to its working dir with `create_package_profile`, otherwise to the folder that dbt
    finds"""
    package_profile_name: Optional[str] = None
    """Profile in `profiles.yml`. Defaults to the profile of the destination with
    `create_package_profile`, otherwise to `profile` in `dbt_project.yml`"""
    package_target: Optional[str] = None
    """Target of the profile. Defaults to `DBT_TARGET`, then to `target` of the profile"""
    create_package_profile: bool = True
    """When True, dbt runs with dlt's bundled profiles and the credentials of the destination"""
    auto_full_refresh_when_out_of_sync: bool = True
    send_anonymous_usage_stats: bool = False
    """Allows dbt to send anonymous usage stats to dbt Labs. Disabled by default"""

    package_additional_vars: Optional[StrAny] = None

    runtime: RuntimeConfiguration = None

    def on_resolved(self) -> None:
        if self.package_repository_ssh_key and self.package_repository_ssh_key[-1] != "\n":
            # must end with new line, otherwise won't be parsed by Crypto
            self.package_repository_ssh_key = self.package_repository_ssh_key + "\n"
