import binascii
from os.path import isfile, join
from typing import Any, ClassVar, Optional, IO

from dlt.common.typing import Annotated, TSecretStrValue
from dlt.common.utils import encoding_for_mode, reveal_pseudo_secret
from dlt.common.configuration.specs.base_configuration import (
    BaseConfiguration,
    EnvironOnly,
    UnsetWhenEmpty,
    configspec,
)
from dlt.common.configuration.exceptions import ConfigFileNotFoundException
from dlt.common.runtime.exec_info import platform_supports_threading


@configspec
class RuntimeConfiguration(BaseConfiguration):
    pipeline_name: Optional[str] = None
    """Pipeline name used as component in logging, must be explicitly set"""
    sentry_dsn: Optional[str] = None  # keep None to disable Sentry
    slack_incoming_hook: Optional[TSecretStrValue] = None
    dlthub_telemetry: bool = True  # enable or disable dlthub telemetry
    dlthub_telemetry_endpoint: Optional[str] = "https://telemetry.scalevector.ai"
    dlthub_telemetry_segment_write_key: Optional[str] = None
    log_format: str = (
        "{asctime}|[{levelname}]|{process}|{thread}|{name}|{filename}|{funcName}:{lineno}|{message}"
    )
    log_level: str = "WARNING"
    request_timeout: float = 60
    """Timeout for http requests"""
    request_max_attempts: int = 5
    """Max retry attempts for http clients"""
    request_backoff_factor: float = 1
    """Multiplier applied to exponential retry delay for http requests"""
    request_max_retry_delay: float = 300
    """Maximum delay between http request retries (caps both exponential backoff and Retry-After delays)"""
    config_files_storage_path: str = "/run/config/"
    """Platform connection"""
    dlthub_dsn: Optional[TSecretStrValue] = None
    run_id: Optional[str] = None
    attempt: Annotated[int, EnvironOnly(), UnsetWhenEmpty()] = 1
    """Attempt number of this run, starting at 1. The platform sets it from the environment."""
    run_number: Annotated[Optional[int], EnvironOnly(), UnsetWhenEmpty()] = None
    """Run number shared by every attempt of the same run."""
    previous_attempt_run_id: Annotated[Optional[str], EnvironOnly(), UnsetWhenEmpty()] = None
    """Run id of the attempt this one retries."""
    max_retries: Annotated[int, EnvironOnly(), UnsetWhenEmpty()] = 0
    """Retries allowed after the first attempt. `0` when retries are off."""
    http_show_error_body: bool = False
    """Include HTTP response body in raised exceptions/logs. Default is False"""
    http_max_error_body_length: int = 8192
    """Maximum length of HTTP error response body to include in logs/exceptions"""

    __section__: ClassVar[str] = "runtime"

    @property
    def is_retry(self) -> bool:
        """Whether this process is a retry of an earlier attempt."""
        return self.attempt > 1

    @property
    def in_retry_chain(self) -> bool:
        """Whether the platform may retry this run, or this process is already a retry."""
        return self.max_retries > 0 or self.is_retry

    def on_resolved(self) -> None:
        # out of range is the same as no retry being defined
        if self.attempt < 1:
            self.attempt = 1
        if self.max_retries < 0:
            self.max_retries = 0

        if self.slack_incoming_hook:
            # it may be obfuscated base64 value
            # TODO: that needs to be removed ASAP
            try:
                self.slack_incoming_hook = TSecretStrValue(
                    reveal_pseudo_secret(self.slack_incoming_hook, b"dlt-runtime-2022")
                )
            except binascii.Error:
                # just keep the original value
                pass

        # telemetry uses threading
        if not platform_supports_threading():
            self.dlthub_telemetry = False

    def has_configuration_file(self, name: str) -> bool:
        return isfile(self.get_configuration_file_path(name))

    def open_configuration_file(self, name: str, mode: str) -> IO[Any]:
        path = self.get_configuration_file_path(name)
        if not self.has_configuration_file(name):
            raise ConfigFileNotFoundException(path)
        return open(path, mode, encoding=encoding_for_mode(mode))

    def get_configuration_file_path(self, name: str) -> str:
        return join(self.config_files_storage_path, name)


# backward compatibility
RunConfiguration = RuntimeConfiguration
