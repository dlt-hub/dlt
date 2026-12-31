import dataclasses
from typing import Any, ClassVar, Dict, Final, List, Optional

from dlt.common.configuration import configspec
from dlt.common.configuration.exceptions import ConfigurationValueError
from dlt.common.destination.client import DestinationClientDwhWithStagingConfiguration
from dlt.common.configuration.specs import AwsCredentials
from dlt.common.utils import digest128
from dlt.destinations.impl.athena.utils import is_s3_tables_catalog


DEFAULT_AWS_DATA_CATALOG = "awsdatacatalog"
DEFAULT_TABLE_LOCATION_LAYOUT = "{dataset_name}/{table_name}"


@configspec
class LakeformationConfig:
    enabled: Optional[bool] = None
    tags: Optional[Dict[str, str]] = None


@configspec
class AthenaClientConfiguration(DestinationClientDwhWithStagingConfiguration):
    destination_type: Final[str] = dataclasses.field(default="athena", init=False, repr=False, compare=False)  # type: ignore[misc]
    query_result_bucket: Optional[str] = None
    credentials: AwsCredentials = None
    athena_work_group: Optional[str] = None
    aws_data_catalog: str = DEFAULT_AWS_DATA_CATALOG
    staging_aws_data_catalog: Optional[str] = None
    connection_params: Optional[Dict[str, Any]] = None
    force_iceberg: Optional[bool] = None
    table_location_layout: Optional[str] = DEFAULT_TABLE_LOCATION_LAYOUT
    table_bucket_url: Optional[str] = None
    table_properties: Optional[Dict[str, str]] = None
    lakeformation_config: Optional[LakeformationConfig] = None
    info_tables_query_threshold: int = 90
    # athena slows down when this value is too high, see for context:
    # https://github.com/dlt-hub/dlt/issues/2529
    db_location: Optional[str] = None

    __config_gen_annotations__: ClassVar[List[str]] = [
        "query_result_bucket",
        "athena_work_group",
        "aws_data_catalog",
        "info_tables_query_threshold",
    ]

    def to_connector_params(self, use_catalog_name: bool = True) -> Dict[str, Any]:
        native_credentials = self.credentials.to_native_representation()
        # pyathena's wrap_unload concatenates s3_staging_dir with "unload/" without
        # a separator, so we must ensure the trailing slash is present
        s3_staging_dir = self.query_result_bucket
        if s3_staging_dir and not s3_staging_dir.endswith("/"):
            s3_staging_dir += "/"
        return {
            "s3_staging_dir": s3_staging_dir,
            "work_group": self.athena_work_group,
            "catalog_name": self.aws_data_catalog if use_catalog_name else None,
            **(self.connection_params or {}),
            **native_credentials,
        }

    def _is_s3_tables_catalog(self) -> bool:
        return is_s3_tables_catalog(self.aws_data_catalog)

    def data_location(self) -> str:
        """Returns region/catalog, or just the catalog when region is unavailable."""
        # athena catalog names are case-insensitive, AWS docs spell the default `AwsDataCatalog`
        catalog = (self.aws_data_catalog or DEFAULT_AWS_DATA_CATALOG).lower()
        region = None
        if self.credentials:
            region = self.credentials.region_name

        if region:
            return f"{region}/{catalog}"
        return catalog

    def fingerprint(self) -> str:
        """Returns a fingerprint of the physical Athena location."""
        # a fingerprint can say "cannot compute", where a location raises instead
        try:
            return digest128(self.data_location())
        except ConfigurationValueError:
            return ""

    def __str__(self) -> str:
        """Return displayable destination location"""
        if self.staging_config:
            return f"{self.staging_config} on {self.aws_data_catalog}"
        else:
            return "[no staging set]"
