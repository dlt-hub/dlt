from typing import List, Literal, Optional, Sequence, Tuple

from dlt.common.configuration.exceptions import ConfigurationValueError
from dlt.common.exceptions import DltException

TLineageFailureReason = Literal[
    "unknown_column",
    "unknown_qualifier",
    "column_not_found",
    "ambiguous_column",
    "unknown_table",
    "unresolved_star",
    "not_select",
    "raw_query",
    "ambiguous_table",
    "other",
]

UNRESOLVED_COLUMN_REASONS: Tuple[TLineageFailureReason, ...] = (
    "unknown_table",
    "unknown_column",
    "column_not_found",
)
"""Failures of a column that can exist in the database and not in the dlt schema"""

MAX_LISTED_NAMES = 50


def join_names(names: Sequence[str]) -> str:
    """Comma-separated `names`, cut at `MAX_LISTED_NAMES`."""
    listed = ", ".join(names[:MAX_LISTED_NAMES])
    if len(names) > MAX_LISTED_NAMES:
        listed += f", ... and {len(names) - MAX_LISTED_NAMES} more"
    return listed


class DatasetException(DltException):
    pass


class DefaultSchemaNotInMainDataset(DatasetException, ConfigurationValueError):
    def __init__(self, schema_name: str, mapped_dataset_name: str, dataset_name: str) -> None:
        self.schema_name = schema_name
        self.mapped_dataset_name = mapped_dataset_name
        self.dataset_name = dataset_name
        super().__init__(
            f"`schema_dataset_names` maps default schema `{schema_name}` to dataset"
            f" `{mapped_dataset_name}`, but the default schema and the pipeline state are always"
            f" stored in the dataset of the pipeline, `{dataset_name}`. Remove `{schema_name}`"
            " from `schema_dataset_names`."
        )


class RelationHasQueryException(DatasetException):
    def __init__(self, attempted_change: str) -> None:
        msg = (
            "This readable relation was created with a provided sql query. You cannot change"
            f" `{attempted_change}`. Please change the original sql query."
        )
        super().__init__(msg)


class RelationUnknownColumnException(DatasetException):
    def __init__(self, column_name: str) -> None:
        msg = (
            f"The selected column `{column_name}` is not known in the dlt schema for this relation."
        )
        super().__init__(msg)


class LineageFailedException(DltException):
    """Raised when dlt cannot compute the lineage of an SQL query against the dlt schema."""

    def __init__(
        self,
        msg: Optional[str] = None,
        *,
        resource_name: Optional[str] = None,
        reason: TLineageFailureReason = "other",
        column: Optional[str] = None,
        query: Optional[str] = None,
        dialect: Optional[str] = None,
        dataset_name: Optional[str] = None,
        table_name: Optional[str] = None,
        notes: Optional[List[str]] = None,
    ) -> None:
        super().__init__(msg)
        self.msg = msg
        self.reason = reason
        self.column = column
        self.query = query
        """Query of the relation in `dialect`, set by `Relation`"""
        self.dialect = dialect
        self.dataset_name = dataset_name
        """Dataset of the relation, set by `Relation`"""
        self.table_name = table_name
        """Table the resource writes to, set by the extractor"""
        self.resource_name = resource_name
        self.notes = notes or []
        """More lines of the message, for example tables that are not in the dlt schema"""

    def __str__(self) -> str:
        head = "dlt cannot compute the lineage of the SQL query"
        if self.dataset_name:
            head += f" for dataset `{self.dataset_name}`"
        if self.resource_name:
            table = f" (table `{self.table_name}`)" if self.table_name else ""
            head = f"In resource `{self.resource_name}`{table}: {head}"
        lines = [f"{head}. {self.msg or 'Unknown error.'}", *self.notes]
        if self.query:
            dialect = f" ({self.dialect})" if self.dialect else ""
            lines.append(f"Query{dialect}: {self.query}")
        return "\n".join(lines)
