from typing import ClassVar

from dlt.common.normalizers.naming.direct import NamingConvention as DirectNamingConvention


class NamingConvention(DirectNamingConvention):
    """Case sensitive naming convention that keeps names as they are, with any Unicode character.
    It replaces new lines and quotes with underscores.

    Nested names are joined with `__`, as in dlt's other naming conventions. The convention never
    breaks a name into nested parts, so leading, trailing and repeated underscores stay.
    """

    PATH_SEPARATOR: ClassVar[str] = "__"
    _CLEANUP_TABLE = str.maketrans("\n\r'\"", "____")

    def normalize_path(self, path: str) -> str:
        return self.normalize_identifier(path)

    def normalize_tables_path(self, path: str) -> str:
        return self.normalize_table_identifier(path)
