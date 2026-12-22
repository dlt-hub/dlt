import re
from typing import ClassVar, Sequence

from dlt.common.normalizers.naming.direct import NamingConvention as DirectNamingConvention

RE_PATH_SEPARATOR = re.compile(r"(?<=[^_])__(?=.)")
"""`__` that follows a name character and is followed by more of the path"""


class NamingConvention(DirectNamingConvention):
    """Case sensitive naming convention that keeps names as they are, with any Unicode character.
    It replaces new lines and quotes with underscores.

    Nested names are joined with `__`, as in `snake_case`. The convention never breaks a name into
    nested parts, so leading, trailing and repeated underscores stay. Nested names may collide, ie.
    `a_` + `b` and `a` + `_b` both give `a___b`.
    """

    PATH_SEPARATOR: ClassVar[str] = "__"
    _CLEANUP_TABLE = str.maketrans("\n\r'\"", "____")

    def normalize_path(self, path: str) -> str:
        return self.normalize_identifier(path)

    def normalize_tables_path(self, path: str) -> str:
        return self.normalize_table_identifier(path)

    def break_path(self, path: str) -> Sequence[str]:
        """Breaks `path` into names. Underscores next to a separator stay on the names, so the names
        join back into `path`."""
        return [ident for ident in RE_PATH_SEPARATOR.split(path) if ident.strip()]
