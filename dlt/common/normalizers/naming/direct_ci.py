from dlt.common.normalizers.naming.direct_cs import NamingConvention as DirectCsNamingConvention


class NamingConvention(DirectCsNamingConvention):
    """Case insensitive variant of `direct_cs`: names are lower cased."""

    def normalize_identifier(self, identifier: str) -> str:
        return super().normalize_identifier(identifier).lower()

    @property
    def is_case_sensitive(self) -> bool:
        return False
