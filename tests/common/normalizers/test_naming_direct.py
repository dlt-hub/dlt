import pytest
from typing import List, Type

from dlt.common.normalizers.naming import NamingConvention, direct_ci, direct_cs
from dlt.common.schema.normalizers import naming_from_reference

WHOLE_NAME_CONVENTIONS = [direct_cs.NamingConvention, direct_ci.NamingConvention]
WHOLE_NAME_IDS = ["direct_cs", "direct_ci"]

ODD_NAMES = [
    "stg_stripe__payments",
    "__hevo_id",
    "__index_level_0__",
    "a____b",
    "trail__",
    "Col Space",
    "col-dash",
    "1st_col",
    "café",
    "Straße",
    "MixedCase",
    "x$y",
    "Customers🧑",
]


@pytest.mark.parametrize("name", ODD_NAMES)
def test_names_are_kept(name: str) -> None:
    case_sensitive = direct_cs.NamingConvention()
    assert case_sensitive.is_case_sensitive
    assert case_sensitive.normalize_identifier(name) == name
    assert case_sensitive.normalize_path(name) == name
    assert case_sensitive.normalize_tables_path(name) == name
    case_insensitive = direct_ci.NamingConvention()
    assert not case_insensitive.is_case_sensitive
    assert case_insensitive.normalize_identifier(name) == name.lower()
    assert case_insensitive.normalize_path(name) == name.lower()
    assert case_insensitive.normalize_tables_path(name) == name.lower()


@pytest.mark.parametrize("convention", WHOLE_NAME_CONVENTIONS, ids=WHOLE_NAME_IDS)
def test_normalized_names_do_not_change(convention: Type[NamingConvention]) -> None:
    for max_length in (None, 16):
        naming = convention(max_length)
        for name in ODD_NAMES + ['a"b\nc', "o'clock", " padded \t", "a" * 32]:
            normalized = naming.normalize_path(name)
            assert naming.normalize_path(normalized) == normalized
            assert naming.normalize_tables_path(normalized) == normalized


@pytest.mark.parametrize("convention", WHOLE_NAME_CONVENTIONS, ids=WHOLE_NAME_IDS)
def test_clean_up_and_nest_like_dlt(convention: Type[NamingConvention]) -> None:
    naming = convention()
    # quotes and new lines cannot be part of a name in SQL
    assert naming.normalize_identifier('a"b\nc') == "a_b_c"
    # a path is one name, nested parts are joined with dlt's separator
    assert naming.normalize_path("orders__items") == "orders__items"
    assert naming.make_path("orders", "items") == "orders__items"
    assert naming.break_path("orders__items") == ["orders", "items"]
    # nested names that start or end with `_` collide, as the docs say
    assert naming.make_path("a_", "b") == naming.make_path("a", "_b")
    # a long name is shortened as dlt shortens it, with a tag of the full name
    shortened = convention(max_length=16).normalize_path("a" * 32)
    assert len(shortened) == 16 and shortened != "a" * 16


@pytest.mark.parametrize(
    "path,names",
    [
        ("__hevo_id", ["__hevo_id"]),
        ("trail__", ["trail__"]),
        ("__index_level_0__", ["__index_level_0__"]),
        ("parent____hevo_id", ["parent", "__hevo_id"]),
        ("a___b", ["a", "_b"]),
    ],
    ids=["leading", "trailing", "both-ends", "nested-leading", "nested-odd"],
)
@pytest.mark.parametrize("convention", WHOLE_NAME_CONVENTIONS, ids=WHOLE_NAME_IDS)
def test_break_path_keeps_underscores_on_names(
    convention: Type[NamingConvention], path: str, names: List[str]
) -> None:
    naming = convention()
    assert naming.break_path(path) == names
    # names join back into the path, so a table is found again from its nested names
    assert naming.make_path(*names) == path


@pytest.mark.parametrize("convention", WHOLE_NAME_CONVENTIONS, ids=WHOLE_NAME_IDS)
def test_reference(convention: Type[NamingConvention]) -> None:
    name = convention.name()
    assert name in ("direct_cs", "direct_ci")
    assert type(naming_from_reference(name)) is convention
