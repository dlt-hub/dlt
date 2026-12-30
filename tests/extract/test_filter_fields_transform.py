from copy import deepcopy
import re

from dlt.extract.items_transform import FilterFieldsItem, filter_item_fields


def test_filter_item_fields_exclude_with_include_exceptions() -> None:
    row = {
        "id": 1,
        "name": "ok",
        "is_flagged": True,
        "metadata": {"user": "alice", "ts": 123},
        "data": {
            "secret": "drop",
            "custom": "remains",
            "custom_other": {"goes": "drop"},
        },
        "custom_data": {
            "excluded_path": {"a": 1},
            "included_object": {
                "keep_a": 10,
                "keep_b": False,
                "keep_zero": 0,
                "keep_none": None,
            },
        },
    }
    original = deepcopy(row)

    excludes = ["re:^metadata", "re:^is_flagged$", "re:^data", "re:^custom_data"]
    includes = ["re:^data__custom$", "re:^custom_data__included_object__"]

    filtered = filter_item_fields(row, excludes=excludes, includes=includes)

    assert row == original
    assert filtered == {
        "id": 1,
        "name": "ok",
        "data": {"custom": "remains"},
        "custom_data": {
            "included_object": {
                "keep_a": 10,
                "keep_b": False,
                "keep_zero": 0,
                "keep_none": None,
            }
        },
    }


def test_filter_item_fields_deep_nested_list_of_dicts() -> None:
    source_row = {
        "metadata": [
            {
                "elvl1": [
                    {
                        "elvl2": [{"id": "level3_kept", "val": 42}],
                        "f": "elvl1_removed",
                    }
                ],
                "f": "metadata_removed",
            }
        ]
    }
    filtered = filter_item_fields(
        source_row,
        excludes=["re:^metadata"],
        includes=["re:^metadata__elvl1__elvl2__"],
    )
    assert filtered == {
        "metadata": [
            {
                "elvl1": [
                    {
                        "elvl2": [{"id": "level3_kept", "val": 42}],
                    }
                ]
            }
        ]
    }


def test_filter_item_fields_compiled_regex_and_primitive_lists() -> None:
    row = {
        "tags": ["a", "b"],
        "secret_tags": ["x", "y"],
        "nested": {"keep_list": [1, 2, 3], "drop_list": [4, 5]},
    }
    filtered = filter_item_fields(
        row,
        excludes=[re.compile(r"^secret_"), re.compile(r"__drop_list$")],
    )
    assert filtered == {
        "tags": ["a", "b"],
        "nested": {"keep_list": [1, 2, 3]},
    }


def test_filter_item_fields_custom_separator() -> None:
    row = {"a": {"b": {"c": 1, "d": 2}}}
    filtered = filter_item_fields(
        row,
        excludes=[r"^a\.b"],
        includes=[r"^a\.b\.c$"],
        separator=".",
    )
    assert filtered == {"a": {"b": {"c": 1}}}


def test_filter_fields_item_transform_single_and_batch() -> None:
    transform = FilterFieldsItem(
        excludes=["re:^secret", "re:^metadata"],
        includes=["re:^metadata__keep$"],
    )

    # Single dict with partial filtering
    assert transform({"id": 1, "secret": "x", "metadata": {"keep": "yes", "drop": "no"}}) == {
        "id": 1,
        "metadata": {"keep": "yes"},
    }

    # Single dict completely filtered out -> None
    assert transform({"secret": "only_secret"}) is None

    # List batch: drops empty rows, keeps surviving rows
    batch = [
        {"secret": "drop_me"},
        {"id": 2, "secret": "x"},
    ]
    assert transform(batch) == [{"id": 2}]

    # Entire batch filtered out -> None
    assert transform([{"secret": "a"}, {"metadata": {"drop": 1}}]) is None

    # Empty list preserved
    assert transform([]) == []
