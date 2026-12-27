import os
from typing import Dict, Any, List
from types import MethodType

import pytest
from copy import deepcopy

import dlt
from dlt.common.json import json
from dlt.common.data_types.typing import TDataType
from dlt.common.exceptions import DictValidationException
from dlt.common.normalizers.naming import snake_case
from dlt.common.typing import DictStrAny
from dlt.common.utils import uniq_id
from dlt.common.schema import Schema, TStoredSchema, utils
from dlt.common.schema.exceptions import (
    CannotCoerceColumnException,
    IncompatibleSchemaException,
    InvalidSchemaName,
    ParentTableNotFoundException,
    SchemaCorruptedException,
)
from dlt.common.schema.typing import (
    C_DLT_LOADS_TABLE_LOAD_ID,
    C_CHILD_PARENT_REF_LABEL,
    C_DESCENDANT_ROOT_REF_LABEL,
    C_ROOT_LOAD_REF_LABEL,
    C_VERSION_SCHEMA_NAME_LABEL,
    C_VERSION_SCHEMA_VERSION_LABEL,
    LOADS_TABLE_NAME,
    PIPELINE_STATE_TABLE_NAME,
    VERSION_TABLE_NAME,
    TColumnName,
    TSimpleRegex,
    COLUMN_HINTS,
    TTableReferenceStandalone,
    TTableSchemaColumns,
)
from dlt.common.storages import SchemaStorage

from tests.common.utils import load_json_case, load_yml_case, COMMON_TEST_CASES_PATH

SCHEMA_NAME = "event"
EXPECTED_FILE_NAME = f"{SCHEMA_NAME}.schema.json"


def test_normalize_schema_name(schema: Schema) -> None:
    assert schema.naming.normalize_table_identifier("BAN_ANA") == "ban_ana"
    assert schema.naming.normalize_table_identifier("event-.!:value") == "event_value"
    assert schema.naming.normalize_table_identifier("123event-.!:value") == "_123event_value"
    with pytest.raises(ValueError):
        assert schema.naming.normalize_table_identifier("")
    with pytest.raises(ValueError):
        schema.naming.normalize_table_identifier(None)


def test_new_schema(schema: Schema) -> None:
    assert schema.name == "event"
    assert_is_new_schema(schema)
    assert_new_schema_props(schema)

    stored_schema = schema.to_dict()
    # version hash is present
    assert stored_schema["version"] == 1
    assert stored_schema["version_hash"] is not None
    utils.validate_stored_schema(stored_schema)

    # to dict without bumping version should be used only internally
    stored_schema = schema.to_dict(bump_version=False)
    # version hash is present
    assert stored_schema["version"] is None
    assert stored_schema["version_hash"] is None
    with pytest.raises(DictValidationException):
        utils.validate_stored_schema(stored_schema)


def test_simple_regex_validator() -> None:
    # can validate only simple regexes
    assert utils.simple_regex_validator(".", "k", "v", str) is False
    assert utils.simple_regex_validator(".", "k", "v", TSimpleRegex) is True

    # validate regex
    assert (
        utils.simple_regex_validator(".", "k", TSimpleRegex("re:^_record$"), TSimpleRegex) is True
    )
    # invalid regex
    with pytest.raises(DictValidationException) as e:
        utils.simple_regex_validator(".", "k", "re:[[^_record$", TSimpleRegex)
    assert "[[^_record$" in str(e.value)
    # regex not marked as re:
    with pytest.raises(DictValidationException):
        utils.simple_regex_validator(".", "k", "^_record$", TSimpleRegex)
    # expected str as base type
    with pytest.raises(DictValidationException):
        utils.simple_regex_validator(".", "k", 1, TSimpleRegex)


def test_load_corrupted_schema() -> None:
    eth_v10: TStoredSchema = load_yml_case("schemas/eth/ethereum_schema_v10")
    del eth_v10["tables"]["blocks"]
    with pytest.raises(ParentTableNotFoundException):
        utils.validate_stored_schema(eth_v10)


def test_column_name_validator(schema: Schema) -> None:
    assert utils.column_name_validator(schema.naming)(".", "k", "v", str) is False
    assert utils.column_name_validator(schema.naming)(".", "k", "v", TColumnName) is True

    assert utils.column_name_validator(schema.naming)(".", "k", "snake_case", TColumnName) is True
    # double underscores are accepted
    assert utils.column_name_validator(schema.naming)(".", "k", "snake__case", TColumnName) is True
    # triple underscores are accepted
    assert utils.column_name_validator(schema.naming)(".", "k", "snake___case", TColumnName) is True
    # quadruple underscores generate empty identifier
    with pytest.raises(DictValidationException) as e:
        utils.column_name_validator(schema.naming)(".", "k", "snake____case", TColumnName)
    assert "not a valid column name" in str(e.value)
    # this name is invalid
    with pytest.raises(DictValidationException) as e:
        utils.column_name_validator(schema.naming)(".", "k", "1snake_case", TColumnName)
    assert "not a valid column name" in str(e.value)
    # expected str as base type
    with pytest.raises(DictValidationException):
        utils.column_name_validator(schema.naming)(".", "k", 1, TColumnName)


def test_schema_name() -> None:
    # invalid char
    with pytest.raises(InvalidSchemaName) as exc:
        Schema("a!b")
    assert exc.value.name == "a!b"
    with pytest.raises(InvalidSchemaName) as exc:
        Schema("1_a")
    # too long
    with pytest.raises(InvalidSchemaName) as exc:
        Schema("a" * 65)


def test_create_schema_with_normalize_name() -> None:
    assert utils.normalize_schema_name("a!b") == "a_b"
    assert len(utils.normalize_schema_name("a" * 65)) == 64


def test_schema_descriptions_and_annotations(schema_storage: SchemaStorage):
    schema = SchemaStorage.load_schema_file(
        os.path.join(COMMON_TEST_CASES_PATH, "schemas/local"), "event", extensions=("yaml",)
    )
    assert schema.tables["blocks"]["description"] == "Ethereum blocks"
    assert schema.tables["blocks"]["x-annotation"] == "this will be preserved on save"  # type: ignore[typeddict-item]
    assert (
        schema.tables["blocks"]["columns"]["_dlt_load_id"]["description"]
        == "load id coming from the extractor"
    )
    assert schema.tables["blocks"]["columns"]["_dlt_load_id"]["x-column-annotation"] == "column annotation preserved on save"  # type: ignore[typeddict-item]

    # mod and save
    schema.tables["blocks"]["description"] += "Saved"
    schema.tables["blocks"]["x-annotation"] += "Saved"  # type: ignore[typeddict-item]
    schema.tables["blocks"]["columns"]["_dlt_load_id"]["description"] += "Saved"
    schema.tables["blocks"]["columns"]["_dlt_load_id"]["x-column-annotation"] += "Saved"  # type: ignore[typeddict-item]
    schema_storage.save_schema(schema)

    loaded_schema = schema_storage.load_schema("event")
    assert loaded_schema.tables["blocks"]["description"].endswith("Saved")
    assert loaded_schema.tables["blocks"]["x-annotation"].endswith("Saved")  # type: ignore[typeddict-item]
    assert loaded_schema.tables["blocks"]["columns"]["_dlt_load_id"]["description"].endswith(
        "Saved"
    )
    assert loaded_schema.tables["blocks"]["columns"]["_dlt_load_id"]["x-column-annotation"].endswith("Saved")  # type: ignore[typeddict-item]


def test_replace_schema_content() -> None:
    schema = Schema("simple")
    eth_v5: TStoredSchema = load_yml_case("schemas/eth/ethereum_schema_v5")
    eth_v5["imported_version_hash"] = "IMP_HASH"
    schema_eth = Schema.from_dict(eth_v5)  # type: ignore[arg-type]
    schema.replace_schema_content(schema_eth.clone())
    assert schema_eth.stored_version_hash == schema.stored_version_hash
    assert schema_eth.stored_version == schema.stored_version
    assert schema_eth.version == schema.version
    assert schema_eth.version_hash == schema.version_hash
    assert schema_eth._imported_version_hash == schema._imported_version_hash

    # replace content of modified schema
    eth_v5 = load_yml_case("schemas/eth/ethereum_schema_v5")
    schema_eth = Schema.from_dict(eth_v5, bump_version=False)  # type: ignore[arg-type]
    assert schema_eth.version_hash != schema_eth.stored_version_hash
    # replace content does not bump version
    schema = Schema("simple")
    schema.replace_schema_content(schema_eth)
    assert schema.version_hash != schema.stored_version_hash

    # make sure we linked the replaced schema to the incoming
    schema = Schema("simple")
    # generate version and hash
    schema._bump_version()
    eth_v5 = load_yml_case("schemas/eth/ethereum_schema_v5")
    schema_eth = Schema.from_dict(eth_v5)  # type: ignore[arg-type]
    assert not schema_eth.is_modified
    # modify simple schema by adding a table
    schema.update_table(schema_eth.get_table("blocks"))
    replaced_stored_hash = schema.version_hash
    schema.replace_schema_content(schema_eth, link_to_replaced_schema=True)
    assert replaced_stored_hash in schema.previous_hashes
    assert schema_eth.stored_version_hash == schema.stored_version_hash
    assert schema_eth.stored_version == schema.stored_version
    assert schema_eth.version_hash == schema.version_hash
    assert schema_eth.version == schema.version
    assert not schema.is_modified

    # incoming schema still modified after replace
    schema = Schema("simple")
    # generate version and hash
    schema._bump_version()
    eth_v5 = load_yml_case("schemas/eth/ethereum_schema_v5")
    schema_eth = Schema.from_dict(eth_v5, bump_version=False)  # type: ignore[arg-type]
    assert schema_eth.is_modified
    schema.replace_schema_content(schema_eth, link_to_replaced_schema=True)
    assert schema.is_modified

    # replace content of new schema
    schema = Schema("simple")
    eth_v5 = load_yml_case("schemas/eth/ethereum_schema_v5")
    schema_eth = Schema.from_dict(eth_v5, bump_version=False)  # type: ignore[arg-type]
    schema_eth._bump_version()
    schema.replace_schema_content(schema_eth, link_to_replaced_schema=True)
    # nothing got added to prev hashes
    assert schema.to_dict() == schema_eth.to_dict()

    # replace content with new schema
    schema = Schema("simple")
    eth_v5 = load_yml_case("schemas/eth/ethereum_schema_v5")
    schema_eth = Schema.from_dict(eth_v5, bump_version=False)  # type: ignore[arg-type]
    schema_eth.replace_schema_content(schema, link_to_replaced_schema=True)
    # schema tracked
    assert schema_eth.name == "simple"
    assert Schema.from_dict(eth_v5, bump_version=False).version_hash in schema.previous_hashes  # type: ignore[arg-type]
    # but still new
    assert schema_eth.is_new
    assert schema_eth.is_modified

    # replace with self
    eth_v5 = load_yml_case("schemas/eth/ethereum_schema_v5")
    schema_eth = Schema.from_dict(eth_v5, bump_version=True)  # type: ignore[arg-type]
    stored_hash = schema_eth.stored_version_hash
    schema_eth.replace_schema_content(schema_eth)
    assert stored_hash == schema_eth.stored_version_hash
    assert stored_hash == schema_eth.version_hash
    assert stored_hash not in schema_eth.previous_hashes

    # replace with self but version is not bumped
    eth_v5 = load_yml_case("schemas/eth/ethereum_schema_v5")
    schema_eth = Schema.from_dict(eth_v5, bump_version=False)  # type: ignore[arg-type]
    stored_hash = schema_eth.stored_version_hash
    schema_eth.replace_schema_content(schema_eth)
    assert stored_hash == schema_eth.stored_version_hash
    assert stored_hash != schema_eth.version_hash
    assert stored_hash in schema_eth.previous_hashes
    assert schema_eth.version_hash not in schema_eth.previous_hashes


def test_replace_schema_content_keeps_version_history() -> None:
    def _build(*column_names: str) -> Schema:
        schema = Schema("shop")
        schema.update_table(
            utils.new_table("orders", columns=[utils.new_column(n, "bigint") for n in column_names])
        )
        return schema

    # a stored schema at version 3 with two previous hashes
    stored = _build("a")
    stored._bump_version()
    hashes = [stored.version_hash]
    for column_names in (("a", "b"), ("a", "b", "c")):
        stored.replace_schema_content(_build(*column_names), keep_version_history=True)
        stored._bump_version()
        hashes.insert(0, stored.version_hash)
    assert stored.version == 3
    assert stored.previous_hashes == hashes[1:]

    # a schema built anew with other content becomes the next version
    replaced = stored.clone()
    replaced.replace_schema_content(_build("a", "b", "c", "d"), keep_version_history=True)
    assert replaced.is_modified
    replaced._bump_version()
    assert replaced.version == 4
    assert replaced.previous_hashes == hashes
    assert list(replaced.tables["orders"]["columns"]) == ["a", "b", "c", "d"]

    # the same content keeps the version
    same = stored.clone()
    same.replace_schema_content(_build("a", "b", "c"), keep_version_history=True)
    assert not same.is_modified
    assert (same.version, same.version_hash) == (stored.version, stored.version_hash)
    assert same.previous_hashes == stored.previous_hashes


def test_clone(schema: Schema) -> None:
    # set normalizers but ignore them when cloning
    os.environ["SCHEMA__NAMING"] = "direct"

    cloned = schema.clone()
    assert cloned.to_dict(bump_version=False) == schema.to_dict(bump_version=False)
    # dicts are not shared
    assert id(cloned._settings) != id(schema._settings)
    assert id(cloned._schema_tables) != id(schema._schema_tables)
    # make sure version didn't change
    assert cloned._stored_version == schema._stored_version

    # clone with name
    cloned = schema.clone(with_name="second")
    assert cloned.name == "second"
    assert cloned.is_new
    assert cloned.is_modified
    assert cloned._imported_version_hash is None
    assert cloned.previous_hashes == []

    # clone with normalizers update
    cloned = schema.clone("second", update_normalizers=True)
    assert cloned._normalizers_config != schema._normalizers_config
    assert cloned._normalizers_config["names"] == "direct"

    # clone modified schema
    simple = Schema("simple")
    cloned = simple.clone()
    assert cloned.to_dict(bump_version=False) == simple.to_dict(bump_version=False)
    assert cloned.is_new
    assert cloned.is_modified
    assert cloned._normalizers_config["names"] == "direct"

    # max_length is in-memory state on the naming instance and is not serialized,
    # but clone must still preserve it across the to_dict/from_stored_schema round-trip
    simple.naming.max_length = 65536
    cloned = simple.clone()
    assert cloned.naming.max_length == 65536
    cloned = simple.clone(with_name="renamed")
    assert cloned.naming.max_length == 65536


def test_new_schema_alt_name() -> None:
    schema = Schema("model")
    assert schema.name == "model"


def test_save_store_schema(schema: Schema, schema_storage: SchemaStorage) -> None:
    assert not schema_storage.storage.has_file(EXPECTED_FILE_NAME)
    saved_file_name = schema_storage.save_schema(schema)
    assert schema.is_modified is False
    assert schema.is_new is False
    # return absolute path
    assert saved_file_name == schema_storage.storage.make_full_path(EXPECTED_FILE_NAME)
    assert schema_storage.storage.has_file(EXPECTED_FILE_NAME)
    schema_copy = schema_storage.load_schema("event")
    assert schema.name == schema_copy.name
    assert schema.version == schema_copy.version
    assert_new_schema_props(schema_copy)


def test_get_schema_new_exist(schema_storage: SchemaStorage) -> None:
    with pytest.raises(FileNotFoundError):
        schema_storage.load_schema("wrongschema")


def test_filter_hints_table() -> None:
    # this schema contains event_bot table with expected hints
    schema_dict: TStoredSchema = load_json_case("schemas/ev1/event.schema")
    schema = Schema.from_dict(schema_dict)  # type: ignore[arg-type]
    # get all not_null columns on event
    bot_case: DictStrAny = load_json_case("mod_bot_case")
    rows = schema.filter_row_with_hint("event_bot", "not_null", bot_case)
    # timestamp must be first because it is first on the column list
    assert list(rows.keys()) == ["timestamp", "sender_id"]

    # add _dlt_root_id
    bot_case["_dlt_root_id"] = uniq_id()
    rows = schema.filter_row_with_hint("event_bot", "not_null", bot_case)
    assert list(rows.keys()) == ["timestamp", "sender_id", "_dlt_root_id"]

    # other hints
    rows = schema.filter_row_with_hint("event_bot", "partition", bot_case)
    assert list(rows.keys()) == ["timestamp"]
    rows = schema.filter_row_with_hint("event_bot", "cluster", bot_case)
    assert list(rows.keys()) == ["sender_id"]
    rows = schema.filter_row_with_hint("event_bot", "sort", bot_case)
    assert list(rows.keys()) == ["timestamp"]
    rows = schema.filter_row_with_hint("event_bot", "primary_key", bot_case)
    assert list(rows.keys()) == []
    bot_case["_dlt_id"] = uniq_id()
    rows = schema.filter_row_with_hint("event_bot", "primary_key", bot_case)
    assert list(rows.keys()) == ["_dlt_id"]


def test_merge_hints(schema: Schema) -> None:
    # erase hints
    schema._settings["default_hints"] = {}
    schema._compiled_hints = {}
    new_hints = {
        "not_null": [
            "_dlt_id",
            "_dlt_root_id",
            "_dlt_parent_id",
            "_dlt_list_idx",
            "re:^_dlt_load_id$",
        ],
        "parent_key": ["re:^_dlt_parent_id$"],
        "unique": ["re:^_dlt_id$"],
    }
    schema.merge_hints(new_hints)  # type: ignore[arg-type]
    assert schema._settings["default_hints"] == new_hints

    # again does not change anything (just the order may be different)
    schema.merge_hints(new_hints)  # type: ignore[arg-type]
    assert len(new_hints) == len(schema._settings["default_hints"])
    for k in new_hints:
        assert set(new_hints[k]) == set(schema._settings["default_hints"][k])  # type: ignore[index]

    # add new stuff
    new_new_hints = {"not_null": ["timestamp"], "primary_key": ["id"]}
    schema.merge_hints(new_new_hints)  # type: ignore[arg-type]
    expected_hints = {
        "not_null": [
            "_dlt_id",
            "_dlt_root_id",
            "_dlt_parent_id",
            "_dlt_list_idx",
            "re:^_dlt_load_id$",
            "timestamp",
        ],
        "parent_key": ["re:^_dlt_parent_id$"],
        "unique": ["re:^_dlt_id$"],
        "primary_key": ["id"],
    }
    assert len(expected_hints) == len(schema._settings["default_hints"])
    for k in expected_hints:
        assert set(expected_hints[k]) == set(schema._settings["default_hints"][k])  # type: ignore[index]

    # make sure that re:^_dlt_id$ and _dlt_id are equivalent when merging so we can use both forms
    alt_form_hints = {
        "not_null": ["re:^_dlt_id$"],
        "parent_key": ["_dlt_parent_id"],
    }
    schema.merge_hints(alt_form_hints)  # type: ignore[arg-type]
    # we keep the older forms so nothing changed
    assert len(expected_hints) == len(schema._settings["default_hints"])
    for k in expected_hints:
        assert set(expected_hints[k]) == set(schema._settings["default_hints"][k])  # type: ignore[index]

    # check normalize some regex forms
    upper_hints = {
        "not_null": [
            "_DLT_ID",
        ],
        "parent_key": ["re:^_DLT_PARENT_ID$"],
    }
    schema.merge_hints(upper_hints)  # type: ignore[arg-type]
    # all upper form hints can be automatically converted to lower form
    assert len(expected_hints) == len(schema._settings["default_hints"])
    for k in expected_hints:
        assert set(expected_hints[k]) == set(schema._settings["default_hints"][k])  # type: ignore[index]

    # this form cannot be converted
    upper_hints = {
        "not_null": [
            "re:TU[b-b]a",
        ],
    }
    schema.merge_hints(upper_hints)  # type: ignore[arg-type]
    assert "re:TU[b-b]a" in schema.settings["default_hints"]["not_null"]


def test_update_preferred_types(schema: Schema) -> None:
    # no preferred types in the schema
    assert "preferred_types" not in schema.settings

    expected: Dict[TSimpleRegex, TDataType] = {
        TSimpleRegex("_dlt_id"): "bigint",
        TSimpleRegex("re:^timestamp$"): "timestamp",
    }
    schema.update_preferred_types(expected)
    assert schema.settings["preferred_types"] == expected
    # no changes
    schema.update_preferred_types(expected)
    assert schema.settings["preferred_types"] == expected

    # add and replace, canonical form used to update / replace
    updated: Dict[TSimpleRegex, TDataType] = {
        TSimpleRegex("_dlt_id"): "decimal",
        TSimpleRegex("timestamp"): "date",
        TSimpleRegex("re:TU[b-c]a"): "text",
    }
    schema.update_preferred_types(updated)
    assert schema.settings["preferred_types"] == {
        "_dlt_id": "decimal",
        "re:^timestamp$": "date",
        "re:TU[b-c]a": "text",
    }

    # will normalize some form of regex
    updated = {
        TSimpleRegex("_DLT_id"): "text",
        TSimpleRegex("re:^TIMESTAMP$"): "timestamp",
    }
    schema.update_preferred_types(updated)
    assert schema.settings["preferred_types"] == {
        "_dlt_id": "text",
        "re:^timestamp$": "timestamp",
        "re:TU[b-c]a": "text",
    }
    assert schema.get_preferred_type("_dlt_id") == "text"
    assert schema.get_preferred_type("timestamp") == "timestamp"
    assert schema.get_preferred_type("TUba") == "text"


def test_compile_settings_clears_stale_caches() -> None:
    s = Schema("cache_test")
    s.update_preferred_types({TSimpleRegex("re:^my_col$"): "text"})
    assert s.get_preferred_type("my_col") == "text"

    s.update_preferred_types({TSimpleRegex("re:^my_col$"): "bigint"})
    assert s.get_preferred_type("my_col") == "bigint"

    # Stored schema without default hints must not retain pre-reset defaults
    stored = s.to_dict()
    stored["settings"] = {"preferred_types": {TSimpleRegex("re:^other$"): "bool"}}
    restored = Schema.from_stored_schema(stored)
    assert restored.get_preferred_type("my_col") is None
    assert restored.get_preferred_type("other") == "bool"
    assert restored._compiled_hints == {}


def test_default_table_resource() -> None:
    """Parent tables without `resource` set default to table name"""
    eth_v11 = load_yml_case("schemas/eth/ethereum_schema_v11")
    tables = Schema.from_dict(eth_v11).tables

    assert tables["blocks"]["resource"] == "blocks"
    assert all([t.get("resource") is None for t in tables.values() if t.get("parent")])


def test_data_tables(schema: Schema, schema_storage: SchemaStorage) -> None:
    assert schema.data_tables() == []
    dlt_tables = schema.dlt_tables()
    assert set([t["name"] for t in dlt_tables]) == set([LOADS_TABLE_NAME, VERSION_TABLE_NAME])
    # state table is optional
    assert schema.dlt_built_in_table_names() == [VERSION_TABLE_NAME, LOADS_TABLE_NAME]
    assert schema.is_dlt_built_in_table(PIPELINE_STATE_TABLE_NAME)
    schema.update_table(utils.pipeline_state_table())
    assert schema.dlt_built_in_table_names() == [
        VERSION_TABLE_NAME,
        LOADS_TABLE_NAME,
        PIPELINE_STATE_TABLE_NAME,
    ]
    # other tables with the dlt prefix are dlt tables but not built-in
    schema.update_table(
        utils.new_table("_dlt_checks", columns=[{"name": "c", "data_type": "text"}])
    )
    assert "_dlt_checks" in schema.dlt_table_names()
    assert "_dlt_checks" not in schema.dlt_built_in_table_names()
    assert not schema.is_dlt_built_in_table("_dlt_checks")
    assert [t["name"] for t in schema.data_tables()] == []
    # with tables
    schema = schema_storage.load_schema("event")
    # some of them are incomplete
    assert set(schema.tables.keys()) == set(
        [LOADS_TABLE_NAME, VERSION_TABLE_NAME, "event_slot", "event_user", "event_bot"]
    )
    assert [t["name"] for t in schema.data_tables()] == ["event_slot"]
    assert schema.is_new_table("event_slot") is False
    assert schema.is_new_table("new_table") is True
    assert schema.is_new_table("event_user") is True
    assert len(schema.get_table_columns("event_user")) == 0
    assert len(schema.get_table_columns("event_user", include_incomplete=True)) == 0

    # add incomplete column
    schema.update_table(
        {
            "name": "event_user",
            "columns": {"name": {"name": "name", "primary_key": True, "nullable": False}},
        }
    )
    assert [t["name"] for t in schema.data_tables()] == ["event_slot"]
    assert schema.is_new_table("event_user") is True
    assert len(schema.get_table_columns("event_user")) == 0
    assert len(schema.get_table_columns("event_user", include_incomplete=True)) == 1

    # make it complete
    schema.update_table(
        {"name": "event_user", "columns": {"name": {"name": "name", "data_type": "text"}}}
    )
    assert [t["name"] for t in schema.data_tables()] == ["event_slot", "event_user"]
    assert [t["name"] for t in schema.data_tables(include_incomplete=True)] == [
        "event_slot",
        "event_user",
        "event_bot",
    ]
    assert schema.is_new_table("event_user") is False
    assert len(schema.get_table_columns("event_user")) == 1
    assert len(schema.get_table_columns("event_user", include_incomplete=True)) == 1


def test_write_disposition(schema_storage: SchemaStorage) -> None:
    schema = schema_storage.load_schema("event")
    assert utils.get_write_disposition(schema.tables, "event_slot") == "append"
    assert utils.get_write_disposition(schema.tables, LOADS_TABLE_NAME) == "skip"

    # child tables
    schema.get_table("event_user")["write_disposition"] = "replace"
    schema.update_table(utils.new_table("event_user__intents", "event_user"))
    assert schema.get_table("event_user__intents").get("write_disposition") is None
    assert utils.get_write_disposition(schema.tables, "event_user__intents") == "replace"
    schema.get_table("event_user__intents")["write_disposition"] = "append"
    assert utils.get_write_disposition(schema.tables, "event_user__intents") == "append"

    # same but with merge
    schema.get_table("event_bot")["write_disposition"] = "merge"
    schema.update_table(utils.new_table("event_bot__message", "event_bot"))
    assert utils.get_write_disposition(schema.tables, "event_bot__message") == "merge"
    schema.get_table("event_bot")["write_disposition"] = "skip"
    assert utils.get_write_disposition(schema.tables, "event_bot__message") == "skip"


def test_compare_columns() -> None:
    table = utils.new_table(
        "test_table",
        columns=[
            {"name": "col1", "data_type": "text", "nullable": True},
            {"name": "col2", "data_type": "text", "nullable": False},
            {"name": "col3", "data_type": "timestamp", "nullable": True},
            {"name": "col4", "data_type": "timestamp", "nullable": True},
        ],
    )
    table2 = utils.new_table(
        "test_table", columns=[{"name": "col1", "data_type": "text", "nullable": False}]
    )
    # columns identical with self
    for c in table["columns"].values():
        assert utils.compare_complete_columns(c, c) is True
    assert (
        utils.compare_complete_columns(table["columns"]["col3"], table["columns"]["col4"]) is False
    )
    # data type may not differ
    assert (
        utils.compare_complete_columns(table["columns"]["col1"], table["columns"]["col3"]) is False
    )
    # nullability may differ
    assert (
        utils.compare_complete_columns(table["columns"]["col1"], table2["columns"]["col1"]) is True
    )
    # any of the hints may differ
    for hint in COLUMN_HINTS:
        table["columns"]["col3"][hint] = True
    # name may not differ
    assert (
        utils.compare_complete_columns(table["columns"]["col3"], table["columns"]["col4"]) is False
    )


def test_normalize_table_identifiers() -> None:
    schema_dict: TStoredSchema = load_json_case("schemas/github/issues.schema")
    schema = Schema.from_dict(schema_dict)  # type: ignore[arg-type]
    # assert column generated from "reactions/+1" and "-1", it is a valid identifier even with three underscores
    assert "reactions___1" in schema.tables["issues"]["columns"]
    issues_table = deepcopy(schema.tables["issues"])
    # this schema is already normalized so normalization is idempotent
    assert schema.tables["issues"] == utils.normalize_table_identifiers(issues_table, schema.naming)
    assert schema.tables["issues"] == utils.normalize_table_identifiers(
        utils.normalize_table_identifiers(issues_table, schema.naming), schema.naming
    )


def test_normalize_table_identifiers_merge_columns() -> None:
    # create conflicting columns
    table_create = [
        {"name": "case", "data_type": "bigint", "nullable": False, "x-description": "desc"},
        {"name": "Case", "data_type": "double", "nullable": True, "primary_key": True},
    ]
    # schema normalizing to snake case will conflict on case and Case
    table = utils.new_table("blend", columns=table_create)  # type: ignore[arg-type]
    table_str = json.dumps(table)
    norm_table = utils.normalize_table_identifiers(table, Schema("norm").naming)
    # nothing got changed in original table
    assert table_str == json.dumps(table)
    # only one column
    assert len(norm_table["columns"]) == 1
    assert norm_table["columns"]["case"] == {
        "nullable": False,  # remove default, preserve non default
        "primary_key": True,
        "name": "case",
        "data_type": "double",
        "x-description": "desc",
    }


def assert_new_schema_props_custom_normalizers(schema: Schema) -> None:
    # check normalizers config
    assert schema._normalizers_config["names"] == "tests.common.normalizers.custom_normalizers"
    assert (
        schema._normalizers_config["json"]["module"]
        == "tests.common.normalizers.custom_normalizers"
    )
    # check if schema was extended by json normalizer
    assert ["fake_id"] == schema.settings["default_hints"]["not_null"]
    # call normalizers
    assert schema.naming.normalize_identifier("a") == "column_a"
    assert schema.naming.normalize_path("a__b") == "column_a__column_b"
    assert schema.naming.normalize_identifier("1A_b") == "column_1a_b"
    # assumes elements are normalized
    assert schema.naming.make_path("A", "B", "!C") == "A__B__!C"
    assert schema.naming.break_path("A__B__!C") == ["A", "B", "!C"]
    row = list(schema.normalize_data_item({"bool": True}, "load_id", "a_table"))
    assert row[0] == (("a_table", None), {"bool": True})


def assert_is_new_schema(schema: Schema) -> None:
    assert schema.stored_version is None
    assert schema.stored_version_hash is None
    assert schema.ENGINE_VERSION == 11
    assert schema._stored_previous_hashes == []
    assert schema.is_modified
    assert schema.is_new


def assert_new_schema_props(schema: Schema) -> None:
    assert schema.version == 1
    assert schema.version_hash is not None

    assert len(schema.settings["default_hints"]) > 0
    # check settings
    assert (
        utils.standard_type_detections() == schema.settings["detections"] == schema._type_detections
    )
    # check normalizers config
    assert schema._normalizers_config["names"] == "snake_case"
    assert schema._normalizers_config["json"]["module"] == "dlt.common.normalizers.json.relational"
    assert isinstance(schema.naming, snake_case.NamingConvention)
    # check if schema was extended by json normalizer
    assert set(
        ["_dlt_id", "_dlt_root_id", "_dlt_parent_id", "_dlt_list_idx", "_dlt_load_id"]
    ).issubset(schema.settings["default_hints"]["not_null"])
    # call normalizers
    assert schema.naming.normalize_identifier("A") == "a"
    assert schema.naming.normalize_path("A__B") == "a__b"
    assert schema.naming.normalize_identifier("1A_b") == "_1_a_b"
    # assumes elements are normalized
    assert schema.naming.make_path("A", "B", "!C") == "A__B__!C"
    assert schema.naming.break_path("A__B__!C") == ["A", "B", "!C"]
    assert schema.naming.break_path("reactions___1") == ["reactions", "_1"]
    schema.normalize_data_item({}, "load_id", schema.name)
    # check default tables
    tables = schema.tables
    assert "_dlt_version" in tables
    assert "version" in tables["_dlt_version"]["columns"]
    assert "_dlt_loads" in tables
    assert C_DLT_LOADS_TABLE_LOAD_ID in tables["_dlt_loads"]["columns"]


def test_group_tables_by_resource(schema: Schema) -> None:
    schema.update_table(utils.new_table("a_events", columns=[]))
    schema.update_table(utils.new_table("b_events", columns=[]))
    schema.update_table(utils.new_table("c_products", columns=[], resource="products"))
    schema.update_table(utils.new_table("a_events___1", columns=[], parent_table_name="a_events"))
    schema.update_table(
        utils.new_table("a_events___1___2", columns=[], parent_table_name="a_events___1")
    )
    schema.update_table(utils.new_table("b_events___1", columns=[], parent_table_name="b_events"))
    # print(schema.to_pretty_yaml())

    # All resources without filter
    expected_tables = {
        "a_events": [
            schema.tables["a_events"],
            schema.tables["a_events___1"],
            schema.tables["a_events___1___2"],
        ],
        "b_events": [schema.tables["b_events"], schema.tables["b_events___1"]],
        "products": [schema.tables["c_products"]],
        "_dlt_version": [schema.tables["_dlt_version"]],
        "_dlt_loads": [schema.tables["_dlt_loads"]],
    }
    result = utils.group_tables_by_resource(schema.tables)
    assert result == expected_tables

    # With resource filter
    result = utils.group_tables_by_resource(
        schema.tables, pattern=utils.compile_simple_regex(TSimpleRegex("re:[a-z]_events"))
    )
    assert result == {
        "a_events": [
            schema.tables["a_events"],
            schema.tables["a_events___1"],
            schema.tables["a_events___1___2"],
        ],
        "b_events": [schema.tables["b_events"], schema.tables["b_events___1"]],
    }

    # With resources that has many top level tables
    schema.update_table(utils.new_table("mc_products", columns=[], resource="products"))
    schema.update_table(
        utils.new_table("mc_products__sub", columns=[], parent_table_name="mc_products")
    )
    result = utils.group_tables_by_resource(
        schema.tables, pattern=utils.compile_simple_regex(TSimpleRegex("products"))
    )
    # both tables with resource "products" must be here
    assert result == {
        "products": [
            {
                "columns": {},
                "name": "c_products",
                "resource": "products",
                "write_disposition": "append",
            },
            {
                "columns": {},
                "name": "mc_products",
                "resource": "products",
                "write_disposition": "append",
            },
            {"columns": {}, "name": "mc_products__sub", "parent": "mc_products"},
        ]
    }


def test_remove_processing_hints() -> None:
    eth_V11 = load_yml_case("schemas/eth/ethereum_schema_v11")
    # here tables contain processing hints
    schema = Schema.from_dict(eth_V11)
    assert "x-normalizer" in schema.tables["blocks"]

    # clone with hints removal, note that clone does not bump version
    cloned = schema.clone(remove_processing_hints=True)
    assert "x-normalizer" not in cloned.tables["blocks"]
    # clone does not touch original schema
    assert "x-normalizer" in schema.tables["blocks"]

    # to string
    to_yaml = schema.to_pretty_yaml()
    assert "x-normalizer" in to_yaml
    to_yaml = schema.to_pretty_yaml(remove_processing_hints=True)
    assert "x-normalizer" not in to_yaml
    to_json = schema.to_pretty_json()
    assert "x-normalizer" in to_json
    to_json = schema.to_pretty_json(remove_processing_hints=True)
    assert "x-normalizer" not in to_json

    # load without hints
    no_hints = schema.from_dict(eth_V11, remove_processing_hints=True, bump_version=False)
    assert no_hints.stored_version_hash == cloned.stored_version_hash

    # now load without hints but with version bump
    cloned._bump_version()
    no_hints = schema.from_dict(eth_V11, remove_processing_hints=True)
    assert no_hints.stored_version_hash == cloned.stored_version_hash

    # the external table hint tells who manages the table, it is not a processing hint
    schema.tables["blocks"]["x-is-external-table"] = True  # type: ignore[typeddict-unknown-key]
    assert utils.is_external_table(schema.clone(remove_processing_hints=True).tables["blocks"])


def test_schema_tables_property() -> None:
    schema = Schema.from_dict(load_yml_case("schemas/eth/ethereum_schema_v11"))

    assert isinstance(schema.tables, dict)
    assert schema.tables == schema._schema_tables
    # check that keys are table names
    assert set(schema.tables) == set(
        [
            "_dlt_loads",
            "_dlt_version",
            "blocks",
            "blocks__transactions",
            "blocks__transactions__logs",
            "blocks__transactions__logs__topics",
            "blocks__transactions__access_list",
            "blocks__transactions__access_list__storage_keys",
            "blocks__uncles",
        ]
    )
    # check that values are TTableSchema
    # can't do `isinstance(..., TTableSchema)` on a `TypedDict`
    assert set(schema.tables["blocks"]) == set(
        [
            "description",
            "x-annotation",
            "write_disposition",
            "filters",
            "columns",
            "schema_contract",
            "resource",
            "x-normalizer",
            "name",
        ]
    )


@pytest.mark.parametrize("naming", ("snake_case", "tests.common.cases.normalizers.title_case"))
def test_schema_references_property(naming: str) -> None:
    # change naming convention
    os.environ["SCHEMA__NAMING"] = naming
    os.environ["SCHEMA__ALLOW_IDENTIFIER_CHANGE_ON_TABLE_WITH_DATA"] = "True"
    schema_dict = load_yml_case("schemas/eth/ethereum_schema_v11")
    schema = Schema.from_dict(schema_dict)
    schema.update_normalizers()

    expected_references: List[TTableReferenceStandalone] = [
        {
            "label": "_dlt_load",
            "cardinality": "many_to_one",
            "table": "blocks",
            "columns": ["_dlt_load_id"],
            "referenced_table": "_dlt_loads",
            "referenced_columns": ["load_id"],
        },
        {
            "label": "_dlt_parent",
            "cardinality": "many_to_one",
            "table": "blocks__transactions__logs__topics",
            "columns": ["_dlt_parent_id"],
            "referenced_table": "blocks__transactions__logs",
            "referenced_columns": ["_dlt_id"],
        },
        {
            "label": "_dlt_root",
            "cardinality": "many_to_one",
            "table": "blocks__transactions__logs__topics",
            "columns": ["_dlt_root_id"],
            "referenced_table": "blocks__transactions__logs",
            "referenced_columns": ["_dlt_id"],
        },
        {
            "label": "_dlt_parent",
            "cardinality": "many_to_one",
            "table": "blocks__transactions__access_list",
            "columns": ["_dlt_parent_id"],
            "referenced_table": "blocks__transactions",
            "referenced_columns": ["_dlt_id"],
        },
        {
            "label": "_dlt_root",
            "cardinality": "many_to_one",
            "table": "blocks__transactions__access_list",
            "columns": ["_dlt_root_id"],
            "referenced_table": "blocks__transactions",
            "referenced_columns": ["_dlt_id"],
        },
        {
            "label": "_dlt_parent",
            "cardinality": "many_to_one",
            "table": "blocks__transactions__access_list__storage_keys",
            "columns": ["_dlt_parent_id"],
            "referenced_table": "blocks__transactions__access_list",
            "referenced_columns": ["_dlt_id"],
        },
        {
            "label": "_dlt_root",
            "cardinality": "many_to_one",
            "table": "blocks__transactions__access_list__storage_keys",
            "columns": ["_dlt_root_id"],
            "referenced_table": "blocks__transactions",
            "referenced_columns": ["_dlt_id"],
        },
        {
            "label": "_dlt_parent",
            "cardinality": "many_to_one",
            "table": "blocks__uncles",
            "columns": ["_dlt_parent_id"],
            "referenced_table": "blocks",
            "referenced_columns": ["_dlt_id"],
        },
        {
            "label": "_dlt_root",
            "cardinality": "many_to_one",
            "table": "blocks__uncles",
            "columns": ["_dlt_root_id"],
            "referenced_table": "blocks",
            "referenced_columns": ["_dlt_id"],
        },
        {
            "label": "_dlt_schema_version",
            "cardinality": "one_to_many",
            "table": "_dlt_version",
            "columns": ["version_hash"],
            "referenced_table": "_dlt_loads",
            "referenced_columns": ["schema_version_hash"],
        },
        {
            "label": "_dlt_schema_name",
            "cardinality": "many_to_many",
            "table": "_dlt_version",
            "columns": ["schema_name"],
            "referenced_table": "_dlt_loads",
            "referenced_columns": ["schema_name"],
        },
    ]

    assert isinstance(schema.references, list)
    assert len(schema.references) == 11
    assert isinstance(schema.references[0], dict)
    # check that keys are from TStandaloneTableReference
    # can't do `isinstance(..., TStandaloneTableReference)` on a `TypedDict`
    assert set(schema.references[0]) == set(
        [
            "label",
            "table",
            "columns",
            "referenced_table",
            "referenced_columns",
            "cardinality",
        ]
    )
    # `.references` should return parent-child, root-child, and load-root references
    assert set(ref["label"] for ref in schema.references) == set(
        [
            C_CHILD_PARENT_REF_LABEL,
            C_DESCENDANT_ROOT_REF_LABEL,
            C_ROOT_LOAD_REF_LABEL,
            C_VERSION_SCHEMA_VERSION_LABEL,
            C_VERSION_SCHEMA_NAME_LABEL,
        ]
    )
    # normalize table and column names in expected_references
    for reference in expected_references:
        reference["table"] = schema.naming.normalize_tables_path(reference["table"])
        reference["referenced_table"] = schema.naming.normalize_tables_path(
            reference["referenced_table"]
        )
        reference["columns"] = [schema.naming.normalize_path(c) for c in reference["columns"]]
        reference["referenced_columns"] = [
            schema.naming.normalize_path(c) for c in reference["referenced_columns"]
        ]

    assert schema.references == expected_references


def test_schema_repr() -> None:
    sentinel = object()
    schema = Schema.from_dict(load_yml_case("schemas/eth/ethereum_schema_v11"))

    repr_ = schema.__repr__()
    assert isinstance(repr_, str)
    assert "dlt.Schema(" in repr_

    # check that properties used by `__repr__` exist
    assert getattr(schema, "name", sentinel) is not sentinel
    assert getattr(schema, "version", sentinel) is not sentinel
    assert getattr(schema, "version_hash", sentinel) is not sentinel
    assert isinstance(getattr(schema, "data_table_names", sentinel), MethodType)
    assert isinstance(getattr(schema, "dlt_table_names", sentinel), MethodType)


def test_get_new_columns(schema: Schema) -> None:
    # allow for casing in names
    os.environ["SCHEMA__NAMING"] = "direct"
    schema.update_normalizers()

    empty_table = utils.new_table("events")
    schema.update_table(empty_table)
    assert schema.get_new_table_columns("events", {}, case_sensitive=True) == []
    name_column = utils.new_column("name", "text")
    id_column = utils.new_column("ID", "text")
    existing_columns: TTableSchemaColumns = {
        "id": id_column,
        "name": name_column,
    }
    # no new columns
    assert schema.get_new_table_columns("events", existing_columns, case_sensitive=True) == []
    # one new column
    address_column = utils.new_column("address", "json")
    schema.update_table(utils.new_table("events", columns=[address_column]))
    assert schema.get_new_table_columns("events", existing_columns, case_sensitive=True) == [
        address_column
    ]
    assert schema.get_new_table_columns("events", existing_columns, case_sensitive=False) == [
        address_column
    ]
    # name is already present
    schema.update_table(utils.new_table("events", columns=[name_column]))
    # so it is not detected
    assert schema.get_new_table_columns("events", existing_columns, case_sensitive=True) == [
        address_column
    ]
    assert schema.get_new_table_columns("events", existing_columns, case_sensitive=False) == [
        address_column
    ]
    # id is added with different casing
    ID_column = utils.new_column("ID", "text")
    schema.update_table(utils.new_table("events", columns=[ID_column]))
    # case sensitive will detect
    assert schema.get_new_table_columns("events", existing_columns, case_sensitive=True) == [
        address_column,
        ID_column,
    ]
    # insensitive doesn't
    assert schema.get_new_table_columns("events", existing_columns, case_sensitive=False) == [
        address_column
    ]

    # existing columns are case sensitive
    existing_columns["ID"] = ID_column
    assert schema.get_new_table_columns("events", existing_columns, case_sensitive=True) == [
        address_column
    ]
    with pytest.raises(SchemaCorruptedException):
        schema.get_new_table_columns("events", existing_columns, case_sensitive=False)


def _setup_nested_tables(schema: Schema) -> None:
    """helper to create a nested table chain a_events -> a_events___1 -> a_events___1___2"""
    schema.update_table(utils.new_table("a_events", columns=[]))
    schema.update_table(utils.new_table("a_events___1", columns=[], parent_table_name="a_events"))
    schema.update_table(
        utils.new_table("a_events___1___2", columns=[], parent_table_name="a_events___1")
    )


def test_drop_tables_full_chain(schema: Schema) -> None:
    # create nested tables and drop the whole chain
    _setup_nested_tables(schema)

    dropped = schema.drop_tables(["a_events", "a_events___1", "a_events___1___2"])

    assert set(t["name"] for t in dropped) == {"a_events", "a_events___1", "a_events___1___2"}
    # ensure all dropped tables are gone
    for name in ["a_events", "a_events___1", "a_events___1___2"]:
        assert name not in schema.tables

    # dlt system tables are kept
    assert schema.version_table_name in schema.tables
    assert schema.loads_table_name in schema.tables


@pytest.mark.parametrize(
    "to_drop",
    [
        pytest.param(["a_events"], id="missing_children_for_parent"),
        pytest.param(["a_events___1"], id="missing_child_for_intermediate"),
    ],
)
def test_drop_tables_inconsistent(schema: Schema, to_drop) -> None:
    # dropping a table without including all its nested descendants should fail
    _setup_nested_tables(schema)

    with pytest.raises(SchemaCorruptedException):
        schema.drop_tables(to_drop)

    # nothing was dropped on failure
    for name in ["a_events", "a_events___1", "a_events___1___2"]:
        assert name in schema.tables


def test_drop_tables_subtree_only(schema: Schema) -> None:
    # dropping only a subtree is allowed if all its descendants are included
    _setup_nested_tables(schema)

    dropped = schema.drop_tables(["a_events___1", "a_events___1___2"])

    assert set(t["name"] for t in dropped) == {"a_events___1", "a_events___1___2"}
    # parent is preserved, subtree is gone
    assert "a_events" in schema.tables
    assert "a_events___1" not in schema.tables
    assert "a_events___1___2" not in schema.tables


@pytest.mark.parametrize(
    "include_self",
    [True, False],
)
@pytest.mark.parametrize("max_nesting", [0, 1, 2, 3, 4, 5])
def test_get_nested_tables(include_self: bool, max_nesting: int) -> None:
    # Use a schema with tables that have a nesting level higher than 1
    eth_v3: Dict[str, Any] = load_yml_case("schemas/eth/ethereum_schema_v3")
    schema_eth = Schema.from_dict(eth_v3)

    # Ensure max table nesting and include salf args are respected
    children = [
        "blocks__transactions",
        "blocks__uncles",
    ]
    grandchildren = [
        "blocks__transactions__logs",
        "blocks__transactions__access_list",
    ]
    grandgrandchildren = [
        "blocks__transactions__logs__topics",
        "blocks__transactions__access_list__storage_keys",
    ]
    levels = [
        [],
        children,
        children + grandchildren,
        children + grandchildren + grandgrandchildren,
    ]

    descendant_tbl_schemas = utils.get_nested_tables(
        tables=schema_eth.tables,
        table_name="blocks",
        max_nesting=max_nesting,
        include_self=include_self,
    )
    descendant_tbl_names = [tbl["name"] for tbl in descendant_tbl_schemas]

    expected = levels[min(max_nesting, 3)]
    if include_self:
        expected = ["blocks"] + expected

    assert set(expected) == set(descendant_tbl_names)

    # Ensure non existent table doesn't return anything

    assert [] == utils.get_nested_tables(
        tables=schema_eth.tables,
        table_name="non_existend",
    )


def test_unify_schemas_basic() -> None:
    schema_a = Schema("alpha")
    schema_a.update_table(utils.new_table("users", columns=[{"name": "id", "data_type": "bigint"}]))

    schema_b = Schema("beta")
    schema_b.update_table(
        utils.new_table("orders", columns=[{"name": "id", "data_type": "bigint"}])
    )

    unified = schema_a.unify_schemas([schema_b])
    assert unified.name == "u_alpha_beta"
    assert "users" in unified.tables
    assert "orders" in unified.tables
    # unified schema is fully disconnected
    assert unified.is_new
    assert unified.previous_hashes == []
    assert unified.stored_version_hash is None
    # originals are unchanged
    assert "orders" not in schema_a.tables
    assert "users" not in schema_b.tables


@pytest.mark.parametrize(
    "cols_a,cols_b,expected_columns",
    [
        pytest.param(
            [{"name": "col_a", "data_type": "text"}],
            [{"name": "col_b", "data_type": "bigint"}],
            {"col_a": "text", "col_b": "bigint"},
            id="disjoint_columns",
        ),
        pytest.param(
            [{"name": "id", "data_type": "bigint"}],
            [{"name": "id", "data_type": "bigint"}, {"name": "extra", "data_type": "text"}],
            {"id": "bigint", "extra": "text"},
            id="shared_column_same_type",
        ),
    ],
)
def test_unify_schemas_overlapping_tables(cols_a, cols_b, expected_columns) -> None:
    schema_a = Schema("alpha")
    schema_a.update_table(utils.new_table("shared", columns=cols_a))

    schema_b = Schema("beta")
    schema_b.update_table(utils.new_table("shared", columns=cols_b))

    unified = schema_a.unify_schemas([schema_b])
    columns = unified.get_table("shared")["columns"]
    assert columns.keys() == expected_columns.keys()
    for col_name, expected_type in expected_columns.items():
        assert columns[col_name]["data_type"] == expected_type


def test_unify_schemas_naming_mismatch() -> None:
    schema_a = Schema("alpha")
    schema_b = Schema("beta")
    schema_b._configure_normalizers({"names": "dlt.common.normalizers.naming.direct", "json": None})
    unified = schema_a.unify_schemas([schema_b])
    assert unified.name == "u_alpha_beta"

    with pytest.raises(IncompatibleSchemaException, match="naming convention mismatch"):
        schema_a.unify_schemas([schema_b], check_naming_convention=True)


def test_unify_schemas_with_matching_max_length() -> None:
    # regression for #3816: max_length is destination-derived runtime state and is lost
    # by the to_dict/from_stored_schema round-trip inside clone unless explicitly preserved
    schema_a = Schema("alpha")
    schema_b = Schema("beta")
    schema_a.naming.max_length = 65536
    schema_b.naming.max_length = 65536
    unified = schema_a.unify_schemas([schema_b], check_naming_convention=True)
    assert unified.naming.max_length == 65536


def test_unify_schemas_nested_tables() -> None:
    schema_a = Schema("alpha")
    schema_a.update_table(utils.new_table("events", columns=[]))
    schema_a.update_table(
        utils.new_table("events__details", parent_table_name="events", columns=[])
    )

    schema_b = Schema("beta")
    unified = schema_b.unify_schemas([schema_a])
    assert "events" in unified.tables
    assert "events__details" in unified.tables
    assert unified.get_table("events__details")["parent"] == "events"


def test_unify_schemas_empty_sequence() -> None:
    schema = Schema("alpha")
    schema.update_table(utils.new_table("items", columns=[]))
    unified = schema.unify_schemas([])
    assert unified.name == "u_alpha"
    assert "items" in unified.tables
    # verify it's a clone, not the same object
    assert unified is not schema
    # unified schema is fully disconnected
    assert unified.is_new
    assert unified.previous_hashes == []
    assert unified.stored_version_hash is None


def test_unify_schemas_column_type_conflict() -> None:
    schema_a = Schema("alpha")
    schema_a.update_table(
        utils.new_table("shared", columns=[{"name": "val", "data_type": "bigint"}])
    )

    schema_b = Schema("beta")
    schema_b.update_table(utils.new_table("shared", columns=[{"name": "val", "data_type": "text"}]))

    with pytest.raises(CannotCoerceColumnException):
        schema_a.unify_schemas([schema_b])


def test_unify_schemas_sql_naming_convention_mismatch() -> None:
    schema_a = Schema("alpha")
    schema_a._configure_normalizers(
        {"names": "dlt.common.normalizers.naming.sql_cs_v1", "json": None}
    )

    schema_b = Schema("beta")
    schema_b._configure_normalizers(
        {"names": "dlt.common.normalizers.naming.sql_ci_v1", "json": None}
    )
    schema_a.unify_schemas([schema_b])
    with pytest.raises(IncompatibleSchemaException, match="naming convention mismatch"):
        schema_a.unify_schemas([schema_b], check_naming_convention=True)


def test_unify_schemas_max_length_mismatch() -> None:
    schema_a = Schema("alpha")
    schema_a.update_table(utils.new_table("items", columns=[{"name": "id", "data_type": "bigint"}]))

    schema_b = Schema("beta")
    schema_b.update_table(
        utils.new_table("digits", columns=[{"name": "value", "data_type": "bigint"}])
    )
    schema_b.naming.max_length = 63
    assert str(schema_a.naming) != str(schema_b.naming)

    unified = schema_a.unify_schemas([schema_b])
    assert "items" in unified.tables
    assert "digits" in unified.tables
    assert "id" in unified.get_table_columns("items")
    assert "value" in unified.get_table_columns("digits")

    with pytest.raises(IncompatibleSchemaException, match="naming convention mismatch"):
        schema_a.unify_schemas([schema_b], check_naming_convention=True)


def test_unify_schemas_verbatim_across_conventions() -> None:
    schema_snake = Schema("snake")
    schema_snake._configure_normalizers(
        {"names": "dlt.common.normalizers.naming.snake_case", "json": None}
    )
    schema_snake.update_table(
        utils.new_table("users", columns=[{"name": "id", "data_type": "bigint"}])
    )
    schema_snake.update_table(
        utils.new_table(
            "users__orders",
            parent_table_name="users",
            columns=[{"name": "amount", "data_type": "double"}],
        )
    )

    schema_direct = Schema("direct")
    schema_direct._configure_normalizers(
        {"names": "dlt.common.normalizers.naming.direct", "json": None}
    )
    schema_direct.update_table(
        utils.new_table("Inventory📦", columns=[{"name": "Sku🔖", "data_type": "text"}])
    )
    schema_direct.update_table(
        utils.new_table(
            "Inventory📦▶Stock",
            parent_table_name="Inventory📦",
            columns=[{"name": "Qty", "data_type": "bigint"}],
        )
    )

    schema_upper = Schema("upper")
    schema_upper._configure_normalizers(
        {"names": "tests.common.cases.normalizers.sql_upper", "json": None}
    )
    schema_upper.update_table(
        utils.new_table("EVENTS📊", columns=[{"name": "EVENT_ID", "data_type": "bigint"}])
    )
    schema_upper.update_table(
        utils.new_table(
            "EVENTS📊__DETAILS",
            parent_table_name="EVENTS📊",
            columns=[{"name": "PAYLOAD", "data_type": "text"}],
        )
    )

    unified = schema_snake.unify_schemas([schema_direct, schema_upper])

    expected_tables = {
        "_dlt_version",
        "_dlt_loads",
        "_DLT_VERSION",
        "_DLT_LOADS",
        "users",
        "users__orders",
        "Inventory📦",
        "Inventory📦▶Stock",
        "EVENTS📊",
        "EVENTS📊__DETAILS",
    }
    assert set(unified.tables) == expected_tables

    assert unified.get_table_columns("users").keys() == {"id"}
    assert unified.get_table_columns("users__orders").keys() == {"amount"}
    assert unified.get_table("users__orders")["parent"] == "users"

    assert unified.get_table_columns("Inventory📦").keys() == {"Sku🔖"}
    assert unified.get_table_columns("Inventory📦▶Stock").keys() == {"Qty"}
    assert unified.get_table("Inventory📦▶Stock")["parent"] == "Inventory📦"

    assert unified.get_table_columns("EVENTS📊").keys() == {"EVENT_ID"}
    assert unified.get_table_columns("EVENTS📊__DETAILS").keys() == {"PAYLOAD"}
    assert unified.get_table("EVENTS📊__DETAILS")["parent"] == "EVENTS📊"
