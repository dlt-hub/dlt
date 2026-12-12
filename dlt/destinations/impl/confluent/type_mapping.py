from typing import Any, Callable, Dict, List, Optional, Tuple

from dlt.common.arithmetics import Decimal
from dlt.common.json import json
from dlt.common.schema.typing import TColumnSchema, TTableSchema

TRecordConverter = Callable[[Dict[str, Any]], Dict[str, Any]]

JSON_SCHEMA_DRAFT = "http://json-schema.org/draft-07/schema#"


def get_avro_type(column: TColumnSchema, default_decimal_precision: Tuple[int, int]) -> Any:
    """Returns Avro type of a non nullable `column`."""
    data_type = column["data_type"]
    if data_type == "bigint":
        return "long"
    if data_type == "double":
        return "double"
    if data_type == "bool":
        return "boolean"
    if data_type == "binary":
        return "bytes"
    if data_type == "timestamp":
        return {"type": "long", "logicalType": "timestamp-micros"}
    if data_type == "date":
        return {"type": "int", "logicalType": "date"}
    if data_type == "time":
        return {"type": "long", "logicalType": "time-micros"}
    if data_type == "decimal":
        precision, scale = get_decimal_precision(column, default_decimal_precision)
        return {"type": "bytes", "logicalType": "decimal", "precision": precision, "scale": scale}
    # text, json and wei are sent as strings
    return "string"


def get_avro_schema(
    table: TTableSchema, namespace: Optional[str], default_decimal_precision: Tuple[int, int]
) -> Dict[str, Any]:
    """Returns Avro record schema for `table`. Nullable columns are optional fields."""
    fields: List[Dict[str, Any]] = []
    for name, column in get_typed_columns(table):
        avro_type = get_avro_type(column, default_decimal_precision)
        if column.get("nullable", True):
            fields.append({"name": name, "type": ["null", avro_type], "default": None})
        else:
            fields.append({"name": name, "type": avro_type})
    schema: Dict[str, Any] = {"type": "record", "name": table["name"], "fields": fields}
    if namespace:
        schema["namespace"] = namespace
    if description := table.get("description"):
        schema["doc"] = description
    return schema


def get_json_schema_type(column: TColumnSchema) -> Dict[str, Any]:
    """Returns JSON Schema of a non nullable `column` value as produced by dlt json encoder."""
    data_type = column["data_type"]
    if data_type == "bigint":
        return {"type": "integer"}
    if data_type == "double":
        return {"type": "number"}
    if data_type == "bool":
        return {"type": "boolean"}
    if data_type == "json":
        return {}
    if data_type == "timestamp":
        return {"type": "string", "format": "date-time"}
    if data_type == "date":
        return {"type": "string", "format": "date"}
    if data_type == "time":
        return {"type": "string", "format": "time"}
    if data_type == "binary":
        return {"type": "string", "contentEncoding": "base64"}
    # text, decimal and wei are encoded as strings
    return {"type": "string"}


def get_json_schema(table: TTableSchema) -> Dict[str, Any]:
    """Returns JSON Schema of an object holding a row of `table`."""
    properties: Dict[str, Any] = {}
    required: List[str] = []
    for name, column in get_typed_columns(table):
        prop = get_json_schema_type(column)
        if column.get("nullable", True):
            if "type" in prop:
                prop = {**prop, "type": [prop["type"], "null"]}
        else:
            required.append(name)
        properties[name] = prop
    schema: Dict[str, Any] = {
        "$schema": JSON_SCHEMA_DRAFT,
        "title": table["name"],
        "type": "object",
        "properties": properties,
    }
    if required:
        schema["required"] = required
    if description := table.get("description"):
        schema["description"] = description
    return schema


def create_avro_record_converter(
    table: TTableSchema, default_decimal_precision: Tuple[int, int]
) -> TRecordConverter:
    """Returns a function that converts a row of `table` into an Avro record."""
    converters: Dict[str, Callable[[Any], Any]] = {}
    field_names: List[str] = []
    for name, column in get_typed_columns(table):
        field_names.append(name)
        data_type = column["data_type"]
        if data_type == "json":
            converters[name] = json.dumps
        elif data_type == "wei":
            converters[name] = str
        elif data_type == "decimal":
            _, scale = get_decimal_precision(column, default_decimal_precision)
            converters[name] = _create_decimal_quantizer(scale)

    def convert(row: Dict[str, Any]) -> Dict[str, Any]:
        record: Dict[str, Any] = {}
        for name in field_names:
            value = row.get(name)
            if value is not None and name in converters:
                value = converters[name](value)
            record[name] = value
        return record

    return convert


def convert_to_json_object(row: Dict[str, Any]) -> Dict[str, Any]:
    """Converts `row` into an object holding only JSON types."""
    return json.loads(json.dumps(row))  # type: ignore[no-any-return]


def get_typed_columns(table: TTableSchema) -> List[Tuple[str, TColumnSchema]]:
    """Returns columns of `table` that have a data type."""
    return [(name, col) for name, col in table["columns"].items() if col.get("data_type")]


def get_decimal_precision(
    column: TColumnSchema, default_decimal_precision: Tuple[int, int]
) -> Tuple[int, int]:
    """Returns precision and scale of a decimal `column`."""
    precision = column.get("precision")
    if precision is None:
        return default_decimal_precision
    return precision, column.get("scale", 0)


def _create_decimal_quantizer(scale: int) -> Callable[[Any], Decimal]:
    exponent = Decimal(1).scaleb(-scale)

    def quantize(value: Any) -> Decimal:
        decimal_value = value if isinstance(value, Decimal) else Decimal(str(value))
        return decimal_value.quantize(exponent)

    return quantize
