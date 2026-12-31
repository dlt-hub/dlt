"""JSON Schema of job inputs and outputs."""

import inspect
import re
from datetime import date, datetime, time  # noqa: I251
from typing import Any, Dict, List, Literal, Mapping, NamedTuple, Optional, Type, cast

from dlt.common.arithmetics import Decimal
from dlt.common.configuration.exceptions import ConfigValueCannotBeCoercedException
from dlt.common.configuration.specs.base_configuration import BaseConfiguration, configspec
from dlt.common.configuration.utils import deserialize_value, serialize_value
from dlt.common.reflection.json_schema import JsonSchemaBuilder
from dlt.common.reflection.spec import spec_from_signature
from dlt.common.typing import (
    AnyFun,
    annotation_metadata,
    get_args,
    get_origin,
    get_type_globals,
    is_typeddict,
    resolve_single_annotation,
)

from dlt._workspace.deployment.exceptions import InvalidJobSchema
from dlt._workspace.deployment.typing import (
    RUN_CONTEXT_INPUT,
    THubEntityType,
    TJobDefinition,
    TLegacyHubEntityType,
)

ENTITY_TYPE_KEY = "entity_type"
"""Schema keyword on a property whose value is the unique id of a workspace entity of that type."""


class Entity:
    """`Annotated[str, Entity("job-runs")]`: the value is the unique id of a workspace entity."""

    def __init__(self, type: THubEntityType) -> None:  # noqa: A002
        self.type = type


def annotated_entity(hint: Any) -> Optional[Entity]:
    """The `Entity` marker an `Annotated` hint carries, if any."""
    for metadata in annotation_metadata(hint):
        if isinstance(metadata, Entity):
            return metadata
    return None


def schema_builder() -> JsonSchemaBuilder:
    """Schema builder that writes `Entity` markers as `entity_type`."""
    return JsonSchemaBuilder(
        annotate=lambda m: {ENTITY_TYPE_KEY: m.type} if isinstance(m, Entity) else None
    )


JSON_SCHEMA_TYPES: Dict[str, Any] = {
    "string": str,
    "integer": int,
    "number": float,
    "boolean": bool,
    "array": List[Any],
    "object": Dict[str, Any],
}


def injectable_fields(spec: Optional[Type[BaseConfiguration]]) -> Dict[str, Any]:
    """Fields of a job configspec that configuration fills."""
    fields = spec.get_resolvable_fields() if spec is not None else {}
    # the launcher passes the run context itself
    return {name: hint for name, hint in fields.items() if name != RUN_CONTEXT_INPUT}


def inputs_from_spec(spec: Optional[Type[BaseConfiguration]], source: str) -> Dict[str, Any]:
    """JSON Schema of the fields of a job configspec that configuration fills."""
    builder = schema_builder()
    try:
        schema = builder.spec_schema(spec, exclude=(RUN_CONTEXT_INPUT,)) if spec else {}
    except Exception as ex:
        raise InvalidJobSchema(source, f"inputs cannot be read from {spec!r}: {ex}") from ex
    schema.pop("title", None)
    schema.update({"type": "object", "additionalProperties": False})
    schema.setdefault("properties", {})
    return builder.with_defs(schema)


def inputs_from_function(f: AnyFun, source: str) -> Dict[str, Any]:
    """JSON Schema of the arguments of `f` that configuration can inject."""
    return inputs_from_spec(spec_from_signature(f, inspect.signature(f))[0], source)


def return_hint(f: AnyFun) -> Any:
    """Return annotation of `f`, resolved when the module stores annotations as strings."""
    hint = inspect.signature(f).return_annotation
    return resolve_single_annotation(hint, globalns=get_type_globals(f))


def job_result_from_return(f: AnyFun, source: str) -> Optional[Dict[str, Any]]:
    """Output JSON Schema of `f`, or `None` unless it returns a TypedDict."""
    hint = return_hint(f)
    if not is_typeddict(hint):
        return None
    return output_schema(hint, source)


def output_schema(hint: Any, source: str) -> Dict[str, Any]:
    """JSON Schema of a TypedDict or pydantic model, `Annotated` markers of every field included."""
    try:
        return schema_builder().root_schema(hint)
    except Exception as ex:
        raise InvalidJobSchema(source, f"output cannot be read from {hint!r}: {ex}") from ex


def derives_from(hint: Any, base: Any) -> bool:
    """True for `base` itself and for any TypedDict deriving from it."""
    if hint is base:
        return True
    return any(derives_from(parent, base) for parent in getattr(hint, "__orig_bases__", ()))


def get_non_null_variants(schema: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Schemas a value may match, null left out: `Optional[T]` is written as `anyOf` T and null."""
    return [v for v in schema.get("anyOf") or [schema] if v.get("type") != "null"]


def spec_from_inputs_schema(name: str, inputs: Dict[str, Any]) -> Type[BaseConfiguration]:
    """Configuration spec with one field per property of an inputs JSON Schema."""
    # `required` is a list, or the `{}` mapping form an `AGENT.md` may carry
    required = set(inputs.get("required") or ())
    annotations: Dict[str, Any] = {}
    fields: Dict[str, Any] = {"__module__": __name__}
    for field, schema in (inputs.get("properties") or {}).items():
        variants = get_non_null_variants(schema)
        hint = JSON_SCHEMA_TYPES.get(variants[0].get("type"), Any) if len(variants) == 1 else Any
        # a non-optional hint left unresolved raises, exactly as a required job argument does
        annotations[field] = hint if field in required else Optional[hint]
        fields[field] = None
    fields["__annotations__"] = annotations

    spec_name = "".join(part.capitalize() for part in re.split(r"[\W_]+", name))
    return configspec()(type(f"{spec_name}InputsConfiguration", (BaseConfiguration,), fields))


class JobInputError(NamedTuple):
    """An invalid job argument. `message` never contains the value, which may be a secret."""

    name: str
    message: str


def get_schema_hint(schema: Dict[str, Any]) -> Any:
    """Type a configuration value of `schema` is converted to, `Any` when it cannot be told."""
    variants = get_non_null_variants(schema)
    # a configspec anywhere in a union is used before other types and parses its own native value
    if not variants or any("$ref" in v or "anyOf" in v for v in variants):
        return Any
    # configuration converts a union to its first type
    schema = variants[0]
    if "enum" in schema:
        values = [v for v in schema["enum"] if v is not None]
        # a literal converts to the type of its first value
        return Literal[tuple(values)] if len({type(v) for v in values}) == 1 else Any
    schema_type = schema.get("type")
    if isinstance(schema_type, list):
        # decimals are written with these two types, an agent definition may use others
        return Decimal if set(schema_type) == {"number", "string"} else Any
    if schema_type == "string":
        formats = {"date-time": datetime, "date": date, "time": time}
        default = bytes if schema.get("contentEncoding") == "base64" else str
        return formats.get(schema.get("format"), default)
    hint = JSON_SCHEMA_TYPES.get(schema_type, Any)
    return get_origin(hint) or hint


def validate_job_inputs(job_def: TJobDefinition, config: Mapping[str, Any]) -> List[JobInputError]:
    """Checks run arguments against the job definition, without user code or configuration.

    Values are converted as in a run, so `"7"` is a valid integer. Missing required arguments are
    not reported because workspace configuration may provide them. Unknown names are ignored, as
    in a run.

    Args:
        job_def (TJobDefinition): Job definition from the deployment manifest.
        config (Mapping[str, Any]): Argument values by name.

    Returns:
        List[JobInputError]: All errors found, empty when the arguments are valid.
    """
    properties: Dict[str, Any] = (job_def.get("inputs") or {}).get("properties") or {}
    errors: List[JobInputError] = []
    for name, value in config.items():
        if name not in properties or value is None:
            continue
        # a union in an agent definition takes any value, see `spec_from_inputs_schema`
        if "agent" in job_def and len(get_non_null_variants(properties[name])) > 1:
            continue
        hint = get_schema_hint(properties[name])
        try:
            # the launcher passes values as text in environment variables
            text = value if isinstance(value, str) else serialize_value(value)
            # a tuple is also an `array` in the schema, but is written as a Python literal
            if not (hint is list and text.lstrip().startswith("(")):
                deserialize_value(name, text, hint)
        except (ConfigValueCannotBeCoercedException, TypeError, ValueError):
            is_literal = get_origin(hint) is Literal
            expected = f"one of {get_args(hint)}" if is_literal else hint.__name__
            errors.append(JobInputError(name, f"must be {expected}"))
    return errors


def model_schema(schema: Dict[str, Any]) -> Dict[str, Any]:
    """The schema as a model gets it: `entity_type` keywords moved into `$comment`."""

    def convert(node: Any) -> Any:
        if isinstance(node, list):
            return [convert(item) for item in node]
        if not isinstance(node, dict):
            return node
        entity_type = node.get(ENTITY_TYPE_KEY)
        # a property that happens to be named `entity_type` maps to a schema, the keyword to a name
        is_keyword = isinstance(entity_type, str)
        converted = {
            k: convert(v) for k, v in node.items() if not (is_keyword and k == ENTITY_TYPE_KEY)
        }
        # strict validators refuse unknown keywords, `$comment` is skipped but read by models
        if is_keyword:
            note = f"{ENTITY_TYPE_KEY}: {entity_type}"
            comment = converted.get("$comment")
            converted["$comment"] = f"{comment}; {note}" if comment else note
        return converted

    return cast(Dict[str, Any], convert(schema))


def entity_properties(schema: Optional[Dict[str, Any]], source: str) -> Dict[str, THubEntityType]:
    """Property name to entity type for every property carrying `entity_type`, in declaration order.

    Raises:
        InvalidJobSchema: A property names an entity type dlt does not know.
    """
    known = get_args(THubEntityType)
    found: Dict[str, THubEntityType] = {}
    for name, prop in ((schema or {}).get("properties") or {}).items():
        entity_type = prop.get(ENTITY_TYPE_KEY)
        if entity_type is None:
            continue
        if entity_type not in known and entity_type not in get_args(TLegacyHubEntityType):
            raise InvalidJobSchema(
                source,
                f"{name}: entity_type {entity_type!r} is not one of {', '.join(known)}",
            )
        found[name] = entity_type
    return found


__all__ = [
    "ENTITY_TYPE_KEY",
    "RUN_CONTEXT_INPUT",
    "Entity",
    "JobInputError",
    "annotated_entity",
    "derives_from",
    "entity_properties",
    "injectable_fields",
    "inputs_from_function",
    "inputs_from_spec",
    "job_result_from_return",
    "model_schema",
    "output_schema",
    "return_hint",
    "schema_builder",
    "spec_from_inputs_schema",
    "validate_job_inputs",
]
