"""Loads an `AGENT.md` and resolves the components it references."""

import hashlib
import os
import re
from pathlib import Path
from types import ModuleType
from typing import Any, Dict, List, Mapping, Optional, Set, Tuple, cast

import yaml

from dlt.common import logger, validation
from dlt.common.exceptions import DictValidationException
from dlt.common.reflection.ref import import_folder_module

from dlt._workspace.cli.dlthub.ai.agents import COMPONENT_MARKERS, TComponentType, _AIAgent
from dlt._workspace.cli.dlthub.ai.typing import TSkillInfo
from dlt._workspace.cli.dlthub.ai.utils import load_toolkits_index, read_skill_info
from dlt._workspace.cli.markdown import MarkdownDocument
from dlt._workspace.deployment.agent.exceptions import (
    AgentComponentNotFound,
    InvalidAgentSpec,
)
from dlt._workspace.access import granted_verbs, missing_access, normalize_access
from dlt._workspace.deployment._trigger_helpers import normalize_execute
from dlt._workspace.deployment.agent.typing import TAgentSpec
from dlt._workspace.deployment.typing import AGENT_DEFINITION_ENGINE_VERSION, TAgentDefinition


_PLACEHOLDER = re.compile(r"\{\{\s*([\w.]+)\s*\}\}")

AGENT_MODULE = "agent.py"
"""Code an agent ships next to its `AGENT.md`, run before and after the loop."""
VALIDATE_INPUT = "validate_input"
VALIDATE_OUTPUT = "validate_output"


def agent_manifest_path(agent_dir: str) -> str:
    """`AGENT.md` inside an agent folder."""
    return os.path.join(agent_dir, COMPONENT_MARKERS["agent"])


def load_agent_module(agent_dir: str) -> Optional[ModuleType]:
    """The agent's `agent.py`, imported fresh with its folder as the package, or None.

    Raises:
        InvalidAgentSpec: `validate_input` or `validate_output` is defined but not callable.
    """
    module_path = os.path.join(agent_dir, AGENT_MODULE)
    if not os.path.isfile(module_path):
        return None
    # a private package per agent folder: no clash with installed packages or another agent.
    # reloaded on every load, so code edited in an open interpreter is picked up
    folder = os.path.abspath(agent_dir)
    package = f"_dlt_agent_{hashlib.sha256(folder.encode()).hexdigest()[:12]}"
    module = import_folder_module(folder, os.path.splitext(AGENT_MODULE)[0], package, reload=True)
    for name in (VALIDATE_INPUT, VALIDATE_OUTPUT):
        if getattr(module, name, None) is not None and not callable(getattr(module, name)):
            raise InvalidAgentSpec(module_path, f"`{name}` must be a function")
    return module


def load_agent_spec(agent_dir: str) -> TAgentSpec:
    """Reads `AGENT.md` from an agent folder: frontmatter plus the body as `system_prompt`.

    Raises:
        InvalidAgentSpec: The body is empty, or a declared field breaks the contract.
    """
    path = agent_manifest_path(agent_dir)
    if not os.path.isfile(path):
        raise InvalidAgentSpec(path, "file does not exist")
    try:
        frontmatter, body = MarkdownDocument(
            Path(path).read_text(encoding="utf-8")
        ).split_frontmatter()
    except yaml.YAMLError as ex:
        raise InvalidAgentSpec(path, f"frontmatter is not valid YAML: {ex}") from ex
    if not body.strip():
        raise InvalidAgentSpec(path, "body is empty. The body is the system prompt")

    raw_spec: Dict[str, Any] = dict(frontmatter)
    raw_spec["system_prompt"] = body.strip()
    # frontmatter and all its fields are optional, the name falls back to the folder
    if not raw_spec.get("name"):
        raw_spec["name"] = os.path.basename(os.path.normpath(agent_dir))
    return validate_agent_spec(cast(TAgentSpec, raw_spec), path)


def validate_agent_spec(spec: TAgentSpec, source: str) -> TAgentSpec:
    """Validates an agent spec from `AGENT.md` or a function and normalizes it in place.

    Raises:
        InvalidAgentSpec: The name or the system prompt is missing, or a field breaks the contract.
    """
    # imported here because agent reflection imports this module
    from dlt._workspace.deployment.agent.reflection import with_standard_output

    declared: Dict[str, Any] = dict(spec)
    for required_key in ("name", "system_prompt"):
        if not declared.get(required_key):
            raise InvalidAgentSpec(source, f"must declare {required_key!r}")

    if not declared.get("description"):
        # a bare `description:` reads as null in YAML, and no description is not an empty one
        spec.pop("description", None)
    spec["output"] = with_standard_output(declared.get("output"), source)
    spec["inputs"] = declared.get("inputs") or {}
    if "prompt" in spec["inputs"]:
        raise InvalidAgentSpec(source, "inputs must not declare 'prompt'. Put the task in the body")
    try:
        access = normalize_access(declared.get("access") or {})
    except ValueError as ex:
        raise InvalidAgentSpec(source, str(ex)) from ex
    if access:
        spec["access"] = access
    # a single component may be written without the list, as an access verb may
    fields = cast(Dict[str, Any], spec)
    for list_key in ("tools", "skills", "rules"):
        if isinstance(fields.get(list_key), str):
            fields[list_key] = [fields[list_key]]
    defaults = fields.get("defaults")
    if isinstance(defaults, Mapping) and isinstance(defaults.get("execute"), Mapping):
        try:
            fields["defaults"] = {**defaults, "execute": normalize_execute(defaults["execute"])}
        except (TypeError, ValueError) as ex:
            raise InvalidAgentSpec(source, f"defaults.execute.timeout does not parse: {ex}") from ex
    try:
        validation.validate_dict(TAgentSpec, spec, source)
    except DictValidationException as ex:
        raise InvalidAgentSpec(source, str(ex)) from ex
    concurrency = spec.get("defaults", {}).get("execute", {}).get("concurrency")
    if concurrency is not None and (isinstance(concurrency, bool) or concurrency < 1):
        raise InvalidAgentSpec(
            source,
            "defaults.execute.concurrency must be a positive integer, or null for no limit."
            f" Got {concurrency!r}",
        )
    return spec


def to_agent_definition(
    spec: TAgentSpec,
    agent_file: Optional[str] = None,
    instructions: Optional[str] = None,
    model: Optional[str] = None,
) -> TAgentDefinition:
    """Agent definition for the manifest, from a spec plus the decorator overrides."""
    # `defaults` and the system prompt stay out. `inputs` and `output` go to the job definition
    definition: TAgentDefinition = {
        "engine_version": AGENT_DEFINITION_ENGINE_VERSION,
        "name": spec["name"],
    }
    if description := spec.get("description"):
        definition["description"] = description
    if agent_file:
        definition["agent_file"] = agent_file
    raw: Dict[str, Any] = dict(spec)
    for key in ("tools", "skills", "rules"):
        value = raw.get(key)
        if value:
            definition[key] = list(value)
    if instructions:
        definition["instructions"] = instructions
    if model:
        definition["model"] = model
    return definition


def inputs_schema(spec: TAgentSpec) -> Dict[str, Any]:
    """`inputs` as JSON Schema."""
    schema: Dict[str, Any] = dict(spec["inputs"])
    # `required: {}` is how "nothing is required" was written. JSON Schema wants an array
    required = schema.get("required")
    if isinstance(required, dict):
        schema["required"] = sorted(required)
    return schema


def granted(spec: TAgentSpec, axis: str) -> Set[str]:
    """Verbs the agent declared on one `access` axis, with `all` expanded."""
    return granted_verbs(spec.get("access"), axis)


def render_placeholders(template: str, values: Mapping[str, Any]) -> Tuple[str, List[str]]:
    """Substitutes `{{ name }}` and `{{ a.b }}`, blanking what is absent.

    Returns:
        Tuple[str, List[str]]: Rendered text, and the placeholders that did not resolve.
    """
    unresolved: List[str] = []

    def lookup(match: "re.Match[str]") -> str:
        value: Any = values
        for part in match.group(1).split("."):
            if not isinstance(value, Mapping) or part not in value:
                unresolved.append(match.group(1))
                return ""
            value = value[part]
        return "" if value is None else str(value)

    return _PLACEHOLDER.sub(lookup, template), unresolved


def _workspace_path(ref: str, kind: "TComponentType", workspace_root: str) -> str:
    """Resolve a workspace-relative component ref, refusing anything outside the workspace."""
    candidate = os.path.realpath(os.path.join(workspace_root, ref))
    root = os.path.realpath(workspace_root)
    if os.path.commonpath([candidate, root]) != root:
        raise AgentComponentNotFound(ref, kind, [f"{candidate} (outside the workspace)"])
    return candidate


def is_path_ref(ref: str) -> bool:
    return os.sep in ref or "/" in ref or ref.endswith((".md", ".mdc"))


def get_path_ref_name(agent_ref: str) -> str:
    """Gets the name of the agent folder that the path `agent_ref` points at."""
    return os.path.basename(_strip_agent_manifest(agent_ref.replace("\\", "/").rstrip("/")))


def _strip_agent_manifest(path: str) -> str:
    """Returns the agent folder of `path`, which points at the folder or at its `AGENT.md`."""
    if os.path.basename(path) == COMPONENT_MARKERS["agent"]:
        return os.path.dirname(path)
    return path


def resolve_agent_dir(agent_ref: str, workspace_root: str) -> str:
    """Resolves `<toolkit>:<agent>` or a workspace-relative path to an agent folder.

    Args:
        agent_ref (str): `"<toolkit>:<agent>"` reference, or a path under the workspace.
        workspace_root (str): Workspace directory the reference is resolved against.

    Returns:
        str: Absolute path of the agent folder.

    Raises:
        AgentComponentNotFound: The reference does not name an installed agent.
    """
    if is_path_ref(agent_ref):
        candidate = _strip_agent_manifest(_workspace_path(agent_ref, "agent", workspace_root))
        if os.path.isfile(agent_manifest_path(candidate)):
            return candidate
        raise AgentComponentNotFound(agent_ref, "agent", [agent_manifest_path(candidate)])

    toolkit, _, name = agent_ref.rpartition(":")
    path = _AIAgent.resolve_installed_component(toolkit, name, "agent", Path(workspace_root))
    if path is None:
        raise AgentComponentNotFound(
            agent_ref,
            "agent",
            _component_destination("agent", toolkit, name, workspace_root),
            toolkit=toolkit,
            installed=toolkit in load_toolkits_index(),
        )
    return str(path.parent)


def resolve_component_ref(ref: str, kind: "TComponentType", workspace_root: str) -> str:
    """Resolves a skill or rule ref to the file installed in the project."""
    if is_path_ref(ref):
        candidate = _workspace_path(ref, kind, workspace_root)
        if os.path.isfile(candidate):
            return candidate
        raise AgentComponentNotFound(ref, kind, [candidate])

    toolkit, _, name = ref.rpartition(":")
    path = _AIAgent.resolve_installed_component(toolkit, name, kind, Path(workspace_root))
    if path is None:
        raise AgentComponentNotFound(
            ref,
            kind,
            _component_destination(kind, toolkit, name, workspace_root),
            toolkit=toolkit,
            installed=toolkit in load_toolkits_index(),
        )
    return str(path)


def _component_destination(
    kind: "TComponentType", toolkit: str, name: str, workspace_root: str
) -> List[str]:
    """Paths where installing the toolkit would put the component, per AI tool it targets."""
    from dlt._workspace.cli.dlthub.ai.agents import AI_AGENTS

    entry = load_toolkits_index().get(toolkit)
    host = entry.get("agent") if entry else None
    variants = [AI_AGENTS[host]] if host in AI_AGENTS else list(AI_AGENTS.values())
    paths = [
        variant().component_path(kind, name, toolkit, Path(workspace_root)) for variant in variants
    ]
    return [str(path) for path in paths if path is not None]


def inline_components(refs: List[str], kind: TComponentType, workspace_root: str) -> List[str]:
    """Reads each ref and wraps it in a labelled block for the system prompt."""
    blocks: List[str] = []
    for ref in refs or []:
        try:
            path = resolve_component_ref(ref, kind, workspace_root)
        except AgentComponentNotFound as e:
            # a missing skill or rule weakens the agent but does not break it
            logger.info(f"Skipping {kind} {ref!r} for the agent prompt: {e}")
            continue
        text = open(path, "r", encoding="utf-8").read().strip()
        blocks.append(f'<{kind} ref="{ref}">\n{text}\n</{kind}>')
    return blocks


def load_agent_skills(refs: List[str], workspace_root: str) -> Dict[str, TSkillInfo]:
    """Reads the declared skills, keyed by ref. Skips a skill that is not installed or whose name
    another declared skill already has."""
    skills: Dict[str, TSkillInfo] = {}
    for ref in refs or []:
        try:
            path = resolve_component_ref(ref, "skill", workspace_root)
        except AgentComponentNotFound as e:
            logger.info(f"Skipping skill {ref!r} for the agent: {e}")
            continue
        skill = read_skill_info(Path(path))
        if any(declared["name"] == skill["name"] for declared in skills.values()):
            logger.info(
                f"Skipping skill {ref!r}: another declared skill is named {skill['name']!r}"
            )
            continue
        skills[ref] = skill
    return skills
