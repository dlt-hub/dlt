"""Tests for @job, @interactive, @pipeline_run, and @agent decorators."""

import asyncio
import inspect
import re
import sys
from io import BytesIO
from typing import Any, Dict, List, Literal, Optional, cast

import pytest

import dlt
from dlt.common.configuration.specs import (
    BaseConfiguration,
    ConnectionStringCredentials,
    configspec,
)
from dlt.common.typing import Annotated, TSecretStrValue, TypedDict
from dlt.common.warnings import DltDeprecationWarning
from dlt._workspace.deployment.agent.typing import TAgentSpec
from dlt._workspace.deployment import freshness
from dlt._workspace.deployment._retry_helpers import compute_retry_delay, normalize_retry
from dlt._workspace.deployment.decorators import JobFactory, agent, interactive, job, pipeline_run
from dlt._workspace.deployment.exceptions import (
    InvalidFreshnessOptions,
    InvalidJobDefinition,
    InvalidJobName,
    InvalidJobSection,
)
from dlt._workspace.deployment.manifest import (
    expand_triggers,
    load_manifest,
    save_manifest,
    validate_job_definition,
)
from dlt._workspace.deployment.reflection import Entity
from dlt._workspace.deployment.typing import (
    TJobDefinition,
    TJobRunContext,
    TTrigger,
    resolve_freshness_options,
)
from dlt._workspace.typing import TWorkspaceAccess

from tests.workspace.manifest_utils import make_manifest
from tests.workspace.utils import importable_workspace


# module-level sources and resources for deliver tests


@dlt.source
def _deliver_source():
    @dlt.resource
    def r():
        yield 1

    return r


@dlt.resource
def _deliver_standalone_resource():
    yield 1


def test_job_decorator() -> None:
    """@job without and with parens, callable, metadata, async."""

    # no parens
    @job
    def no_parens():
        """A simple job."""
        return "done"

    assert isinstance(no_parens, JobFactory)
    assert no_parens.name == "no_parens"
    assert no_parens.job_type == "batch"
    assert no_parens() == "done"

    # with parens and args
    @job(trigger="0 8 * * *", execute={"timeout": {"timeout": 14400.0}})
    def with_parens():
        return "scheduled"

    assert with_parens.execute == {"timeout": {"timeout": 14400.0}, "concurrency": 1}
    assert with_parens.trigger == [TTrigger("schedule:0 8 * * *")]
    assert with_parens() == "scheduled"

    # custom name and section
    @job(name="custom", section="my_section")
    def ignored_name():
        pass

    assert ignored_name.job_ref == "jobs.my_section.custom"

    # expose spec
    @job(expose={"starred": True, "tags": ["ingestion"]})
    def tagged():
        pass

    job_def = tagged.to_job_definition()
    assert job_def["expose"]["starred"] is True
    assert job_def["expose"]["tags"] == ["ingestion"]

    # async
    @job
    async def async_fn():
        return "async_done"

    assert inspect.iscoroutinefunction(async_fn._deco_f)
    assert asyncio.run(async_fn()) == "async_done"

    # signature preserved
    @job
    def with_params(x: int, y: str = "hello"):
        return f"{x}-{y}"

    sig = inspect.signature(with_params)
    assert "x" in sig.parameters
    assert "y" in sig.parameters


@pytest.mark.parametrize(
    "decorator_factory",
    [
        lambda name: job(name=name),
        lambda name: interactive(name=name),
        lambda name: pipeline_run("p", name=name),
    ],
    ids=["job", "interactive", "pipeline_run"],
)
@pytest.mark.parametrize(
    "bad_name",
    ["with space", "with-dash", "with.dot", "1leading_digit", "", "name!"],
    ids=["space", "dash", "dot", "leading-digit", "empty", "punctuation"],
)
def test_decorator_rejects_non_identifier_name(decorator_factory: Any, bad_name: str) -> None:
    """Decorator-supplied name must be a valid Python identifier."""
    with pytest.raises(InvalidJobName) as exc_info:
        decorator_factory(bad_name)

    msg = str(exc_info.value)
    assert bad_name in msg or repr(bad_name) in msg
    # error nudges the user toward expose.display_name
    assert "display_name" in msg
    assert exc_info.value.name == bad_name


@pytest.mark.parametrize(
    "good_name",
    ["snake_case", "_underscore_prefix", "camelCase", "with_digits_123", "x"],
    ids=["snake", "underscore", "camel", "digits", "single-letter"],
)
def test_decorator_accepts_valid_identifier_name(good_name: str) -> None:
    """Valid Python identifiers are accepted as decorator names."""

    @job(name=good_name, section="sec")
    def fn():
        pass

    assert fn.name == good_name
    assert fn.job_ref == f"jobs.sec.{good_name}"


@pytest.mark.parametrize(
    "decorator_factory",
    [
        lambda section: job(section=section),
        lambda section: interactive(section=section),
        lambda section: pipeline_run("p", section=section),
    ],
    ids=["job", "interactive", "pipeline_run"],
)
@pytest.mark.parametrize(
    "bad_section",
    ["with space", "with-dash", "with.dot", "1leading_digit", "", "section!"],
    ids=["space", "dash", "dot", "leading-digit", "empty", "punctuation"],
)
def test_decorator_rejects_non_identifier_section(decorator_factory: Any, bad_section: str) -> None:
    """Decorator-supplied section must be a valid Python identifier."""
    with pytest.raises(InvalidJobSection) as exc_info:
        decorator_factory(bad_section)

    msg = str(exc_info.value)
    assert bad_section in msg or repr(bad_section) in msg
    assert "section" in msg.lower()
    assert exc_info.value.section == bad_section


@pytest.mark.parametrize(
    "good_section",
    ["snake_case", "_underscore_prefix", "camelCase", "with_digits_123", "x"],
    ids=["snake", "underscore", "camel", "digits", "single-letter"],
)
def test_decorator_accepts_valid_identifier_section(good_section: str) -> None:
    """Valid Python identifiers are accepted as decorator sections."""

    @job(name="my_job", section=good_section)
    def fn():
        pass

    assert fn.section == good_section
    assert fn.job_ref == f"jobs.{good_section}.my_job"


def test_decorator_display_name_in_expose() -> None:
    """`expose.display_name` is preserved on the job definition."""

    @job(name="daily_etl", expose={"display_name": "Daily ETL (production)"})
    def fn():
        pass

    job_def = fn.to_job_definition()
    assert job_def["expose"]["display_name"] == "Daily ETL (production)"
    # technical name is unchanged
    assert fn.name == "daily_etl"

    # display_name passes through interactive and pipeline_run too
    @interactive(expose={"display_name": "My API"})
    def api():
        pass

    assert api.to_job_definition()["expose"]["display_name"] == "My API"

    @pipeline_run("analytics", expose={"display_name": "Analytics loader"})
    def loader():
        pass

    assert loader.to_job_definition()["expose"]["display_name"] == "Analytics loader"


@pytest.mark.parametrize(
    "decorator_factory",
    [
        lambda access: job(access=access),
        lambda access: interactive(access=access),
        lambda access: pipeline_run("p", access=access),
    ],
    ids=["job", "interactive", "pipeline_run"],
)
def test_decorator_access_in_job_definition(decorator_factory: Any) -> None:
    """`access=` is what the job declares it needs to run."""
    access: TWorkspaceAccess = {"data": ["read"], "local": ["read"]}

    @decorator_factory(access)
    def declares():
        pass

    assert declares.to_job_definition()["access"] == access

    # a single verb is stored as a list
    @decorator_factory({"data": "read"})
    def declares_verb():
        pass

    assert declares_verb.to_job_definition()["access"] == {"data": ["read"]}

    # a job that declares none gets the data access of its job type when dlt generates the manifest
    @decorator_factory(None)
    def declares_none():
        pass

    assert "access" not in declares_none.to_job_definition()


@pytest.mark.parametrize(
    "access",
    [{"database": ["read"]}, {"data": ["drop"]}, {"data": 1}, "data:read"],
    ids=["unknown-axis", "unknown-verb", "not-a-verb", "not-a-mapping"],
)
def test_decorator_refuses_invalid_access(access: Any) -> None:
    @job(access=access)
    def declares():
        pass

    with pytest.raises(InvalidJobDefinition, match="declares"):
        declares.to_job_definition()


def test_interactive_decorator() -> None:
    """@interactive without and with parens, defaults, custom settings, async."""

    # no parens — defaults
    @interactive
    def default_app():
        pass

    assert isinstance(default_app, JobFactory)
    assert default_app.job_type == "interactive"
    assert default_app.expose == {"interface": "gui"}
    assert default_app.trigger == [TTrigger("http:")]

    # custom interface
    @interactive(interface="rest_api")
    def custom_api():
        pass

    assert custom_api.expose == {"interface": "rest_api"}
    assert custom_api.trigger == [TTrigger("http:")]

    # mcp interface
    @interactive(interface="mcp")
    def mcp_server():
        """MCP tool server."""
        pass

    job_def = mcp_server.to_job_definition()
    assert job_def["expose"]["interface"] == "mcp"
    assert job_def["description"] == "MCP tool server."

    # async
    @interactive
    async def async_app():
        return "async_interactive"

    assert asyncio.run(async_app()) == "async_interactive"
    assert async_app.job_type == "interactive"

    # concurrency defaults to 1 for interactive
    assert default_app.execute["concurrency"] == 1


def test_trigger_properties_and_chaining() -> None:
    """Trigger properties (.success/.fail/.completed) and chaining."""

    @job
    def upstream():
        pass

    section = upstream.section

    # trigger properties
    assert upstream.success == TTrigger(f"job.success:jobs.{section}.upstream")
    assert upstream.fail == TTrigger(f"job.fail:jobs.{section}.upstream")
    assert upstream.completed == (upstream.success, upstream.fail)

    # chaining via trigger list
    @job(trigger=[upstream.success, "tag:backfill"])
    def downstream():
        pass

    assert downstream.trigger[0] == upstream.success
    assert downstream.trigger[1] == TTrigger("tag:backfill")

    # trigger properties on interactive jobs
    @interactive
    def my_app():
        pass

    assert my_app.success == TTrigger(f"job.success:jobs.{my_app.section}.my_app")


@pytest.mark.parametrize(
    "decorator,decorator_kwargs,user_execute,expected_concurrency",
    [
        # batch default: no user execute → concurrency=1
        ("batch", {"trigger": "0 8 * * *"}, None, 1),
        # batch default with other execute fields preserved → concurrency=1 added
        ("batch", {"trigger": "0 8 * * *"}, {"timeout": 3600}, 1),
        # batch explicit override: user concurrency wins
        ("batch", {"trigger": "0 8 * * *"}, {"concurrency": 5}, 5),
        # batch explicit None: no-limit — setdefault does NOT overwrite
        ("batch", {"trigger": "0 8 * * *"}, {"concurrency": None}, None),
        # interactive default → concurrency=1
        ("interactive", {"interface": "rest_api"}, None, 1),
        # interactive explicit override: user concurrency wins
        ("interactive", {"interface": "rest_api"}, {"concurrency": 3}, 3),
        # interactive explicit None: no-limit
        ("interactive", {"interface": "rest_api"}, {"concurrency": None}, None),
    ],
    ids=[
        "batch-default",
        "batch-default-with-timeout",
        "batch-override-int",
        "batch-override-none-unlimited",
        "interactive-default",
        "interactive-override-int",
        "interactive-override-none-unlimited",
    ],
)
def test_concurrency_default_and_override(
    decorator: str,
    decorator_kwargs: Any,
    user_execute: Any,
    expected_concurrency: Any,
) -> None:
    """Both batch and interactive default to concurrency=1; user values always win."""
    deco = job if decorator == "batch" else interactive
    kwargs = dict(decorator_kwargs)
    if user_execute is not None:
        kwargs["execute"] = user_execute

    @deco(**kwargs)
    def my_job():
        pass

    assert my_job.execute["concurrency"] == expected_concurrency


def test_job_definition_batch() -> None:
    """to_job_definition produces correct TJobDefinition for batch jobs."""

    @job(
        trigger="0 8 * * *",
        execute={"timeout": {"timeout": 14400.0}},
        expose={"starred": True, "tags": ["etl"]},
    )
    def etl():
        """Daily ETL."""
        pass

    job_def = etl.to_job_definition()
    assert job_def["job_ref"] == f"jobs.{etl.section}.etl"
    assert job_def["entry_point"]["job_type"] == "batch"
    assert job_def["entry_point"]["function"] == "etl"
    assert job_def["entry_point"]["launcher"] == "dlt._workspace.deployment.launchers.job"
    assert job_def["triggers"] == [TTrigger("schedule:0 8 * * *")]
    assert job_def["execute"]["timeout"] == {"timeout": 14400.0}
    # batch default: concurrency=1 (user can override by passing a value, or None for no-limit)
    assert job_def["execute"]["concurrency"] == 1
    assert job_def["expose"]["starred"] is True
    assert job_def["expose"]["tags"] == ["etl"]
    assert job_def["description"] == "Daily ETL."


def test_job_description_overrides_docstring() -> None:
    @job
    def etl() -> None:
        """Daily ETL."""

    etl.description = "Set on the job."
    assert etl.to_job_definition()["description"] == "Set on the job."


@pytest.mark.parametrize(
    "deco_kwargs,expected",
    [
        (
            {"incremental_mode": "interval", "interval": {"start": "2024-01-01T00:00:00Z"}},
            "interval",
        ),
        # explicit pipeline mode is emitted so it survives `jobs` config defaults
        ({"incremental_mode": "pipeline"}, "pipeline"),
        ({}, None),
    ],
    ids=["interval", "explicit-pipeline", "unset"],
)
def test_job_definition_incremental_mode(deco_kwargs: Dict[str, Any], expected: str) -> None:
    """Engine-2 job definitions carry `incremental_mode` only; unset emits nothing."""

    @job(**deco_kwargs)
    def etl():
        pass

    job_def = etl.to_job_definition()
    assert job_def.get("incremental_mode") == expected
    assert "allow_external_schedulers" not in job_def

    @pipeline_run("my_pipeline", **deco_kwargs)
    def run_pipeline():
        pass

    assert run_pipeline.to_job_definition().get("incremental_mode") == expected


def test_job_definition_auto_refresh_pipeline_mode() -> None:
    @job(auto_refresh_pipeline_mode="drop_sources")
    def refreshing():
        pass

    @job
    def plain():
        pass

    assert refreshing.to_job_definition()["auto_refresh_pipeline_mode"] == "drop_sources"
    assert "auto_refresh_pipeline_mode" not in plain.to_job_definition()


def test_deprecated_refresh_kwarg_maps_to_refresh_propagation() -> None:
    with pytest.warns(DltDeprecationWarning, match="refresh_propagation"):

        @job(refresh="block")  # type: ignore[call-overload]
        def etl():
            pass

    assert etl.refresh_propagation == "block"
    assert etl.to_job_definition()["refresh_propagation"] == "block"

    # explicit new arg wins: the decorator discards the converted deprecated value
    with pytest.warns(DltDeprecationWarning):

        @job(refresh="block", refresh_propagation="always")  # type: ignore[call-overload]
        def etl_both():
            pass

    assert etl_both.refresh_propagation == "always"

    # also when the explicit value equals the default, which must not read as "unset"
    with pytest.warns(DltDeprecationWarning):

        @job(refresh="block", refresh_propagation="auto")  # type: ignore[call-overload]
        def etl_explicit_auto():
            pass

    assert etl_explicit_auto.refresh_propagation == "auto"


def test_deprecated_allow_external_schedulers_maps_to_incremental_mode() -> None:
    with pytest.warns(DltDeprecationWarning, match="incremental_mode"):

        @job(allow_external_schedulers=True, interval={"start": "2024-01-01T00:00:00Z"})  # type: ignore[call-overload]
        def etl():
            pass

    assert etl.incremental_mode == "interval"
    assert etl.to_job_definition()["incremental_mode"] == "interval"

    # False is equivalent to the replacement spelling, so it pins `pipeline`
    with pytest.warns(DltDeprecationWarning):

        @job(allow_external_schedulers=False)  # type: ignore[call-overload]
        def etl_off():
            pass

    assert etl_off.incremental_mode == "pipeline"
    job_def = etl_off.to_job_definition()
    assert job_def["incremental_mode"] == "pipeline"
    assert "allow_external_schedulers" not in job_def


def test_unknown_kwarg_still_raises_type_error() -> None:
    with pytest.raises(TypeError, match="unexpected keyword argument"):

        @job(refrsh="block")  # type: ignore[call-overload]
        def etl():
            pass


def test_deprecated_kwarg_routed_through_pipeline_run_and_interactive() -> None:
    # pipeline_run and interactive forward **kwargs into _job, so the same deprecation applies
    with pytest.warns(DltDeprecationWarning, match="refresh_propagation"):

        @pipeline_run("my_pipeline", refresh="always")  # type: ignore[call-arg]
        def pr():
            pass

    assert pr.refresh_propagation == "always"

    with pytest.warns(DltDeprecationWarning, match="refresh_propagation"):

        @interactive(refresh="always")  # type: ignore[call-overload]
        def it():
            pass

    assert it.refresh_propagation == "always"


@pytest.mark.parametrize(
    "deco,apply",
    [
        ("job", lambda **kw: job(**kw)),
        ("interactive", lambda **kw: interactive(**kw)),
        ("pipeline_run", lambda **kw: pipeline_run("my_pipeline", **kw)),
    ],
    ids=["job", "interactive", "pipeline_run"],
)
def test_messages_name_the_decorator_used(deco: str, apply: Any) -> None:
    """`_job` serves all three, so a shared message would send users to the wrong decorator."""
    with pytest.warns(DltDeprecationWarning, match=rf"deprecated at `@{deco}`"):
        apply(refresh="block")(lambda: None)

    with pytest.raises(TypeError, match=rf"^{deco}\(\) got an unexpected keyword argument"):
        apply(bogus=1)(lambda: None)


def test_job_definition_interactive() -> None:
    """to_job_definition produces correct TJobDefinition for interactive jobs."""

    @interactive(interface="rest_api")
    def api():
        pass

    job_def = api.to_job_definition()
    assert job_def["entry_point"]["job_type"] == "interactive"
    assert job_def["expose"] == {"interface": "rest_api"}
    assert "expose" not in job_def["entry_point"]
    assert job_def["triggers"] == [TTrigger("http:")]


def test_job_definition_omits_unset_fields() -> None:
    """Optional fields are omitted from job definition when not set."""

    @job
    def bare():
        pass

    job_def = bare.to_job_definition()
    assert "description" not in job_def
    assert "timeout" not in job_def["execute"]
    assert "tags" not in job_def
    assert "deliver" not in job_def
    assert "expose" not in job_def
    assert "require" not in job_def
    assert job_def["triggers"] == []


def test_require_static_egress_ips_stored_on_job_definition() -> None:
    """`require.static_egress_ips` is passed through to the job definition."""

    @job(require={"static_egress_ips": True})
    def vendor_sync():
        pass

    job_def = vendor_sync.to_job_definition()
    assert job_def["require"]["static_egress_ips"] is True


def test_require_instance_stored_on_job_definition() -> None:
    """`require.instance` is passed through to the job definition as an opaque dict."""

    @job(require={"instance": {"size": "medium"}})
    def train():
        pass

    job_def = train.to_job_definition()
    assert job_def["require"]["instance"] == {"size": "medium"}


def test_require_machine_emits_deprecation_warning() -> None:
    """Deprecated `require.machine` warns and migrates to `require.instance`."""

    with pytest.warns(DltDeprecationWarning, match="require.instance"):

        @job(require={"machine": "gpu-a100"})  # type: ignore[call-overload]
        def legacy():
            pass

    job_def = legacy.to_job_definition()
    assert job_def["require"]["instance"] == {"size": "gpu-a100"}
    assert "machine" not in job_def["require"]


def test_require_instance_no_deprecation_warning(recwarn: Any) -> None:
    """Using `require.instance` alone does not emit a deprecation warning."""

    @job(require={"instance": {"size": "medium"}})
    def train():
        pass

    assert not [w for w in recwarn.list if issubclass(w.category, DltDeprecationWarning)]


def test_config_key_discovery() -> None:
    """Config keys from dlt.config.value defaults are discovered in job definition."""

    @job
    def with_config(api_key=dlt.config.value, limit=dlt.config.value):
        pass

    job_def = with_config.to_job_definition()
    assert "api_key" in job_def["config_keys"]
    assert "limit" in job_def["config_keys"]


def test_a_job_declares_its_arguments() -> None:
    """A job's `inputs` schema covers the same arguments as `config_keys`, with their types."""

    @job
    def typed_job(
        run_context: TJobRunContext = None,
        since: str = dlt.config.value,
        depth: int = 3,
        verbose: bool = False,
    ):
        """Reads what configuration gives it."""

    job_def = typed_job.to_job_definition()
    inputs = job_def["inputs"]

    assert set(inputs["properties"]) == set(job_def["config_keys"]) == {"since", "depth", "verbose"}
    # `dlt.config.value` is required with no default; a real default is optional and carries it
    assert inputs["required"] == ["since"]
    assert inputs["properties"]["depth"] == {"default": 3, "type": "integer"}
    assert inputs["properties"]["verbose"]["type"] == "boolean"


def test_optional_literal_and_list_arguments(monkeypatch: pytest.MonkeyPatch) -> None:
    @job
    def refresh_tables(
        mode: Optional[Literal["drop_data", "drop_sources"]] = None,
        resources: List[str] = ["customers"],  # noqa: B006
    ):
        return mode, resources

    properties = refresh_tables.to_job_definition()["inputs"]["properties"]
    assert properties["mode"] == {
        "anyOf": [{"enum": ["drop_data", "drop_sources"], "type": "string"}, {"type": "null"}]
    }
    assert properties["resources"] == {
        "type": "array",
        "items": {"type": "string"},
        "default": ["customers"],
    }

    assert refresh_tables() == (None, ["customers"])
    monkeypatch.setenv("MODE", "drop_data")
    monkeypatch.setenv("RESOURCES", '["orders"]')
    assert refresh_tables() == ("drop_data", ["orders"])


def test_the_run_context_is_not_an_argument() -> None:
    """The launcher passes it, configuration never does, so it is in neither list."""

    @job
    def needs_context(run_context: TJobRunContext):
        pass

    @job
    def optional_context(run_context: TJobRunContext = None):
        pass

    for job_def in (needs_context.to_job_definition(), optional_context.to_job_definition()):
        assert "inputs" not in job_def
        assert "config_keys" not in job_def


def test_an_argument_configuration_cannot_fill_is_not_declared() -> None:
    """No default means nothing can inject it, so the manifest does not offer it."""

    @job
    def positional(needed: str, optional: int = 1):
        pass

    job_def = positional.to_job_definition()
    assert set(job_def["inputs"]["properties"]) == set(job_def["config_keys"]) == {"optional"}


class _Report(TypedDict):
    rows: int


@pytest.mark.parametrize(
    "hint,declares",
    [(_Report, True), ("_Report", True), (Dict[str, Any], False), (str, False), (None, False)],
    ids=["typeddict", "pep563-typeddict", "dict", "str", "none"],
)
def test_a_job_declares_an_output_only_when_it_returns_one(hint: Any, declares: bool) -> None:
    """`output` is the result contract, and a TypedDict return type is how a job declares one."""

    def returns() -> Any:
        pass

    returns.__annotations__["return"] = hint
    job_def = job(returns).to_job_definition()

    assert ("output" in job_def) is declares
    if declares:
        assert job_def["output"]["properties"]["rows"]["type"] == "integer"


def test_an_unreadable_signature_still_deploys() -> None:
    """An argument configuration cannot resolve is neither a config key nor an input."""

    @job
    def opaque(thing: "NoSuchType" = None):  # type: ignore[name-defined] # noqa: F821
        pass

    job_def = opaque.to_job_definition()

    assert "config_keys" not in job_def
    assert "inputs" not in job_def


def test_a_job_describes_what_configuration_injects_without_pydantic(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Credentials and configspec arguments are described, and no pydantic is needed for it."""

    @configspec
    class Table(BaseConfiguration):
        name: str = None
        credentials: ConnectionStringCredentials = None

    @job
    def sync(
        credentials: ConnectionStringCredentials = dlt.secrets.value,
        table: Table = None,
        api_key: TSecretStrValue = dlt.secrets.value,
        mode: Literal["full", "delta"] = "full",
    ):
        pass

    # any import of pydantic fails, also through dlt's wrapper loaded by earlier tests
    for module in ("pydantic", "dlt.common.libs.pydantic"):
        monkeypatch.setitem(sys.modules, module, None)
    inputs = sync.to_job_definition()["inputs"]
    properties, defs = inputs["properties"], inputs["$defs"]

    assert inputs["required"] == ["credentials", "api_key"]
    # credentials take their fields or a connection string, and keep their password write-only
    credentials_ref = {"$ref": "#/$defs/ConnectionStringCredentials"}
    assert properties["credentials"] == {"anyOf": [credentials_ref, {"type": "string"}]}
    password = defs["ConnectionStringCredentials"]["properties"]["password"]
    assert password["writeOnly"] is True
    # a configspec nests, and its own nested credentials point at the same definition
    assert properties["table"]["anyOf"] == [{"$ref": "#/$defs/Table"}, {"type": "null"}]
    assert defs["Table"]["properties"]["credentials"]["anyOf"][0] == credentials_ref
    # a configspec field without a value and not optional is required, as the resolver sees it
    assert defs["Table"]["required"] == ["name", "credentials"]
    assert properties["api_key"] == {"type": "string", "writeOnly": True}
    assert properties["mode"] == {"enum": ["full", "delta"], "type": "string", "default": "full"}


def test_entity_annotation_reaches_the_schema() -> None:
    """`Entity` on an argument is `entity_type` in the schema, and the first one is the job's object."""

    @job
    def inspect(
        run_id: Annotated[str, Entity("job-runs")] = dlt.config.value,
        dataset: Annotated[str, Entity("dataset")] = None,
        depth: int = 3,
    ):
        pass

    job_def = inspect.to_job_definition()
    properties = job_def["inputs"]["properties"]

    assert properties["run_id"]["entity_type"] == "job-runs"
    assert properties["dataset"]["entity_type"] == "dataset"
    assert "entity_type" not in properties["depth"]
    assert job_def["expose"]["object_input"] == {
        "entity_type": "job-runs",
        "input": f"{inspect.job_ref}.run_id",
    }


def test_isinstance_check() -> None:
    """Both @job and @interactive produce JobFactory instances."""

    @job
    def batch_fn():
        pass

    @interactive
    def interactive_fn():
        pass

    assert isinstance(batch_fn, JobFactory)
    assert isinstance(interactive_fn, JobFactory)
    assert not isinstance(lambda: None, JobFactory)


def test_deliver_targets() -> None:
    """deliver accepts source factory, called source, standalone resource.
    Rejects inner resources and invalid types.
    """

    # source factory (uncalled @dlt.source)
    @job(deliver=_deliver_source)
    def from_factory():
        pass

    job_def = from_factory.to_job_definition()
    ref = job_def["deliver"]["source_ref"]
    assert ref == f"sources.{_deliver_source.ref.section}.{_deliver_source.ref.name}"

    # called source instance (DltSource with _factory)
    source_instance = _deliver_source()

    @job(deliver=source_instance)
    def from_instance():
        pass

    job_def = from_instance.to_job_definition()
    assert job_def["deliver"]["source_ref"] == ref

    # standalone resource (module-level DltResource with _factory)
    @job(deliver=_deliver_standalone_resource)
    def from_resource():
        pass

    job_def = from_resource.to_job_definition()
    assert _deliver_standalone_resource._factory is not None
    factory_ref = _deliver_standalone_resource._factory.ref
    assert job_def["deliver"]["source_ref"] == f"sources.{factory_ref.section}.{factory_ref.name}"

    # inner resource (no _factory) raises on to_job_definition
    inner_resource = list(source_instance.resources.values())[0]

    @job(deliver=inner_resource)
    def from_inner():
        pass

    with pytest.raises(ValueError, match="only top-level standalone"):
        from_inner.to_job_definition()

    # invalid type raises on to_job_definition
    @job(deliver="not_a_source")  # type: ignore[call-overload]
    def from_invalid():
        pass

    with pytest.raises(ValueError, match="deliver must be"):
        from_invalid.to_job_definition()


@pytest.mark.parametrize(
    "timeout_spec,expected_timeout",
    [
        ({"timeout": 14400.0}, {"timeout": 14400.0}),
        ({"timeout": 1800.0}, {"timeout": 1800.0}),
        ({"timeout": 3600.0, "grace_period": 10.0}, {"timeout": 3600.0, "grace_period": 10.0}),
        ("4h", {"timeout": 14400.0}),
        ("30m", {"timeout": 1800.0}),
        (600, {"timeout": 600.0}),
        (3600.0, {"timeout": 3600.0}),
    ],
    ids=[
        "dict-14400s",
        "dict-1800s",
        "dict-with-grace",
        "str-4h",
        "str-30m",
        "int-600",
        "float-3600",
    ],
)
def test_execute_timeout(timeout_spec: Dict[str, Any], expected_timeout: Dict[str, Any]) -> None:
    """Execute spec timeout accepts TTimeoutSpec, str, int, or float."""

    @job(execute={"timeout": timeout_spec})  # type: ignore[call-overload]
    def my_job():
        pass

    job_def = my_job.to_job_definition()
    assert job_def["execute"]["timeout"] == expected_timeout


def test_interactive_idle_timeout() -> None:
    """idle_timeout on interactive builds execute spec without touching grace_period."""

    @interactive(idle_timeout="24h")
    def my_app():
        pass

    job_def = my_app.to_job_definition()
    assert job_def["execute"]["timeout"] == {"timeout": 86400.0}
    assert job_def["execute"]["concurrency"] == 1


def test_interactive_no_timeout_leaves_timeout_unset() -> None:
    """interactive without idle_timeout leaves `timeout` absent — runtime fills defaults."""

    @interactive()
    def my_app():
        pass

    job_def = my_app.to_job_definition()
    assert "timeout" not in job_def["execute"]
    assert job_def["execute"]["concurrency"] == 1


def test_freshness_single_string() -> None:
    """Single freshness constraint string is normalized."""

    @job(freshness="job.is_matching_interval_fresh:jobs.upstream")
    def my_job():
        pass

    job_def = my_job.to_job_definition()
    assert job_def["freshness"] == ["job.is_matching_interval_fresh:jobs.upstream"]


def test_freshness_single_property() -> None:
    """Freshness constraint from JobFactory property."""

    @job
    def upstream():
        pass

    @job(freshness=upstream.is_matching_interval_fresh)
    def downstream():
        pass

    job_def = downstream.to_job_definition()
    assert len(job_def["freshness"]) == 1
    assert "job.is_matching_interval_fresh:" in job_def["freshness"][0]


def test_freshness_multiple() -> None:
    """Multiple freshness constraints from mixed sources."""

    @job
    def up_a():
        pass

    @job
    def up_b():
        pass

    @job(freshness=[up_a.is_matching_interval_fresh, up_b.is_fresh])
    def downstream():
        pass

    job_def = downstream.to_job_definition()
    assert len(job_def["freshness"]) == 2
    assert any("is_matching_interval_fresh" in f for f in job_def["freshness"])
    assert any("is_fresh" in f for f in job_def["freshness"])


def test_freshness_options_from_is_fresh() -> None:
    """Options set with `is_fresh(...)` land in `freshness_options`, constraints stay plain."""

    @job
    def up_a():
        pass

    @job
    def up_b():
        pass

    @job
    def no_freshness():
        pass

    assert "freshness_options" not in no_freshness.to_job_definition()

    # the module level builder returns a plain string, the runtime binds it in SQL queries
    plain_a = f"job.is_fresh:{up_a.job_ref}"
    plain_b = f"job.is_fresh:{up_b.job_ref}"
    assert type(freshness.is_fresh(up_a.job_ref)) is str
    assert freshness.is_fresh(up_a.job_ref) == plain_a

    # regular constraints, calls without arguments and default values write no options
    for constraint, expected in (
        (up_a.is_fresh, [plain_a]),
        (up_a.is_fresh(), [plain_a]),
        (
            up_a.is_fresh(
                max_stale_intervals=0,
                stale_on_failed=True,
                stale_when_running=True,
                incremental=True,
            ),
            [plain_a],
        ),
        (plain_a, [plain_a]),
        (freshness.is_fresh(up_a.job_ref), [plain_a]),
        ([up_a.is_fresh, up_b.is_fresh], [plain_a, plain_b]),
        ([up_a.is_fresh, plain_b], [plain_a, plain_b]),
        ([up_a.is_matching_interval_fresh, up_b.is_fresh], None),
    ):

        @job(freshness=constraint)
        def strict():
            pass

        job_def = strict.to_job_definition()
        if expected is not None:
            assert job_def["freshness"] == expected
        assert "freshness_options" not in job_def

    # nor does the saved manifest
    buf = BytesIO()
    save_manifest(make_manifest([job_def, up_a.to_job_definition(), up_b.to_job_definition()]), buf)
    assert b"freshness_options" not in buf.getvalue()

    # options are kept per upstream, a strict upstream gets no entry
    @job
    def up_c():
        pass

    @pipeline_run(
        "report",
        freshness=[
            up_a.is_fresh,
            up_b.is_fresh(max_stale_intervals=3, stale_on_failed=False),
            up_c.is_fresh(stale_on_failed=False, stale_when_running=False),
        ],
    )
    def tolerant():
        pass

    job_def = tolerant.to_job_definition()
    assert job_def["freshness"] == [
        plain_a,
        plain_b,
        f"job.is_fresh:{up_c.job_ref}",
    ]
    assert job_def["freshness_options"] == {
        up_b.job_ref: {"max_stale_intervals": 3, "stale_on_failed": False},
        up_c.job_ref: {"stale_on_failed": False, "stale_when_running": False},
    }
    assert type(job_def["freshness"][1]) is str
    # the job definition gets a copy of the options
    job_def["freshness_options"][up_b.job_ref]["max_stale_intervals"] = 1
    assert tolerant.freshness_options[up_b.job_ref]["max_stale_intervals"] == 3
    job_def = tolerant.to_job_definition()
    validate_job_definition(job_def, raise_on_error=True, validate_dict=True)

    # only non-default values are stored
    @job(freshness=up_a.is_fresh(max_stale_intervals=2, stale_on_failed=True))
    def partial():
        pass

    assert partial.to_job_definition()["freshness_options"] == {
        up_a.job_ref: {"max_stale_intervals": 2}
    }

    # a generator keeps constraints and options, it is not in the declared type but worked before
    @job(freshness=(up.is_fresh(max_stale_intervals=1) for up in (up_a, up_b)))  # type: ignore[call-overload]
    def from_generator():
        pass

    generator_def = from_generator.to_job_definition()
    assert generator_def["freshness"] == [plain_a, plain_b]
    assert generator_def["freshness_options"] == {
        up_a.job_ref: {"max_stale_intervals": 1},
        up_b.job_ref: {"max_stale_intervals": 1},
    }

    # manifest round trip keeps the options
    buf = BytesIO()
    jobs = [job_def] + [up.to_job_definition() for up in (up_a, up_b, up_c)]
    save_manifest(make_manifest(jobs), buf)
    buf.seek(0)
    loaded = {j["job_ref"]: j for j in load_manifest(buf)["jobs"]}
    assert loaded[tolerant.job_ref]["freshness_options"] == job_def["freshness_options"]


@pytest.mark.parametrize(
    "options",
    [
        {"max_stale_intervals": -1},
        {"max_stale_intervals": True},
        {"max_stale_intervals": 1.5},
        {"stale_on_failed": 0},
        {"stale_when_running": "no"},
        {"max_stale_intervals": 1001},
        {"incremental": 1},
    ],
    ids=[
        "negative-intervals",
        "bool-intervals",
        "float-intervals",
        "int-stale-on-failed",
        "str-stale-when-running",
        "intervals-over-limit",
        "int-incremental",
    ],
)
def test_freshness_options_invalid_values(options: Dict[str, Any]) -> None:
    @job
    def upstream():
        pass

    with pytest.raises(InvalidFreshnessOptions):
        upstream.is_fresh(**options)


@pytest.mark.parametrize(
    "options,stored,incremental",
    [
        ({}, None, True),
        ({"incremental": False}, {"incremental": False}, False),
        ({"max_stale_intervals": 2}, {"max_stale_intervals": 2}, False),
        (
            {"max_stale_intervals": 2, "incremental": True},
            {"max_stale_intervals": 2, "incremental": True},
            True,
        ),
        ({"max_stale_intervals": 2, "incremental": False}, {"max_stale_intervals": 2}, False),
    ],
    ids=["default", "read-whole", "tolerated", "tolerated-incremental", "tolerated-read-whole"],
)
def test_freshness_options_incremental_default(
    options: Dict[str, Any], stored: Optional[Dict[str, Any]], incremental: bool
) -> None:
    """`incremental` defaults to `False` when `max_stale_intervals` is more than `0`. The job
    definition stores it only when it differs from that default."""

    @job
    def upstream():
        pass

    @job(freshness=upstream.is_fresh(**options))
    def downstream():
        pass

    job_def = downstream.to_job_definition()
    assert job_def.get("freshness_options", {}).get(upstream.job_ref) == stored
    assert resolve_freshness_options(stored)["incremental"] is incremental


def test_freshness_options_conflict_on_same_upstream() -> None:
    @job
    def upstream():
        pass

    # repeating the same constraint with the same options is fine
    @job(freshness=[upstream.is_fresh(max_stale_intervals=3)] * 2)
    def repeated():
        pass

    assert repeated.to_job_definition()["freshness_options"] == {
        upstream.job_ref: {"max_stale_intervals": 3}
    }

    # other constraint types on the same upstream carry no options
    @job(freshness=[upstream.is_matching_interval_fresh, upstream.is_fresh(max_stale_intervals=3)])
    def mixed_types():
        pass

    assert mixed_types.freshness_options == {upstream.job_ref: {"max_stale_intervals": 3}}

    for constraints in (
        [upstream.is_fresh(max_stale_intervals=3), upstream.is_fresh(max_stale_intervals=2)],
        [upstream.is_fresh(max_stale_intervals=3), upstream.is_fresh],
        [upstream.is_fresh(stale_on_failed=False), f"job.is_fresh:{upstream.job_ref}"],
    ):
        with pytest.raises(InvalidFreshnessOptions, match="another freshness constraint on"):

            @job(freshness=constraints)
            def downstream():
                pass


def test_pipeline_run_with_string_name() -> None:
    """pipeline_run with string pipeline name."""

    @pipeline_run("my_pipeline")
    def load_data():
        pass

    assert isinstance(load_data, JobFactory)
    job_def = load_data.to_job_definition()
    assert job_def["deliver"]["pipeline_name"] == "my_pipeline"
    assert job_def["expose"]["category"] == "pipeline"
    assert job_def["entry_point"]["job_type"] == "batch"


def test_pipeline_run_with_trigger() -> None:
    """pipeline_run with schedule trigger."""

    @pipeline_run("analytics", trigger="0 8 * * *")
    def daily_analytics():
        """Load analytics daily."""
        pass

    job_def = daily_analytics.to_job_definition()
    assert job_def["deliver"]["pipeline_name"] == "analytics"
    assert job_def["triggers"] == [TTrigger("schedule:0 8 * * *")]
    assert job_def["expose"]["category"] == "pipeline"
    assert job_def["description"] == "Load analytics daily."


def test_pipeline_run_with_expose_override() -> None:
    """pipeline_run with custom expose — category defaults to pipeline."""

    @pipeline_run("etl", expose={"starred": True, "tags": ["daily"]})
    def starred_etl():
        pass

    job_def = starred_etl.to_job_definition()
    assert job_def["expose"]["category"] == "pipeline"
    assert job_def["expose"]["starred"] is True
    assert job_def["expose"]["tags"] == ["daily"]


def test_job_refresh_propagation_default_auto_omitted_from_manifest() -> None:
    """Default `refresh_propagation="auto"` is not written to the manifest dict."""

    @job
    def default_job():
        pass

    assert default_job.refresh_propagation == "auto"
    job_def = default_job.to_job_definition()
    assert "refresh" not in job_def
    assert "refresh_propagation" not in job_def


@pytest.mark.parametrize("policy", ["always", "block"])
def test_job_refresh_propagation_non_default_written_to_manifest(policy: str) -> None:
    """Non-default values serialize under `refresh_propagation`."""
    refresh_policy = cast(Literal["always", "auto", "block"], policy)

    @job(refresh_propagation=refresh_policy)
    def explicit_job():
        pass

    assert explicit_job.refresh_propagation == policy
    job_def = explicit_job.to_job_definition()
    assert job_def["refresh_propagation"] == policy
    assert "refresh" not in job_def


def test_job_refresh_propagation_explicit_auto_omitted() -> None:
    """Explicitly passing `refresh_propagation="auto"` still results in no manifest field."""

    @job(refresh_propagation="auto")
    def explicit_auto():
        pass

    job_def = explicit_auto.to_job_definition()
    assert "refresh_propagation" not in job_def


def test_pipeline_run_refresh_propagation() -> None:
    """`pipeline_run` accepts and propagates the refresh policy."""

    @pipeline_run("analytics", refresh_propagation="always")
    def loader():
        pass

    assert loader.refresh_propagation == "always"
    job_def = loader.to_job_definition()
    assert job_def["refresh_propagation"] == "always"


@pytest.mark.parametrize(
    "decorator_id,tags_input,expected",
    [
        ("job", "ingestion", ["ingestion"]),
        ("job", ["ingestion"], ["ingestion"]),
        ("job", ["ingestion", "daily"], ["ingestion", "daily"]),
        ("job", [], []),
        ("pipeline_run", "daily", ["daily"]),
        ("pipeline_run", ["daily", "etl"], ["daily", "etl"]),
        ("interactive", "ops", ["ops"]),
        ("interactive", ["ops", "ui"], ["ops", "ui"]),
    ],
    ids=[
        "job-single-string",
        "job-single-element-list",
        "job-multi-list",
        "job-empty-list",
        "pipeline_run-single-string",
        "pipeline_run-multi-list",
        "interactive-single-string",
        "interactive-multi-list",
    ],
)
def test_decorator_expose_tags_normalize(
    decorator_id: str, tags_input: Any, expected: List[str]
) -> None:
    """All decorators accept `tags` as a single string or list; manifest stores list."""
    if decorator_id == "job":

        @job(expose={"tags": tags_input})
        def fn():
            pass

    elif decorator_id == "pipeline_run":

        @pipeline_run("analytics", expose={"tags": tags_input})
        def fn():
            pass

    else:

        @interactive(expose={"tags": tags_input})
        def fn():
            pass

    assert fn.to_job_definition()["expose"]["tags"] == expected


def test_expose_tags_string_drives_tag_trigger() -> None:
    """A string `tags` value still produces a single `tag:` trigger via expand_triggers."""

    @job(expose={"tags": "nightly"})
    def tagged():
        pass

    triggers = expand_triggers(tagged.to_job_definition())
    assert "tag:nightly" in triggers


_INLINE_AGENT: TAgentSpec = {
    "name": "inline-agent",
    "description": "d",
    "access": {},
    "inputs": {"type": "object", "properties": {"why": {"type": "string"}}},
    "output": {"type": "object", "properties": {"status": {}, "summary": {}}},
    "system_prompt": "Explain {{ why }}.",
}


def _policy(max_retries: int, **overrides: Any) -> Dict[str, Any]:
    policy: Dict[str, Any] = {
        "max_retries": max_retries,
        "initial_delay": 30,
        "backoff": 2.0,
        "max_delay": 3600,
        "jitter": True,
    }
    policy.update(overrides)
    return policy


def _decorated_with_retry(kind: str, retry: Any) -> Any:
    kwargs: Dict[str, Any] = {}
    if retry is not None:
        kwargs["retry"] = retry
    if kind == "job":

        @job(**kwargs)
        def work() -> None:
            return None

        return work
    if kind == "pipeline":

        @pipeline_run("piped", **kwargs)
        def work() -> None:
            return None

        return work
    factory = agent(
        cast(TAgentSpec, dict(_INLINE_AGENT)), loop="mock-loop", name="retried", **kwargs
    )
    factory.bind_module_attr(__name__, "retried")
    return factory


def _job_definition(kind: str, retry: Any) -> TJobDefinition:
    return _job_definition_of(_decorated_with_retry(kind, retry), kind)


def _job_definition_of(factory: Any, kind: str) -> TJobDefinition:
    if kind == "agent":
        with importable_workspace("agent_workspace"):
            return factory.to_job_definition()
    return factory.to_job_definition()


@pytest.mark.parametrize(
    "kind,concurrency",
    [("job", 1), ("pipeline", 1), ("agent", 5)],
    ids=["job", "pipeline", "agent"],
)
@pytest.mark.parametrize(
    "retry,expected_retry",
    [
        pytest.param(3, _policy(3), id="shorthand-3"),
        pytest.param(0, _policy(0), id="shorthand-0"),
        pytest.param(10, _policy(10), id="shorthand-10"),
        pytest.param(
            {
                "max_retries": 4,
                "initial_delay": 5,
                "backoff": 1.5,
                "max_delay": 120,
                "jitter": False,
            },
            _policy(4, initial_delay=5, backoff=1.5, max_delay=120, jitter=False),
            id="full-dict",
        ),
        pytest.param({"max_retries": 2}, _policy(2), id="max-retries-only"),
        pytest.param(
            {"max_retries": 2, "initial_delay": 10, "jitter": False},
            _policy(2, initial_delay=10, jitter=False),
            id="partial-overrides",
        ),
        pytest.param(
            {"max_retries": 3, "initial_delay": 0.5},
            _policy(3, initial_delay=0.5),
            id="initial-delay-half",
        ),
        pytest.param({"max_retries": 1, "backoff": 1}, _policy(1, backoff=1), id="backoff-1"),
        pytest.param(
            {"max_retries": 1, "backoff": 1.0},
            _policy(1, backoff=1.0),
            id="backoff-1-float",
        ),
        pytest.param(
            {"max_retries": 1, "backoff": 100},
            _policy(1, backoff=100),
            id="backoff-100",
        ),
        pytest.param(
            {"max_retries": 1, "initial_delay": "30s"},
            _policy(1, initial_delay=30.0),
            id="initial-delay-30s",
        ),
        pytest.param(
            {"max_retries": 1, "initial_delay": "1m"},
            _policy(1, initial_delay=60.0),
            id="initial-delay-1m",
        ),
        pytest.param(
            {"max_retries": 1, "initial_delay": "1.5s"},
            _policy(1, initial_delay=1.5),
            id="initial-delay-1-5s",
        ),
        pytest.param(
            {"max_retries": 1, "initial_delay": "1h"},
            _policy(1, initial_delay=3600.0),
            id="initial-delay-1h",
        ),
        pytest.param(
            {"max_retries": 1, "initial_delay": "1d"},
            _policy(1, initial_delay=86400.0),
            id="initial-delay-1d",
        ),
        pytest.param(
            {"max_retries": 1, "max_delay": "1h"},
            _policy(1, max_delay=3600.0),
            id="max-delay-1h",
        ),
        pytest.param(
            {"max_retries": 1, "initial_delay": 7200},
            _policy(1, initial_delay=7200),
            id="initial-delay-7200",
        ),
        pytest.param(
            {"max_retries": 1, "initial_delay": 30},
            _policy(1, initial_delay=30),
            id="initial-delay-30",
        ),
        pytest.param(
            {"max_retries": 1, "initial_delay": "30"},
            _policy(1, initial_delay=30.0),
            id="initial-delay-bare-string",
        ),
        pytest.param(
            {"max_retries": 2, "initial_delay": 30, "max_delay": 10},
            _policy(2, initial_delay=30, max_delay=10),
            id="max-delay-below-initial",
        ),
        pytest.param(
            {"max_retries": 2, "initial_delay": 120, "max_delay": 60},
            _policy(2, initial_delay=120, max_delay=60),
            id="max-delay-below-larger-initial",
        ),
        pytest.param(
            {"max_retries": 2, "max_delay": 10},
            _policy(2, max_delay=10),
            id="max-delay-only",
        ),
    ],
)
def test_retry_stored_on_the_job_definition(
    kind: str, concurrency: int, retry: Any, expected_retry: Dict[str, Any]
) -> None:
    """`retry` is stored on `execute.retry` as a normalized policy."""
    factory = _decorated_with_retry(kind, retry)
    assert factory.execute["retry"] == expected_retry

    job_def = _job_definition_of(factory, kind)
    assert job_def["execute"]["retry"] == expected_retry
    assert job_def["execute"]["concurrency"] == concurrency
    validate_job_definition(job_def, validate_dict=True, raise_on_error=True)

    manifest = make_manifest([job_def])
    buf = BytesIO()
    save_manifest(manifest, buf)
    buf.seek(0)
    loaded = load_manifest(buf)
    assert loaded["jobs"][0]["execute"]["retry"] == expected_retry


@pytest.mark.parametrize(
    "kind,expected_execute",
    [
        ("job", {"concurrency": 1}),
        ("pipeline", {"concurrency": 1}),
        ("agent", {"concurrency": 5}),
    ],
    ids=["job", "pipeline", "agent"],
)
def test_omitted_retry_is_absent(kind: str, expected_execute: Dict[str, Any]) -> None:
    """No `retry` argument leaves `execute.retry` unset."""
    assert _job_definition(kind, None)["execute"] == expected_execute


@pytest.mark.parametrize(
    "kind",
    ["job", "pipeline", "agent"],
    ids=["job", "pipeline", "agent"],
)
@pytest.mark.parametrize(
    "retry,match",
    [
        pytest.param(11, "max_retries must be an integer from 0 to 10.", id="above-10"),
        pytest.param(-1, "max_retries must be an integer from 0 to 10.", id="below-0"),
        pytest.param(True, "max_retries must be an integer from 0 to 10.", id="bool"),
        pytest.param(1.5, "max_retries must be an integer from 0 to 10.", id="float"),
        pytest.param(
            {"max_retries": True},
            "max_retries must be an integer from 0 to 10.",
            id="max-retries-bool",
        ),
        pytest.param(
            {"max_retries": 1.5},
            "max_retries must be an integer from 0 to 10.",
            id="max-retries-float",
        ),
        pytest.param(
            {"max_retries": "3.0"},
            "max_retries must be an integer from 0 to 10.",
            id="max-retries-decimal-string",
        ),
        pytest.param(
            {"max_retries": "-1"},
            "max_retries must be an integer from 0 to 10.",
            id="max-retries-negative-string",
        ),
        pytest.param(
            {"max_retries": "11"},
            "max_retries must be an integer from 0 to 10.",
            id="max-retries-above-string",
        ),
        pytest.param(
            {"max_retries": "3"},
            "max_retries must be an integer from 0 to 10.",
            id="max-retries-digit-string",
        ),
        pytest.param(
            "3",
            "retry must be an integer or a mapping with max_retries. Got '3'.",
            id="string",
        ),
        pytest.param(
            [],
            "retry must be an integer or a mapping with max_retries. Got [].",
            id="list",
        ),
        pytest.param(
            {},
            "retry requires max_retries, an integer from 0 to 10.",
            id="missing-max-retries",
        ),
        pytest.param(
            {"max_retries": 3, "extra": 1},
            "retry received unexpected fields: extra. Use max_retries, initial_delay, backoff,"
            " max_delay, jitter.",
            id="unexpected-field",
        ),
        pytest.param(
            {"max_retries": 1, "jitter": "yes"},
            "jitter must be a boolean.",
            id="jitter-yes",
        ),
        pytest.param(
            {"max_retries": 1, "jitter": "false"},
            "jitter must be a boolean.",
            id="jitter-false-string",
        ),
        pytest.param(
            {"max_retries": 1, "jitter": "TRUE"},
            "jitter must be a boolean.",
            id="jitter-true-string",
        ),
        pytest.param(
            {"max_retries": 1, "initial_delay": 0},
            "initial_delay must be greater than zero.",
            id="initial-delay-zero",
        ),
        pytest.param(
            {"max_retries": 1, "initial_delay": -5},
            "initial_delay must be greater than zero.",
            id="initial-delay-negative",
        ),
        pytest.param(
            {"max_retries": 1, "initial_delay": float("nan")},
            "initial_delay must be a finite number.",
            id="initial-delay-nan",
        ),
        pytest.param(
            {"max_retries": 1, "initial_delay": "0s"},
            "initial_delay must be greater than zero.",
            id="initial-delay-zero-period",
        ),
        pytest.param(
            {"max_retries": 1, "initial_delay": "-5"},
            "initial_delay must be greater than zero.",
            id="initial-delay-negative-string",
        ),
        pytest.param(
            {"max_retries": 1, "initial_delay": "later"},
            "initial_delay 'later' is not a period.",
            id="initial-delay-later",
        ),
        pytest.param(
            {"max_retries": 1, "initial_delay": "500ms"},
            "initial_delay '500ms' is not a period.",
            id="initial-delay-milliseconds",
        ),
        pytest.param(
            {"max_retries": 1, "initial_delay": True},
            "initial_delay True is not a period.",
            id="initial-delay-bool",
        ),
        pytest.param(
            {"max_retries": 1, "max_delay": float("inf")},
            "max_delay must be a finite number.",
            id="max-delay-inf",
        ),
        pytest.param(
            {"max_retries": 1, "max_delay": "inf"},
            "max_delay must be a finite number.",
            id="max-delay-inf-string",
        ),
        pytest.param(
            {"max_retries": 1, "backoff": 0.99},
            "backoff must be at least 1.",
            id="backoff-0-99",
        ),
        pytest.param(
            {"max_retries": 1, "backoff": 0.5},
            "backoff must be at least 1.",
            id="backoff-0-5",
        ),
        pytest.param(
            {"max_retries": 1, "backoff": 0}, "backoff must be at least 1.", id="backoff-0"
        ),
        pytest.param(
            {"max_retries": 1, "backoff": -1},
            "backoff must be at least 1.",
            id="backoff-negative",
        ),
        pytest.param(
            {"max_retries": 1, "backoff": "0.5"},
            "backoff '0.5' must be a number.",
            id="backoff-half-string",
        ),
        pytest.param(
            {"max_retries": 1, "backoff": "1.5"},
            "backoff '1.5' must be a number.",
            id="backoff-numeric-string",
        ),
        pytest.param(
            {"max_retries": 1, "backoff": 100.01},
            "backoff must be at most 100.",
            id="backoff-100-01",
        ),
        pytest.param(
            {"max_retries": 1, "backoff": 1000},
            "backoff must be at most 100.",
            id="backoff-1000",
        ),
        pytest.param(
            {"max_retries": 1, "backoff": "nope"},
            "backoff 'nope' must be a number.",
            id="backoff-nope",
        ),
        pytest.param(
            {"max_retries": 1, "backoff": True},
            "backoff True must be a number.",
            id="backoff-bool",
        ),
    ],
)
def test_retry_rejected(kind: str, retry: Any, match: str) -> None:
    """Invalid `retry` values fail at decoration on every job decorator."""
    with pytest.raises(ValueError, match=re.escape(match)):
        _decorated_with_retry(kind, retry)


def test_retry_argument_overrides_execute_retry() -> None:
    """The `retry` argument replaces a policy passed inside `execute`."""

    @job(
        execute={
            "retry": {
                "max_retries": 1,
                "initial_delay": 30,
                "backoff": 2.0,
                "max_delay": 3600,
                "jitter": True,
            }
        },
        retry=4,
    )
    def work() -> None:
        return None

    assert work.to_job_definition()["execute"]["retry"] == _policy(4)
    assert work.to_job_definition()["execute"]["concurrency"] == 1


def test_retry_inside_execute_is_normalized() -> None:
    """An int `retry` inside `execute` is stored as `max_retries`."""

    @job(execute={"retry": 2, "timeout": 10})  # type: ignore[call-overload]
    def work() -> None:
        return None

    job_def = work.to_job_definition()
    assert job_def["execute"]["retry"] == _policy(2)
    assert job_def["execute"]["timeout"] == {"timeout": 10.0}
    assert job_def["execute"]["concurrency"] == 1


@pytest.mark.parametrize(
    "retry,attempt,expected",
    [
        ({"max_retries": 3, "initial_delay": 30, "jitter": False}, 1, 30.0),
        ({"max_retries": 3, "initial_delay": 30, "backoff": 3, "jitter": False}, 3, 270.0),
        (
            {
                "max_retries": 3,
                "initial_delay": "10m",
                "backoff": 3,
                "max_delay": "1h",
                "jitter": False,
            },
            3,
            3600.0,
        ),
        ({"max_retries": 3, "initial_delay": 30}, 2, 45.0),
    ],
    ids=["first-retry", "backoff", "capped-at-max-delay", "jitter"],
)
def test_compute_retry_delay(retry: Dict[str, Any], attempt: int, expected: float) -> None:
    """The delay grows by `backoff` with each retry up to `max_delay`, jitter scales it."""
    draws: List[Any] = []

    def draw(low: float, high: float) -> float:
        draws.append((low, high))
        return 0.75

    spec = normalize_retry(retry)
    assert compute_retry_delay(spec, attempt, draw) == expected
    assert draws == ([(0.5, 1.0)] if spec["jitter"] else [])
