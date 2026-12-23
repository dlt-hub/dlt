"""Implements SupportsTracking"""
import contextlib
from typing import Any, Union, Dict, Optional, TYPE_CHECKING
import humanize

from dlt.common import logger
from dlt.common.pendulum import pendulum
from dlt.common.utils import digest128
from dlt.common.runtime.exec_info import github_info
from dlt.common.runtime.anon_tracker import track as dlthub_telemetry_track
from dlt.common.runtime.slack import send_slack_message
from dlt.common.pipeline import LoadInfo, ExtractInfo, SupportsPipelineTrace

from dlt.pipeline.typing import TPipelineStep
from dlt.pipeline.trace import PipelineTrace, PipelineStepTrace


def _add_sentry_tags(span: Any, pipeline: SupportsPipelineTrace) -> None:
    # sentry is optional and only enabled when RuntimeConfiguration.sentry_dsn is set
    set_fn = getattr(span, "set_tag", None) or getattr(span, "set_attribute", None)
    if set_fn is None:
        return
    set_fn("pipeline_name", pipeline.pipeline_name)
    if pipeline.destination:
        set_fn("destination", pipeline.destination.destination_name)
    if pipeline.dataset_name:
        set_fn("dataset_name", pipeline.dataset_name)


def slack_notify_load_success(incoming_hook: str, load_info: LoadInfo, trace: PipelineTrace) -> int:
    """Sends a markdown formatted success message and returns http status code from the Slack incoming hook"""
    try:
        author = github_info().get("github_user", "")
        if author:
            author = f":hard-hat:{author}'s "

        total_elapsed = pendulum.now().diff(trace.started_at)

        def _get_step_elapsed(step: PipelineStepTrace) -> str:
            if not step:
                return ""
            elapsed = step.finished_at - step.started_at
            return f"`{step.step.upper()}`: _{humanize.precisedelta(elapsed)}_ "

        load_step = trace.steps[-1]
        normalize_step = next((step for step in trace.steps if step.step == "normalize"), None)
        extract_step = next((step for step in trace.steps if step.step == "extract"), None)

        message = f"""The {author}pipeline *{load_info.pipeline.pipeline_name}* just loaded *{len(load_info.loads_ids)}* load package(s) to destination *{load_info.destination_type}* and into dataset *{load_info.dataset_name}*.
🚀 *{humanize.precisedelta(total_elapsed)}* of which {_get_step_elapsed(load_step)}{_get_step_elapsed(normalize_step)}{_get_step_elapsed(extract_step)}"""

        send_slack_message(incoming_hook, message)
        return 200
    except Exception as ex:
        logger.warning(f"Slack notification could not be sent: {str(ex)}")
        return -1


def on_start_trace(
    trace: PipelineTrace, step: TPipelineStep, pipeline: SupportsPipelineTrace
) -> None:
    if pipeline.run_context.runtime_config.sentry_dsn:
        import sentry_sdk

        scope = sentry_sdk.Scope.get_current_scope()
        if hasattr(scope, "start_transaction"):
            from sentry_sdk.tracing import Transaction

            transaction = scope.start_transaction(name=step, op=step)
            if isinstance(transaction, Transaction):
                _add_sentry_tags(transaction, pipeline)
                transaction.__enter__()
        else:
            span = sentry_sdk.start_span(name=step)
            _add_sentry_tags(span, pipeline)
            span.__enter__()


def on_start_trace_step(
    trace: PipelineTrace, step: TPipelineStep, pipeline: SupportsPipelineTrace
) -> None:
    if pipeline.run_context.runtime_config.sentry_dsn:
        import sentry_sdk

        scope = sentry_sdk.Scope.get_current_scope()
        if hasattr(scope, "start_transaction"):
            span = scope.start_span(description=step, op=step)
        else:
            span = sentry_sdk.start_span(name=step)
        _add_sentry_tags(span, pipeline)
        span.__enter__()


def _build_base_props(
    pipeline: SupportsPipelineTrace,
) -> Dict[str, Union[str, None]]:
    return {
        "destination_name": pipeline.destination.destination_name if pipeline.destination else None,
        "destination_type": pipeline.destination.destination_type if pipeline.destination else None,
        "pipeline_name_hash": digest128(pipeline.pipeline_name),
        "dataset_name_hash": digest128(pipeline.dataset_name) if pipeline.dataset_name else None,
        "default_schema_name_hash": (
            digest128(pipeline.default_schema_name) if pipeline.default_schema_name else None
        ),
    }


def on_first_dataset_access(
    pipeline: SupportsPipelineTrace,
    success: bool,
    schema_name: Optional[str] = None,
) -> None:
    """Track the first dataset access telemetry event for the given pipeline instance."""
    props = {
        "success": success,
        **_build_base_props(pipeline=pipeline),
        "requested_schema_name_hash": digest128(schema_name) if schema_name else None,
    }
    dlthub_telemetry_track("pipeline", "access_dataset", props)


def on_end_trace_step(
    trace: PipelineTrace,
    step: PipelineStepTrace,
    pipeline: SupportsPipelineTrace,
    step_info: Any,
    send_state: bool,
) -> None:
    if pipeline.run_context.runtime_config.sentry_dsn:
        from sentry_sdk import Scope

        span = Scope.get_current_scope().span
        if span is not None:
            span.__exit__(None, None, None)

    props = {
        "elapsed": (step.finished_at - trace.started_at).total_seconds(),
        "success": step.step_exception is None,
        **_build_base_props(pipeline=pipeline),
        "transaction_id": trace.transaction_id,
    }
    if trace.framework:
        props["framework"] = trace.framework["name"]
    if step.step == "extract" and step_info:
        assert isinstance(step_info, ExtractInfo)
        props["extract_data"] = step_info.extract_data_info
    if step.step == "load" and step_info:
        assert isinstance(step_info, LoadInfo)
        props["destination_fingerprint"] = step_info.destination_fingerprint
    dlthub_telemetry_track("pipeline", step.step, props)


def on_end_trace(trace: PipelineTrace, pipeline: SupportsPipelineTrace, send_state: bool) -> None:
    if pipeline.run_context.runtime_config.sentry_dsn:
        from sentry_sdk import Scope

        scope = Scope.get_current_scope()
        root = getattr(scope, "transaction", None) if hasattr(scope, "start_transaction") else scope.span
        if root is not None:
            root.__exit__(None, None, None)
