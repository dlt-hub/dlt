# mypy: disable-error-code="return-value, no-any-return"
from pathlib import Path
from typing import Any, Dict, List, Literal, Optional

import sqlglot
import sqlglot.expressions as sge
from pydantic import Field
from fastmcp.exceptions import ToolError

import dlt
from dlt.common.configuration.specs.pluggable_run_context import ProfilesRunContext
from dlt.common.runtime.run_context import active as active_run_context
from dlt.common.schema.schema import Schema
from dlt.common.typing import Annotated
from dlt._workspace.cli import formatters
from dlt._workspace.cli.dlthub.utils import fetch_profiles_list, fetch_workspace_info
from dlt._workspace.cli.utils import fetch_schema_export, list_local_pipelines
from dlt._workspace.access import RequiresAccess
from dlt._workspace.mcp.context import TProfileArgument, with_mcp_tool_telemetry

TResultFormat = Literal["markdown", "jsonl"]


def _attach(pipeline_name: str) -> dlt.Pipeline:
    """Attach to a pipeline by name."""
    return dlt.attach(pipeline_name)


def _get_unified_schema(pipeline: dlt.Pipeline) -> Schema:
    """Build a unified schema from all pipeline schemas."""
    schema_names = list(pipeline.schemas)
    if len(schema_names) <= 1:
        return pipeline.default_schema
    default = pipeline.default_schema
    others = [pipeline.schemas[n] for n in schema_names if n != default.name]
    return default.unify_schemas(others)


def _get_dataset(pipeline_name: str) -> dlt.Dataset:
    """Attach to a pipeline and return its dataset with unified schema."""
    pipeline = _attach(pipeline_name)
    return pipeline.dataset(schema=_get_unified_schema(pipeline))


MUTATING_STATEMENTS = (
    sge.Insert,
    sge.Update,
    sge.Delete,
    sge.Merge,
    sge.Drop,
    sge.Create,
    sge.Alter,
    sge.TruncateTable,
    sge.Copy,
    sge.Pragma,
    sge.Command,
    sge.Attach,
    sge.Set,
    sge.Use,
    sge.Into,
    sge.Lock,
)
"""Statements or clauses that mutate data/schema or acquire write locks."""

MUTATING_FUNCTION_SUFFIXES = ("_execute", "_attach")
"""Table functions that attach a database or run a statement on one: `postgres_execute`."""

DISALLOWED_FUNCTION_PREFIXES = ("read_", "query_to_xml", "table_to_xml")
"""External file readers and SQL-executing XML functions disallowed in read-only MCP queries."""

DISALLOWED_FUNCTIONS = frozenset(
    {
        "glob",
        "getenv",
        "duckdb_secrets",
        "set_config",
        "pg_read_file",
        "pg_read_binary_file",
        "pg_ls_dir",
        "pg_sleep",
        "pg_sleep_for",
        "pg_sleep_until",
        "pg_terminate_backend",
        "pg_cancel_backend",
        "lo_import",
        "lo_export",
    }
)
"""Side-effect, host-access, or admin functions disallowed in read-only MCP queries."""


def _ensure_read_only(sql_query: str, dialect: Optional[str]) -> None:
    """Refuses anything but one read-only query. Raises `ToolError` with what was refused."""
    try:
        statements = sqlglot.parse(sql_query, dialect=dialect)
    except sqlglot.errors.ParseError as e:
        raise ToolError(f"Query cannot be parsed as {dialect or 'SQL'}: {e}") from e
    if len(statements) != 1 or statements[0] is None:
        raise ToolError("Only a single read-only SELECT statement is allowed")
    root = statements[0]
    for node in root.walk():
        if isinstance(node, MUTATING_STATEMENTS):
            raise ToolError(
                "Only read-only SELECT statements are allowed."
                f" {type(node).__name__.upper()} modifies data or schema"
            )
        if isinstance(node, sge.Func):
            func_name = (
                node.name if isinstance(node, sge.Anonymous) else node.sql_name()
            ).lower()
            if (
                func_name.endswith(MUTATING_FUNCTION_SUFFIXES)
                or func_name.startswith(DISALLOWED_FUNCTION_PREFIXES)
                or func_name in DISALLOWED_FUNCTIONS
            ):
                raise ToolError(f"Function {func_name!r} is not allowed in a read-only query")
    if not isinstance(root, sge.Query):
        raise ToolError("Only read-only SELECT statements are allowed")


@with_mcp_tool_telemetry()
def list_pipelines(
    profile: TProfileArgument = None,
) -> Annotated[List[str], RequiresAccess(data=["read"])]:
    """List all dlt pipelines available in this workspace"""
    ctx = active_run_context()
    # in OSS context (no profiles), filter to pipelines created in this project
    project_dir = None if isinstance(ctx, ProfilesRunContext) else ctx.local_dir
    _, pipelines, _ = list_local_pipelines(sort_by_trace=False, run_dir=project_dir)
    return [p["name"] for p in pipelines]


@with_mcp_tool_telemetry()
def get_workspace_info(
    profile: TProfileArgument = None,
) -> Annotated[Dict[str, Any], RequiresAccess(local=["read"])]:
    """Get workspace info: name, directories, the active profile and config providers. With
    `profile`, the call runs with that profile as the active profile."""

    info = fetch_workspace_info()
    # prune bulky file-tracking data from toolkit entries
    for entry in info.get("installed_toolkits", {}).values():
        entry.pop("files", None)
    return info


@with_mcp_tool_telemetry()
def list_profiles() -> Annotated[List[Dict[str, Any]], RequiresAccess(local=["read"])]:
    """List all workspace profiles with location (local or remote), data access, environment
    (`env`), the other profiles of the environment (`also_in_env`) and status flags (`is_current`:
    active, `is_pinned`: recorded in `.dlt/profile-name`, `default`, `configured`: has settings
    files)."""
    return fetch_profiles_list()


@with_mcp_tool_telemetry()
def list_tables(
    pipeline_name: str,
    profile: TProfileArgument = None,
) -> Annotated[Dict[str, Any], RequiresAccess(data=["read"])]:
    """List all data tables for a pipeline."""
    pipeline = _attach(pipeline_name)
    schema = _get_unified_schema(pipeline)
    return {"tables": [table["name"] for table in schema.data_tables()]}


@with_mcp_tool_telemetry()
def get_table_schema(
    pipeline_name: str,
    table_name: str,
    profile: TProfileArgument = None,
) -> Annotated[Dict[str, Any], RequiresAccess(data=["read"])]:
    """Get table schema with column names, data types, and escaped sql_identifier fields."""
    try:
        dataset = _get_dataset(pipeline_name)
        schema = dataset.schema
        table_dict: Dict[str, Any] = schema.get_table(table_name)  # type: ignore[assignment]

        dialect = dataset.sql_client.capabilities.sqlglot_dialect or "duckdb"
        table_dict["sql_dialect"] = dialect

        table_dict["sql_identifier"] = dataset.sql_client.escape_column_name(
            schema.naming.normalize_tables_path(table_dict["name"])
        )

        for col_schema in table_dict["columns"].values():
            col_schema["sql_identifier"] = dataset.sql_client.escape_column_name(
                schema.naming.normalize_tables_path(col_schema["name"])
            )

        stored_schema = schema.to_dict(remove_defaults=True, bump_version=False)
        return stored_schema["tables"][table_name]
    except Exception as e:
        raise ToolError(
            "Tool `get_table_schema` failed. Verify `pipeline_name` and `table_name`. "
            "If the error persists, try starting a new conversation."
        ) from e


@with_mcp_tool_telemetry()
def get_table_create_sql(
    pipeline_name: str,
    table_name: str,
    profile: TProfileArgument = None,
) -> Annotated[str, RequiresAccess(data=["read"])]:
    """Get CREATE TABLE DDL for the table in the destination's SQL dialect."""
    from dlt.common.libs.sqlglot import to_sqlglot_type

    try:
        dataset = _get_dataset(pipeline_name)
        schema = dataset.schema
        table_dict = schema.get_table(table_name)
        dialect = dataset.sql_client.capabilities.sqlglot_dialect or "duckdb"

        col_defs: List[sge.ColumnDef] = []
        for col in table_dict["columns"].values():
            col_name = dataset.sql_client.escape_column_name(
                schema.naming.normalize_tables_path(col["name"]),
                quote=False,
            )
            sg_type = to_sqlglot_type(
                col["data_type"],
                precision=col.get("precision"),
                scale=col.get("scale"),
                timezone=col.get("timezone"),
                nullable=col.get("nullable", True),
            )
            col_def = sge.ColumnDef(
                this=sge.to_identifier(col_name, quoted=True),
                kind=sg_type,
            )
            col_desc = col.get("description")
            if col_desc:
                col_def.args["constraints"] = [
                    sge.ColumnConstraint(
                        kind=sge.CommentColumnConstraint(this=sge.Literal.string(col_desc))
                    )
                ]
            col_defs.append(col_def)

        table_id = dataset.sql_client.escape_column_name(
            schema.naming.normalize_tables_path(table_dict["name"]),
            quote=False,
        )
        create = sge.Create(
            this=sge.Schema(
                this=sge.to_identifier(table_id, quoted=True),
                expressions=col_defs,
            ),
            kind="TABLE",
        )
        table_desc = table_dict.get("description")
        if table_desc:
            create.args["properties"] = sge.Properties(
                expressions=[sge.SchemaCommentProperty(this=sge.Literal.string(table_desc))]
            )
        return create.sql(dialect=dialect, pretty=True)
    except Exception as e:
        raise ToolError(
            "Tool `get_table_create_sql` failed. Verify `pipeline_name` and `table_name`. "
            "If the error persists, try starting a new conversation."
        ) from e


@with_mcp_tool_telemetry()
def preview_table(
    pipeline_name: str,
    table_name: str,
    output_format: Annotated[
        TResultFormat,
        Field(description="Output format: 'markdown' or 'jsonl'"),
    ] = "markdown",
    profile: TProfileArgument = None,
) -> Annotated[str, RequiresAccess(data=["read"])]:
    """Get the first 10 rows from a table."""
    try:
        relation = _get_dataset(pipeline_name)[table_name].limit(10)
        columns = relation.columns
        rows = relation.fetchall()
        if output_format == "jsonl":
            return formatters.render_jsonl(columns, rows)
        return formatters.render_md_table(columns, rows)
    except Exception as e:
        raise ToolError(
            "Tool `preview_table` failed. Verify `pipeline_name` and `table_name`. "
            "If the error persists, try starting a new conversation."
        ) from e


@with_mcp_tool_telemetry()
def execute_sql_query(
    pipeline_name: str,
    sql_select_query: Annotated[
        str,
        Field(description="SQL SELECT query to execute (only SELECT is allowed)"),
    ],
    output_format: Annotated[
        TResultFormat,
        Field(description="Output format: 'markdown' or 'jsonl'"),
    ] = "markdown",
    profile: TProfileArgument = None,
) -> Annotated[str, RequiresAccess(data=["read"])]:
    """Execute a read-only SQL query against the pipeline's destination dataset."""
    dataset = _get_dataset(pipeline_name)
    _ensure_read_only(sql_select_query, dataset.sql_client.capabilities.sqlglot_dialect)
    relation = dataset(sql_select_query)
    columns = relation.columns
    rows = relation.fetchall()
    if output_format == "jsonl":
        return formatters.render_jsonl(columns, rows)
    return formatters.render_md_table(columns, rows)


@with_mcp_tool_telemetry()
def get_row_counts(
    pipeline_name: str,
    output_format: Annotated[
        TResultFormat,
        Field(description="Output format: 'markdown' or 'jsonl'"),
    ] = "markdown",
    profile: TProfileArgument = None,
) -> Annotated[str, RequiresAccess(data=["read"])]:
    """Get row counts for all data tables in a pipeline."""
    try:
        dataset = _get_dataset(pipeline_name)
        relation = dataset.row_counts()
        columns = relation.columns
        rows = relation.fetchall()
        if output_format == "jsonl":
            return formatters.render_jsonl(columns, rows)
        return formatters.render_md_table(columns, rows)
    except Exception as e:
        raise ToolError(
            "Tool `get_row_counts` failed. Verify `pipeline_name`. "
            "If the error persists, try starting a new conversation."
        ) from e


TMcpSchemaFormat = Literal["mermaid", "yaml", "dbml"]


@with_mcp_tool_telemetry()
def export_schema(
    pipeline_name: str,
    schema_name: Optional[str] = None,
    hide_columns: Annotated[
        bool,
        Field(description="Hide column details for better readability of large schemas"),
    ] = False,
    output_format: Annotated[
        TMcpSchemaFormat,
        Field(description="Output format: 'mermaid', 'yaml', or 'dbml'"),
    ] = "mermaid",
    save_to_file: Annotated[
        Optional[str],
        Field(
            description=(
                "Save the schema to this file path instead of returning it."
                " Use an absolute path (e.g. /home/user/schema.yaml)."
            )
        ),
    ] = None,
    profile: TProfileArgument = None,
) -> Annotated[str, RequiresAccess(data=["read"], local=["write"])]:
    """Export the pipeline schema as a diagram or structured dump."""
    try:
        pipeline = _attach(pipeline_name)
        schema = pipeline.schemas[schema_name] if schema_name else _get_unified_schema(pipeline)
        export = fetch_schema_export(schema, format_=output_format, hide_columns=hide_columns)
        if save_to_file:
            path = Path(save_to_file)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(export["content"], encoding="utf-8")
            return "Schema saved to %s" % path
        return export["content"]
    except Exception as e:
        raise ToolError(
            "Tool `export_schema` failed. Verify `pipeline_name`. "
            "If the error persists, try starting a new conversation."
        ) from e


@with_mcp_tool_telemetry()
def get_local_pipeline_state(
    pipeline_name: str,
    profile: TProfileArgument = None,
) -> Annotated[Dict[str, Any], RequiresAccess(data=["read"])]:
    """Get pipeline state: incremental cursors, resource state, and source state."""
    try:
        pipeline = _attach(pipeline_name)
        return pipeline.state
    except Exception as e:
        raise ToolError(
            "Tool `get_local_pipeline_state` failed. Verify `pipeline_name`. "
            "If the error persists, try starting a new conversation."
        ) from e


@with_mcp_tool_telemetry()
def pipeline_trace(
    pipeline_name: str,
    profile: TProfileArgument = None,
) -> Dict[str, Any]:
    """Get the trace of the last pipeline run: timing, step outcomes, and errors."""
    pipeline = _attach(pipeline_name)
    trace = pipeline.last_trace
    if trace is None:
        raise ToolError(
            f"No trace found for pipeline '{pipeline_name}'. "
            "The pipeline may not have been run yet."
        )
    return trace.asdict()


__tools__ = (
    list_pipelines,
    list_profiles,
    list_tables,
    get_table_schema,
    get_table_create_sql,
    preview_table,
    execute_sql_query,
    get_row_counts,
    export_schema,
    get_local_pipeline_state,
    # TODO: pipeline_trace returns raw trace.asdict() which is too large for MCP.
    #   Return a summary (timing, step outcomes, errors) like the CLI trace command does.
)
