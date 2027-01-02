{% macro dlt_load_id() -%}
'{{ env_var("DBT_ENV_CUSTOM_ENV_DLT_LOAD_ID", run_started_at.timestamp() | string) }}'
{%- endmacro %}
