{# Absolute path of the lakehouse root. The Python CLI exports GITPULSE_LAKE_PATH. #}
{% macro lake_path() -%}
  {{- env_var('GITPULSE_LAKE_PATH', '../lake') | replace('\\', '/') -}}
{%- endmacro %}

{# Use the schema name as-is (staging, marts, ...) instead of prefixing it with the target schema. #}
{% macro generate_schema_name(custom_schema_name, node) -%}
  {%- if custom_schema_name is none -%}{{ target.schema }}{%- else -%}{{ custom_schema_name | trim }}{%- endif -%}
{%- endmacro %}
