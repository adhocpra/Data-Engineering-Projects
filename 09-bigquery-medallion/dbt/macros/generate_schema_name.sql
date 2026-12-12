{% macro generate_schema_name(custom_schema_name, node) -%}
    {#-
      Use the custom schema name verbatim (staging / marts / snapshots)
      instead of dbt's default <target_schema>_<custom> prefixing, so the
      BigQuery datasets match the medallion layer names exactly.
    -#}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
