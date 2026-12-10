{# Схема = имя слоя (ods), без префикса целевой схемы dbt #}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ (custom_schema_name or target.schema) | trim }}
{%- endmacro %}
