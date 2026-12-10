{# Число из JSONB только если там действительно число; иначе NULL (а не ошибка приведения) #}
{% macro json_num(expr) -%}
    (case when jsonb_typeof({{ expr }}) = 'number' then ({{ expr }} #>> '{}')::numeric end)
{%- endmacro %}

{# Текст из JSONB: пробелы по краям убираются, пустая строка → NULL #}
{% macro json_text(expr) -%}
    nullif(btrim({{ expr }} #>> '{}'), '')
{%- endmacro %}

{% macro require_batch_id() -%}
    {%- if execute and var('batch_id') is none -%}
        {{ exceptions.raise_compiler_error("var 'batch_id' is required: dbt build --vars \"{batch_id: '<snapshot>:<date>'}\"") }}
    {%- endif -%}
    '{{ var("batch_id") }}'
{%- endmacro %}
