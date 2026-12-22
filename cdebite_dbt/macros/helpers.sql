{% macro clean_text(col) -%}
nullif(trim(cast({{ col }} as varchar(1024))), '')
{%- endmacro %}

{% macro clean_phone(col) -%}
nullif(replace(replace(replace(replace(replace(trim(cast({{ col }} as varchar(64))), ' ', ''), '-', ''), '(', ''), ')', ''), '.', ''), '')
{%- endmacro %}

{# Sheets arrive as text: return NULL instead of failing the run when a value does not parse. #}
{% macro safe_numeric(col) -%}
case when trim({{ col }}) ~ '^-?[0-9]+([.][0-9]+)?$' then cast(trim({{ col }}) as numeric(12,2)) end
{%- endmacro %}

{% macro safe_date(col) -%}
case when trim({{ col }}) ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$' then cast(trim({{ col }}) as date) end
{%- endmacro %}

{% macro safe_timestamp(col) -%}
case when trim({{ col }}) ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}[ T][0-9]{2}:[0-9]{2}(:[0-9]{2})?$'
     then cast(replace(trim({{ col }}), 'T', ' ') as timestamp) end
{%- endmacro %}

{% macro sql_list(values) -%}
{%- for v in values -%}'{{ v }}'{{ ", " if not loop.last }}{%- endfor -%}
{%- endmacro %}

{% macro minutes_between(a, b) -%}
case when {{ b }} >= {{ a }} then {{ dbt.datediff(a, b, 'second') }} / 60.0 end
{%- endmacro %}
