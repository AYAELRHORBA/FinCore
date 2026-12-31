{#- The evaluation time of the run. It is always explicit, so a run can be reproduced. -#}
{% macro as_of() -%}
  {%- if execute and not var('as_of') -%}
    {{ exceptions.raise_compiler_error("The variable 'as_of' is required, e.g. 2026-01-06T00:00:00Z") }}
  {%- endif -%}
  timestamp'{{ var('as_of') }}'
{%- endmacro %}

{% macro money(expression) -%}
  cast({{ expression }} as decimal(18, 2))
{%- endmacro %}

{#- Tables that keep one slice per as_of: rerunning a run replaces only its own slice. -#}
{% macro one_slice_per_run() -%}
  {%- if target.type == 'databricks' -%}
    {{ return({
      'materialized': 'incremental',
      'incremental_strategy': 'replace_where',
      'incremental_predicates': "as_of = timestamp'" ~ var('as_of') ~ "'",
    }) }}
  {%- else -%}
    {{ return({
      'materialized': 'incremental',
      'incremental_strategy': 'insert_overwrite',
      'partition_by': ['as_of'],
    }) }}
  {%- endif -%}
{%- endmacro %}
