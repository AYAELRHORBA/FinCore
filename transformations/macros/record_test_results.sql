{#- Copies the outcome of every dbt test to audit.data_quality_results. -#}
{% macro record_test_results(results) %}
  {%- if execute and var('run_id') and target.type == 'databricks' -%}
    {%- set rows = [] -%}
    {%- for result in results if result.node.resource_type == 'test' -%}
      {%- set severity = result.node.config.severity | lower -%}
      {%- do rows.append(
        "('" ~ var('run_id') ~ "', 'dbt:" ~ result.node.name ~ "', '" ~ severity ~ "', '"
        ~ (result.failures if result.failures is not none else result.status) ~ "', '0', "
        ~ ('true' if result.status == 'pass' else 'false') ~ ", current_timestamp())"
      ) -%}
    {%- endfor -%}
    {%- if rows -%}
      merge into {{ var('catalog') }}.{{ var('audit_schema') }}.data_quality_results as t
      using (
        select * from values
          {{ rows | join(',\n          ') }}
        as v(run_id, rule_name, severity, observed_value, expected_value, passed, checked_at)
      ) as s
      on t.run_id = s.run_id and t.rule_name = s.rule_name
      when matched then update set *
      when not matched then insert *
    {%- endif -%}
  {%- endif -%}
{% endmacro %}
