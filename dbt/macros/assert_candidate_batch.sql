{% macro assert_candidate_batch() %}
  {% set expected = var('batch_id', '') %}
  {% if execute and expected %}
    {% set query = "select distinct batch_id from " ~ target.schema ~ ".publication_scope where batch_id is not null limit 2" %}
    {% set result = run_query(query) %}
    {% if result is none or result.rows | length != 1 or result.rows[0][0] != expected %}
      {% do exceptions.raise_compiler_error(
        "Candidate schema does not belong to batch " ~ expected
      ) %}
    {% endif %}
  {% endif %}
{% endmacro %}
