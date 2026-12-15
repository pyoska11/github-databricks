{% macro pending_hours_predicate() %}
    {% if not execute %}
        {{ return('false') }}
    {% endif %}
    {% set hours_query %}
        select source_hour
        from {{ source('github', 'ingestion_ledger') }}
        where source = 'opendigger'
          and status = 'complete'
          and not (checksum <=> published_checksum)
        order by source_hour
    {% endset %}
    {% set hours = run_query(hours_query).columns[0].values() %}
    {% if not hours %}
        {{ return('false') }}
    {% endif %}
    {% for hour in hours %}
        {% if not modules.re.fullmatch('[0-9]{4}-[0-9]{2}-[0-9]{2}-[0-9]{2}', hour) %}
            {{ exceptions.raise_compiler_error('Invalid archive hour in ingestion ledger') }}
        {% endif %}
    {% endfor %}
    {{ return("source_hour in ('" ~ hours | join("','") ~ "')") }}
{% endmacro %}

{% macro get_incremental_archive_replace_sql(args) %}
    {# dbt's model config is parsed before the ledger can be queried. Resolve the predicate
       in the strategy itself so the Delta write uses the same hours as the SQL model. #}
    {% do args.update({'incremental_predicates': [pending_hours_predicate()]}) %}
    {{ return(adapter.dispatch('get_incremental_replace_where_sql', 'dbt')(args)) }}
{% endmacro %}
