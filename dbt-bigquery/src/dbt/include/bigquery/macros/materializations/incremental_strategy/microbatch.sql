{% macro bq_validate_microbatch_config(config) %}
  {% if config.get("partition_by") is none %}
    {% set missing_partition_msg -%}
    The 'microbatch' strategy requires a `partition_by` config.
    {%- endset %}
    {% do exceptions.raise_compiler_error(missing_partition_msg) %}
  {% endif %}

  {% if config.get("partition_by").granularity != config.get('batch_size') %}
    {% set invalid_partition_by_granularity_msg -%}
    The 'microbatch' strategy requires a `partition_by` config with the same granularity as its configured `batch_size`.
    Got:
      `batch_size`: {{ config.get('batch_size') }}
      `partition_by.granularity`: {{ config.get("partition_by").granularity }}
    {%- endset %}
    {% do exceptions.raise_compiler_error(invalid_partition_by_granularity_msg) %}
  {% endif %}

  {% if config.get("external_query") is true %}
    {% set on_schema_change = config.get("on_schema_change", "ignore") %}
    {% if on_schema_change != "ignore" %}
      {% set external_query_schema_change_msg -%}
      The 'microbatch' strategy with `external_query: true` does not support `on_schema_change: {{ on_schema_change }}`.
      Set `on_schema_change: ignore` or remove the `on_schema_change` config when using `external_query: true`.
      {%- endset %}
      {% do exceptions.raise_compiler_error(external_query_schema_change_msg) %}
    {% endif %}
  {% endif %}
{% endmacro %}

{#
  Inline microbatch path for models that use EXTERNAL_QUERY() or other sources
  that cannot be materialized into a BigQuery temp table. Instead of creating a
  temp table and referencing it in the MERGE USING clause, the compiled model SQL
  is inlined directly. Dynamic partition detection (via querying the temp table)
  is replaced by deriving the partition predicate from the known batch window that
  dbt-core has already baked into the compiled SQL via event_time_filter.
#}
{% macro bq_microbatch_external_query_sql(target_relation, sql, partition_by, dest_columns) %}
  {%- set source_sql -%}
  (
    {% if partition_by.time_ingestion_partitioning -%}
      {{ wrap_with_time_ingestion_partitioning_sql(partition_by, sql, false) }}
    {%- else -%}
      {{ sql }}
    {%- endif %}
  )
  {%- endset -%}

  {% set predicate -%}
    {{ partition_by.render_wrapped(alias='DBT_INTERNAL_DEST') }} in unnest(dbt_partitions_for_replacement)
  {%- endset %}

  declare dbt_partitions_for_replacement array<{{ partition_by.data_type_for_partition() }}>;

  set (dbt_partitions_for_replacement) = (
    select as struct
      array_agg(distinct {{ partition_by.render_wrapped() }} IGNORE NULLS)
    from {{ source_sql }} as _dbt_external_source
  );

  {{ get_insert_overwrite_merge_sql(target_relation, source_sql, dest_columns, [predicate], include_sql_header=true) }}
{% endmacro %}

{% macro bq_generate_microbatch_build_sql(
      tmp_relation, target_relation, sql, unique_key, partition_by, partitions, dest_columns, tmp_relation_exists, copy_partitions
) %}
    {% if config.get("external_query") is true %}
      {% set build_sql = bq_microbatch_external_query_sql(
          target_relation, sql, partition_by, dest_columns
      ) %}
    {% else %}
      {% set build_sql = bq_insert_overwrite_sql(
          tmp_relation, target_relation, sql, unique_key, partition_by, partitions, dest_columns, tmp_relation_exists, copy_partitions
      ) %}
    {% endif %}

    {{ return(build_sql) }}
{% endmacro %}
