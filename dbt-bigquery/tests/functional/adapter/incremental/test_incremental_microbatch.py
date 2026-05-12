import os
import pytest
from unittest import mock

from dbt.tests.util import run_dbt_and_capture
from dbt.tests.adapter.incremental.test_incremental_microbatch import (
    BaseMicrobatch,
    patch_microbatch_end_time,
)

from tests.functional.adapter.incremental.incremental_strategy_fixtures import (
    microbatch_model_no_unique_id_sql,
    microbatch_input_sql,
    microbatch_model_no_partition_by_sql,
    microbatch_model_invalid_partition_by_sql,
    microbatch_model_no_unique_id_copy_partitions_sql,
    microbatch_input_event_time_date_sql,
    microbatch_input_event_time_datetime_sql,
    microbatch_model_external_query_sql,
    microbatch_model_external_query_invalid_schema_change_sql,
)


class TestBigQueryMicrobatch(BaseMicrobatch):
    @pytest.fixture(scope="class")
    def microbatch_model_sql(self) -> str:
        return microbatch_model_no_unique_id_sql


class TestBigQueryMicrobatchInputWithDate(TestBigQueryMicrobatch):
    @pytest.fixture(scope="class")
    def input_model_sql(self) -> str:
        return microbatch_input_event_time_date_sql

    @pytest.fixture(scope="class")
    def insert_two_rows_sql(self, project) -> str:
        test_schema_relation = project.adapter.Relation.create(
            database=project.database, schema=project.test_schema
        )
        return f"insert into {test_schema_relation}.input_model (id, event_time) values (4, DATE '2020-01-04'), (5, DATE '2020-01-05')"


class TestBigQueryMicrobatchInputWithDatetime(TestBigQueryMicrobatch):
    @pytest.fixture(scope="class")
    def input_model_sql(self) -> str:
        return microbatch_input_event_time_datetime_sql

    @pytest.fixture(scope="class")
    def insert_two_rows_sql(self, project) -> str:
        test_schema_relation = project.adapter.Relation.create(
            database=project.database, schema=project.test_schema
        )
        return f"insert into {test_schema_relation}.input_model (id, event_time) values (4, DATETIME '2020-01-04'), (5, DATETIME '2020-01-05')"


class TestBigQueryMicrobatchMissingPartitionBy:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "microbatch.sql": microbatch_model_no_partition_by_sql,
            "input_model.sql": microbatch_input_sql,
        }

    def test_execution_failure_no_partition_by(self, project):
        with patch_microbatch_end_time("2020-01-03 13:57:00"):
            _, stdout = run_dbt_and_capture(["run"], expect_pass=False)
        assert "The 'microbatch' strategy requires a `partition_by` config" in stdout


class TestBigQueryMicrobatchInvalidPartitionByGranularity:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "microbatch.sql": microbatch_model_invalid_partition_by_sql,
            "input_model.sql": microbatch_input_sql,
        }

    def test_execution_failure_no_partition_by(self, project):
        with patch_microbatch_end_time("2020-01-03 13:57:00"):
            _, stdout = run_dbt_and_capture(["run"], expect_pass=False)
        assert (
            "The 'microbatch' strategy requires a `partition_by` config with the same granularity as its configured `batch_size`"
            in stdout
        )


class TestBigQueryMicrobatchWithCopyPartitions(BaseMicrobatch):
    @pytest.fixture(scope="class")
    def microbatch_model_sql(self) -> str:
        return microbatch_model_no_unique_id_copy_partitions_sql


class TestBigQueryMicrobatchExternalQuery(BaseMicrobatch):
    """Microbatch with external_query=true inlines SQL directly in MERGE USING, skipping temp table creation."""

    @pytest.fixture(scope="class")
    def microbatch_model_sql(self) -> str:
        return microbatch_model_external_query_sql


class TestBigQueryMicrobatchExternalQueryInvalidSchemaChange:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "microbatch.sql": microbatch_model_external_query_invalid_schema_change_sql,
            "input_model.sql": microbatch_input_sql,
        }

    def test_execution_failure_on_schema_change(self, project):
        with patch_microbatch_end_time("2020-01-03 13:57:00"):
            _, stdout = run_dbt_and_capture(["run"], expect_pass=False)
        assert (
            "The 'microbatch' strategy with `external_query: true` does not support `on_schema_change`"
            in stdout
        )
