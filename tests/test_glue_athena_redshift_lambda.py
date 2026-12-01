import json

import boto3
import pytest

from awsdatakit import EnvConfig, QueryFailedError, register_config
from awsdatakit import glue as dkglue
from awsdatakit.exceptions import ConfigError, DataKitError
from awsdatakit.lambda_utils import extract_s3_records, lambda_handler
from awsdatakit.schema import assert_schema_matches


@pytest.fixture
def table(beta):
    g = boto3.client("glue", region_name="us-east-1")
    g.create_database(DatabaseInput={"Name": "dk_db"})
    g.create_table(DatabaseName="dk_db", TableInput={
        "Name": "events",
        "StorageDescriptor": {
            "Columns": [{"Name": "id", "Type": "bigint"}, {"Name": "name", "Type": "string"}],
            "Location": "s3://dk-beta/team/beta/events/",
        },
        "PartitionKeys": [{"Name": "dt", "Type": "string"}],
    })


def test_glue_schema_includes_partitions(table):
    s = dkglue.get_table_schema("beta", "events")
    assert s == {"id": "bigint", "name": "string", "dt": "string"}
    assert_schema_matches({"id": "bigint", "name": "string", "dt": "string"}, s)
    assert "dt" not in dkglue.get_table_schema("beta", "events", include_partitions=False)


def test_add_partitions_idempotent(table):
    parts = [{"dt": "2024-01-01"}, {"dt": "2024-01-02"}]
    assert dkglue.add_partitions("beta", "events", parts) == 2
    assert dkglue.add_partitions("beta", "events", parts) == 0
    assert sorted(dkglue.list_partitions("beta", "events")) == [["2024-01-01"], ["2024-01-02"]]


def test_add_partitions_wrong_columns(table):
    with pytest.raises(DataKitError):
        dkglue.add_partitions("beta", "events", [{"day": "x"}])


def test_missing_glue_database(aws):
    register_config(EnvConfig(name="nodb", bucket="b"))
    with pytest.raises(ConfigError):
        dkglue.get_table("nodb", "t")


def test_athena_start_query_uses_env_workgroup_output_and_database(beta):
    from unittest.mock import MagicMock

    from awsdatakit import athena

    c = MagicMock()
    c.start_query_execution.return_value = {"QueryExecutionId": "q1"}
    assert athena.start_query("beta", "select ?", params=[5], client=c) == "q1"
    kw = c.start_query_execution.call_args.kwargs
    assert kw["WorkGroup"] == "primary"
    assert kw["ResultConfiguration"]["OutputLocation"] == "s3://dk-beta/team/beta/_athena_results/"
    assert kw["QueryExecutionContext"] == {"Database": "dk_db"}
    assert kw["ExecutionParameters"] == ["5"]


def test_athena_params_become_sql_literals():
    from datetime import date, datetime

    from awsdatakit.athena import to_athena_literal

    assert to_athena_literal("2024-05-01") == "'2024-05-01'"  # not the number 2018
    assert to_athena_literal("O'Brien") == "'O''Brien'"
    assert to_athena_literal("x' OR '1'='1") == "'x'' OR ''1''=''1'"
    assert to_athena_literal(5) == "5" and to_athena_literal(2.5) == "2.5"
    assert to_athena_literal(True) == "true" and to_athena_literal(None) == "NULL"
    assert to_athena_literal(date(2024, 5, 1)) == "DATE '2024-05-01'"
    assert to_athena_literal(datetime(2024, 5, 1, 7, 30)) == "TIMESTAMP '2024-05-01 07:30:00'"


def test_athena_failure_raises():
    from unittest.mock import MagicMock

    from awsdatakit import athena

    cfg = EnvConfig(name="m", bucket="b")
    c = MagicMock()
    c.get_query_execution.return_value = {
        "QueryExecution": {"Status": {"State": "FAILED", "StateChangeReason": "bad sql"}}}
    with pytest.raises(QueryFailedError, match="bad sql"):
        athena.wait_for_query(cfg, "q1", client=c)


def test_athena_fetch_skips_header_row():
    from unittest.mock import MagicMock

    from awsdatakit import athena

    cfg = EnvConfig(name="m", bucket="b")
    c = MagicMock()
    c.get_paginator.return_value.paginate.return_value = [{"ResultSet": {
        "ResultSetMetadata": {"ColumnInfo": [{"Name": "a"}, {"Name": "b"}]},
        "Rows": [{"Data": [{"VarCharValue": "a"}, {"VarCharValue": "b"}]},
                 {"Data": [{"VarCharValue": "1"}, {}]}]}}]
    df = athena.fetch_results(cfg, "q", client=c)
    assert df.to_dict("records") == [{"a": "1", "b": None}]


def test_redshift_target_selection():
    from awsdatakit.redshift import _target

    cfg = EnvConfig(name="r", bucket="b", redshift_workgroup="wg", redshift_database="db",
                    redshift_secret_arn="arn:x")
    assert _target(cfg) == {"Database": "db", "WorkgroupName": "wg", "SecretArn": "arn:x"}
    with pytest.raises(ConfigError):
        _target(EnvConfig(name="r", bucket="b", redshift_database="db"))


def test_redshift_run_statement_with_stub():
    from unittest.mock import MagicMock

    from awsdatakit import redshift

    cfg = EnvConfig(name="r", bucket="b", redshift_cluster_id="c", redshift_database="db",
                    redshift_db_user="u")
    c = MagicMock()
    c.execute_statement.return_value = {"Id": "s1"}
    c.describe_statement.return_value = {"Status": "FINISHED", "HasResultSet": True}
    c.get_paginator.return_value.paginate.return_value = [{
        "ColumnMetadata": [{"name": "n"}, {"name": "m"}],
        "Records": [[{"longValue": 5}, {"isNull": True}]]}]
    df = redshift.run_statement(cfg, "select :x", params={"x": 1}, client=c)
    assert df.to_dict("records") == [{"n": 5, "m": None}]
    assert c.execute_statement.call_args.kwargs["Parameters"] == [{"name": "x", "value": "1"}]


def test_lambda_handler_resolves_env_and_logs(beta, monkeypatch):
    monkeypatch.setenv("DATAKIT_ENV", "beta")

    @lambda_handler
    def h(event, context, cfg):
        return {"bucket": cfg.bucket}

    assert h({}, None) == {"bucket": "dk-beta"}


def test_lambda_handler_requires_env(beta, monkeypatch):
    monkeypatch.delenv("DATAKIT_ENV", raising=False)

    @lambda_handler
    def h(event, context, cfg):
        return 1

    with pytest.raises(ConfigError):
        h({}, None)


def test_lambda_http_maps_errors(beta, monkeypatch):
    monkeypatch.setenv("DATAKIT_ENV", "beta")

    @lambda_handler(http=True)
    def h(event, context, cfg):
        if event.get("kind") == "dk":
            raise DataKitError("bad input")
        raise RuntimeError("secret detail")

    assert h({"kind": "dk"}, None)["statusCode"] == 400
    r = h({}, None)
    assert r["statusCode"] == 500 and "secret" not in r["body"]


def test_extract_s3_records_unwraps_sqs_sns():
    s3evt = {"Records": [{"s3": {"bucket": {"name": "b"}, "object": {"key": "a+b%2Fc.csv"}}}]}
    assert extract_s3_records(s3evt) == [("b", "a b/c.csv")]
    sqs = {"Records": [{"body": json.dumps(s3evt)}]}
    assert extract_s3_records(sqs) == [("b", "a b/c.csv")]
    sns = {"Records": [{"body": json.dumps({"Message": json.dumps(s3evt)})}]}
    assert extract_s3_records(sns) == [("b", "a b/c.csv")]


def test_account_guard(aws):
    from awsdatakit import EnvironmentMismatchError, get_client

    register_config(EnvConfig(name="guarded", bucket="b", account_id="111111111111"))
    with pytest.raises(EnvironmentMismatchError):
        get_client("guarded", "s3")
    register_config(EnvConfig(name="ok", bucket="b", account_id="123456789012"))
    assert get_client("ok", "s3") is not None
