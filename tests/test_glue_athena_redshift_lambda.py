import json
from datetime import UTC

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



def test_athena_fetch_drops_header_only_for_select_and_keeps_nulls():
    from unittest.mock import MagicMock

    from awsdatakit import athena

    cfg = EnvConfig(name="m", bucket="b")
    c = MagicMock()
    c.get_paginator.return_value.paginate.return_value = [{"ResultSet": {
        "ResultSetMetadata": {"ColumnInfo": [{"Name": "a"}, {"Name": "b"}]},
        "Rows": [{"Data": [{"VarCharValue": "a"}, {"VarCharValue": "b"}]},
                 {"Data": [{"VarCharValue": "1"}, {}]},
                 {"Data": [{"VarCharValue": "2"}, {"VarCharValue": "x"}]}]}}]
    df = athena.fetch_results(cfg, "q", statement_type="DML", client=c)
    # NULL stays None even in a column with values (pandas 3 would otherwise use NaN)
    assert df.to_dict("records") == [{"a": "1", "b": None}, {"a": "2", "b": "x"}]
    c.get_query_execution.assert_not_called()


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



def test_lambda_handler_resolves_env(beta, monkeypatch):
    monkeypatch.setenv("DATAKIT_ENV", "beta")

    @lambda_handler
    def h(event, context, cfg):
        return {"bucket": cfg.bucket}

    assert h({}, None) == {"bucket": "dk-beta"}


def test_lambda_handler_logs_json_lines(beta, monkeypatch):
    import io
    from types import SimpleNamespace

    from awsdatakit.lambda_utils import get_logger

    monkeypatch.setenv("DATAKIT_ENV", "beta")

    @lambda_handler
    def h(event, context, cfg):
        if event.get("fail"):
            raise RuntimeError("boom")
        return 1

    buf = io.StringIO()
    stream_handler = get_logger().handlers[0]
    old = stream_handler.setStream(buf)
    try:
        h({}, SimpleNamespace(aws_request_id="r-1"))
        with pytest.raises(RuntimeError):
            h({"fail": True}, SimpleNamespace(aws_request_id="r-2"))
    finally:
        stream_handler.setStream(old)
    lines = [json.loads(line) for line in buf.getvalue().splitlines()]
    assert [x["msg"] for x in lines] == [
        "invocation started", "invocation finished", "invocation started", "invocation failed"]
    assert lines[1]["request_id"] == "r-1" and lines[1]["env"] == "beta"
    assert "duration_ms" in lines[1] and "duration_ms" in lines[3]
    assert lines[3]["level"] == "ERROR" and "RuntimeError: boom" in lines[3]["exc"]


def test_lambda_handler_requires_env(beta, monkeypatch):
    monkeypatch.delenv("DATAKIT_ENV", raising=False)

    @lambda_handler
    def h(event, context, cfg):
        return 1

    with pytest.raises(ConfigError):
        h({}, None)


def test_lambda_http_maps_errors_without_leaking_details(beta, monkeypatch):
    from awsdatakit import (
        EnvironmentMismatchError,
        InvalidKeyError,
        ObjectExistsError,
        QueryFailedError,
        SchemaMismatchError,
    )

    monkeypatch.setenv("DATAKIT_ENV", "beta")
    errors = {
        "key": InvalidKeyError("Key must not contain '..': '../x'"),
        "schema": SchemaMismatchError("missing columns: {'a': 'int'}"),
        "exists": ObjectExistsError("s3://dk-beta/team/beta/a.txt already exists"),
        "account": EnvironmentMismatchError("expects account 111111111111 but got 222222222222"),
        "query": QueryFailedError("Athena query q1 FAILED: TABLE_NOT_FOUND secret_table"),
        "other": RuntimeError("secret detail"),
    }

    @lambda_handler(http=True)
    def h(event, context, cfg):
        raise errors[event["kind"]]

    def call(kind):
        r = h({"kind": kind}, None)
        return r["statusCode"], json.loads(r["body"])["error"]

    assert call("key") == (400, "Key must not contain '..': '../x'")
    assert call("schema") == (422, "missing columns: {'a': 'int'}")
    assert call("exists") == (409, "object already exists")  # no bucket name in the response
    for kind in ("account", "query", "other"):
        assert call(kind) == (500, "internal error")


def test_extract_s3_records_direct_sns_and_test_event():
    s3evt = {"Records": [{"s3": {"bucket": {"name": "b"}, "object": {"key": "k.csv"}}}]}
    sns = {"Records": [{"EventSource": "aws:sns", "Sns": {"Message": json.dumps(s3evt)}}]}
    assert extract_s3_records(sns) == [("b", "k.csv")]
    test_event = {"Service": "Amazon S3", "Event": "s3:TestEvent", "Bucket": "b"}
    assert extract_s3_records({"Records": [{"body": json.dumps(test_event)}]}) == []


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



def test_add_partitions_never_lists_the_catalog(table):
    """Registration cost must not grow with table size: no GetPartitions call at all."""
    from unittest.mock import MagicMock

    glue = MagicMock(wraps=boto3.client("glue", region_name="us-east-1"))
    assert dkglue.add_partitions("beta", "events", [{"dt": "2024-01-01"}], client=glue) == 1
    # one new, one existing, one repeated in the input
    parts = [{"dt": "2024-01-02"}, {"dt": "2024-01-01"}, {"dt": "2024-01-02"}]
    assert dkglue.add_partitions("beta", "events", parts, client=glue) == 1
    called = {name for name, _args, _kwargs in glue.method_calls}
    assert called == {"get_table", "batch_create_partition"}
    sent = glue.batch_create_partition.call_args.kwargs["PartitionInputList"]
    assert [e["Values"] for e in sent] == [["2024-01-02"], ["2024-01-01"]]  # deduplicated
    assert sorted(dkglue.list_partitions("beta", "events")) == [["2024-01-01"], ["2024-01-02"]]



def test_add_partitions_location_and_unsafe_values(table):
    from awsdatakit import InvalidKeyError

    dkglue.add_partitions("beta", "events", [{"dt": "2024-01-01"}])
    g = boto3.client("glue", region_name="us-east-1")
    part = g.get_partition(DatabaseName="dk_db", TableName="events",
                           PartitionValues=["2024-01-01"])["Partition"]
    assert part["StorageDescriptor"]["Location"] == "s3://dk-beta/team/beta/events/dt=2024-01-01"
    for bad in ("a/b", "2024-01-02\n", None, float("nan")):
        with pytest.raises(InvalidKeyError):
            dkglue.add_partitions("beta", "events", [{"dt": bad}])
    assert dkglue.list_partitions("beta", "events") == [["2024-01-01"]]



def _crawler_client(states, start_error=None):
    from unittest.mock import MagicMock

    c = MagicMock()
    c.get_crawler.side_effect = [{"Crawler": s} for s in states]
    if start_error:
        from botocore.exceptions import ClientError

        c.start_crawler.side_effect = ClientError(
            {"Error": {"Code": start_error, "Message": start_error}}, "StartCrawler")
    return c


def test_run_crawler_waits_for_the_new_crawl():
    from datetime import datetime

    old, new = datetime(2024, 1, 1), datetime(2024, 1, 2)
    c = _crawler_client([
        {"State": "READY", "LastCrawl": {"StartTime": old, "Status": "FAILED"}},  # before start
        {"State": "READY", "LastCrawl": {"StartTime": old, "Status": "FAILED"}},  # not started yet
        {"State": "RUNNING", "LastCrawl": {"StartTime": old, "Status": "FAILED"}},
        {"State": "READY", "LastCrawl": {"StartTime": new, "Status": "SUCCEEDED"}},
    ])
    cfg = EnvConfig(name="m", bucket="b")
    assert dkglue.run_crawler(cfg, "cr", poll=0, client=c) == "SUCCEEDED"
    assert c.start_crawler.call_count == 1 and c.get_crawler.call_count == 4


def test_run_crawler_lets_a_running_crawl_finish_then_starts_its_own():
    """A crawl already running may predate the caller's data, so its status must not be returned."""
    from datetime import datetime
    from unittest.mock import call

    w, x, y = datetime(2024, 1, 1), datetime(2024, 1, 2), datetime(2024, 1, 3)
    c = _crawler_client([
        {"State": "RUNNING", "LastCrawl": {"StartTime": w, "Status": "SUCCEEDED"}},  # X running
        {"State": "READY", "LastCrawl": {"StartTime": x, "Status": "FAILED"}},  # X done
        {"State": "RUNNING", "LastCrawl": {"StartTime": x, "Status": "FAILED"}},  # Y running
        {"State": "READY", "LastCrawl": {"StartTime": y, "Status": "SUCCEEDED"}},  # Y done
    ])
    cfg = EnvConfig(name="m", bucket="b")
    assert dkglue.run_crawler(cfg, "cr", poll=0, client=c) == "SUCCEEDED"
    # start only after the running crawl finished (two get_crawler calls before it)
    assert c.mock_calls.index(call.start_crawler(Name="cr")) == 2


def test_run_crawler_waits_for_a_crawl_someone_else_started():
    from datetime import datetime

    x, z = datetime(2024, 1, 2), datetime(2024, 1, 3)
    c = _crawler_client([
        {"State": "READY", "LastCrawl": {"StartTime": x, "Status": "SUCCEEDED"}},
        {"State": "RUNNING", "LastCrawl": {"StartTime": x, "Status": "SUCCEEDED"}},
        {"State": "READY", "LastCrawl": {"StartTime": z, "Status": "CANCELLED"}},
    ], start_error="CrawlerRunningException")
    cfg = EnvConfig(name="m", bucket="b")
    assert dkglue.run_crawler(cfg, "cr", poll=0, client=c) == "CANCELLED"



def test_run_crawler_times_out_without_starting_over_a_running_crawl():
    from unittest.mock import MagicMock

    from awsdatakit import QueryTimeoutError

    c = MagicMock()
    c.get_crawler.return_value = {"Crawler": {"State": "RUNNING"}}
    with pytest.raises(QueryTimeoutError):
        dkglue.run_crawler(EnvConfig(name="m", bucket="b"), "cr", timeout=0, poll=0, client=c)
    c.start_crawler.assert_not_called()


def test_athena_fetch_keeps_first_row_when_there_is_no_header():
    """SHOW and DDL results don't repeat the column names, even when a value equals one."""
    from unittest.mock import MagicMock

    from awsdatakit import athena

    cfg = EnvConfig(name="m", bucket="b")
    c = MagicMock()
    c.get_query_execution.return_value = {"QueryExecution": {"StatementType": "UTILITY"}}
    c.get_paginator.return_value.paginate.return_value = [{"ResultSet": {
        "ResultSetMetadata": {"ColumnInfo": [{"Name": "tab_name"}]},
        "Rows": [{"Data": [{"VarCharValue": "tab_name"}]},
                 {"Data": [{"VarCharValue": "orders"}]}]}}]
    df = athena.fetch_results(cfg, "q", client=c)
    assert df["tab_name"].tolist() == ["tab_name", "orders"]


def test_redshift_rejects_null_parameters():
    from unittest.mock import MagicMock

    from awsdatakit import redshift

    cfg = EnvConfig(name="r", bucket="b", redshift_workgroup="wg", redshift_database="db")
    c = MagicMock()
    with pytest.raises(ValueError, match="cannot be null"):
        redshift.start_statement(cfg, "select :x", params={"x": None}, client=c)
    c.execute_statement.assert_not_called()


def test_athena_literals_for_dataframe_values_and_rejected_values():
    from datetime import datetime
    from decimal import Decimal

    import numpy as np

    from awsdatakit.athena import to_athena_literal

    assert to_athena_literal(np.int64(5)) == "5"  # a value taken from a DataFrame
    assert to_athena_literal(np.True_) == "true"
    assert to_athena_literal(np.float64(2.5)) == "2.5"
    assert to_athena_literal(Decimal("10.25")) == "10.25"
    for bad in (float("nan"), float("inf"), np.float64("-inf"), Decimal("NaN"),
                datetime(2024, 5, 1, tzinfo=UTC)):
        with pytest.raises(ValueError):
            to_athena_literal(bad)


def test_athena_timeout_stops_the_query():
    from unittest.mock import MagicMock

    from awsdatakit import QueryTimeoutError, athena

    c = MagicMock()
    c.get_query_execution.return_value = {"QueryExecution": {"Status": {"State": "RUNNING"}}}
    with pytest.raises(QueryTimeoutError):
        athena.wait_for_query(EnvConfig(name="m", bucket="b"), "q1", timeout=0, client=c)
    c.stop_query_execution.assert_called_once_with(QueryExecutionId="q1")


def test_redshift_timeout_cancels_and_big_ints_survive_nulls():
    from unittest.mock import MagicMock

    from awsdatakit import QueryTimeoutError, redshift

    cfg = EnvConfig(name="r", bucket="b", redshift_workgroup="wg", redshift_database="db")
    c = MagicMock()
    c.describe_statement.return_value = {"Status": "STARTED"}
    with pytest.raises(QueryTimeoutError):
        redshift.wait_for_statement(cfg, "s1", timeout=0, client=c)
    c.cancel_statement.assert_called_once_with(Id="s1")

    big = 2**53 + 1  # not representable as a float
    c.get_paginator.return_value.paginate.return_value = [{
        "ColumnMetadata": [{"name": "id"}],
        "Records": [[{"longValue": big}], [{"isNull": True}]]}]
    assert redshift.fetch_results(cfg, "s1", client=c)["id"].tolist() == [big, None]


def test_lambda_http_turns_setup_and_serialization_errors_into_500(beta, monkeypatch):
    @lambda_handler(http=True)
    def h(event, context, cfg):
        return {"value": event["value"]}

    monkeypatch.delenv("DATAKIT_ENV", raising=False)
    assert h({"value": 1}, None)["statusCode"] == 500  # missing env: response, not a crash
    monkeypatch.setenv("DATAKIT_ENV", "no-such-env")
    assert h({"value": 1}, None)["statusCode"] == 500
    monkeypatch.setenv("DATAKIT_ENV", "beta")
    assert h({"value": 1}, None)["statusCode"] == 200

    class Unserializable:  # json.dumps(default=str) calls str(), which fails here
        def __str__(self):
            raise TypeError("cannot render")

    @lambda_handler(http=True)
    def bad(event, context, cfg):
        return {"value": Unserializable()}

    assert bad({}, None) == {
        "statusCode": 500, "headers": {"Content-Type": "application/json"},
        "body": json.dumps({"error": "internal error"})}


def test_extract_s3_records_skips_deletes_and_other_events():
    created = {"eventName": "ObjectCreated:Put",
               "s3": {"bucket": {"name": "b"}, "object": {"key": "new.csv"}}}
    removed = {"eventName": "ObjectRemoved:Delete",
               "s3": {"bucket": {"name": "b"}, "object": {"key": "gone.csv"}}}
    tagged = {"eventName": "ObjectTagging:Put",
              "s3": {"bucket": {"name": "b"}, "object": {"key": "tagged.csv"}}}
    assert extract_s3_records({"Records": [created, removed, tagged]}) == [("b", "new.csv")]
