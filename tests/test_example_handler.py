"""The example ingest Lambda, run against moto. The portfolio walkthrough shows this code."""

import importlib.util
from pathlib import Path
from types import SimpleNamespace

import boto3
import pytest

HANDLER = Path(__file__).parents[1] / "examples" / "lambda_ingest" / "handler.py"
BUCKET = "dk-ingest"
CSV_A = "order_id,customer,amount,dt\n1,a,9.5,2024-05-01\n2,b,3.25,2024-05-02\n"
CSV_B = "order_id,customer,amount,dt\n3,c,7.75,2024-05-01\n"


@pytest.fixture
def handler_module(aws, monkeypatch):
    monkeypatch.setenv("DATAKIT_ENV", "beta")
    monkeypatch.setenv("DATAKIT_BUCKET", BUCKET)
    monkeypatch.setenv("DATAKIT_GLUE_DATABASE", "dk_db")
    monkeypatch.setenv("DATAKIT_ATHENA_WORKGROUP", "primary")
    boto3.client("s3", region_name="us-east-1").create_bucket(Bucket=BUCKET)
    spec = importlib.util.spec_from_file_location("example_handler", HANDLER)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def s3_event(*keys, bucket=BUCKET):
    return {"Records": [{"s3": {"bucket": {"name": bucket}, "object": {"key": k}}} for k in keys]}


def ctx(request_id):
    return SimpleNamespace(aws_request_id=request_id)


def output_keys():
    s3 = boto3.client("s3", region_name="us-east-1")
    resp = s3.list_objects_v2(Bucket=BUCKET, Prefix="analytics/orders/")
    return sorted(o["Key"] for o in resp.get("Contents", []))


def test_two_files_one_event_then_redelivery(handler_module):
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.put_object(Bucket=BUCKET, Key="analytics/incoming/a.csv", Body=CSV_A)
    s3.put_object(Bucket=BUCKET, Key="analytics/incoming/b.csv", Body=CSV_B)
    event = s3_event("analytics/incoming/a.csv", "analytics/incoming/b.csv")

    first = handler_module.handler(event, ctx("req-1"))
    # a.csv covers two days and b.csv one; both write to 2024-05-01 without clashing
    assert len(first["written"]) == 3 and len(output_keys()) == 3

    again = handler_module.handler(event, ctx("req-2"))  # SQS redelivery has a new request id
    assert sorted(again["written"]) == sorted(first["written"])
    assert len(output_keys()) == 3  # replaced, not duplicated


def test_skips_everything_outside_incoming(handler_module):
    event = s3_event(
        "analytics/orders/dt=2024-05-01/x.parquet",  # its own output
        "incoming/a.csv",  # outside the environment prefix
        "analytics/incoming/",  # folder placeholder
    )
    event["Records"] += s3_event("analytics/incoming/a.csv", bucket="another-bucket")["Records"]
    assert handler_module.handler(event, ctx("req-3")) == {"written": []}
    assert output_keys() == []
