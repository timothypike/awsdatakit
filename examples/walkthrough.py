"""End-to-end tour of awsdatakit. Runs entirely offline against moto (no AWS account needed).

    python examples/walkthrough.py
"""

import boto3
import pandas as pd
from moto import mock_aws

from awsdatakit import (
    EnvConfig,
    ObjectExistsError,
    SchemaMismatchError,
    assert_schema_matches,
    get_dataframe,
    list_keys,
    put_dataframe_partitioned,
    register_config,
    safe_put_object,
)
from awsdatakit import glue as dkglue


def step(title: str) -> None:
    print(f"\n=== {title} ===")


with mock_aws():
    step("1. Register two environments; callers only ever pass 'beta' or 'prod'")
    register_config(
        EnvConfig(name="beta", bucket="demo-beta", prefix="analytics", glue_database="demo"),
        EnvConfig(name="prod", bucket="demo-prod", prefix="analytics", glue_database="demo"),
    )
    for b in ("demo-beta", "demo-prod"):
        boto3.client("s3", region_name="us-east-1").create_bucket(Bucket=b)

    step("2. safe_put_object refuses to overwrite")
    print(safe_put_object("beta", "notes/hello.txt", "first"))
    try:
        safe_put_object("beta", "notes/hello.txt", "second")
    except ObjectExistsError as e:
        print("blocked:", e)

    step("3. Partitioned parquet write (Hive layout), all-or-nothing")
    df = pd.DataFrame({
        "order_id": [1, 2, 3], "customer": ["a", "b", "c"], "amount": [9.5, 3.0, 7.25],
        "dt": ["2024-05-01", "2024-05-01", "2024-05-02"],
    })
    put_dataframe_partitioned("beta", "orders", df, ["dt"])
    print(*list_keys("beta", "orders"), sep="\n")
    try:
        put_dataframe_partitioned("beta", "orders", df, ["dt"])
    except ObjectExistsError as e:
        print("blocked:", e)

    step("4. Register partitions in Glue, then compare schemas")
    g = boto3.client("glue", region_name="us-east-1")
    g.create_database(DatabaseInput={"Name": "demo"})
    g.create_table(DatabaseName="demo", TableInput={
        "Name": "orders",
        "StorageDescriptor": {
            "Columns": [{"Name": "order_id", "Type": "bigint"}, {"Name": "customer", "Type": "string"},
                        {"Name": "amount", "Type": "double"}],
            "Location": "s3://demo-beta/analytics/orders/"},
        "PartitionKeys": [{"Name": "dt", "Type": "string"}]})
    print("added:", dkglue.add_partitions("beta", "orders", [{"dt": "2024-05-01"}, {"dt": "2024-05-02"}]))
    print("added again:", dkglue.add_partitions("beta", "orders", [{"dt": "2024-05-01"}]))
    assert_schema_matches(dkglue.get_table_schema("beta", "orders"), df)
    print("DataFrame matches the Glue table")
    try:
        assert_schema_matches(dkglue.get_table_schema("beta", "orders"), df.assign(amount=df.amount.astype(str)))
    except SchemaMismatchError as e:
        print("caught drift:", e)

    step("5. Read back")
    print(get_dataframe("beta", "orders/dt=2024-05-01/part-0000.parquet"))
    print("prod untouched:", list(list_keys("prod")))
