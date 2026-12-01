"""Example S3-triggered Lambda: validates schema, writes a partitioned copy, never overwrites.

Package awsdatakit with the function (layer or bundled). The CDK stack passes the backend
names in as environment variables, so the same code runs unchanged in beta and prod.
"""

import os

from awsdatakit import (
    EnvConfig,
    assert_schema_matches,
    get_dataframe,
    put_dataframe_partitioned,
    register_config,
)
from awsdatakit.lambda_utils import extract_s3_records, get_logger, lambda_handler

register_config(
    EnvConfig(
        name=os.environ["DATAKIT_ENV"],
        bucket=os.environ["DATAKIT_BUCKET"],
        prefix="analytics",
        glue_database=os.environ["DATAKIT_GLUE_DATABASE"],
        athena_workgroup=os.environ["DATAKIT_ATHENA_WORKGROUP"],
    )
)

EXPECTED = {"order_id": "bigint", "customer": "string", "amount": "double", "dt": "string"}


@lambda_handler
def handler(event, context, cfg):
    log = get_logger()
    written = []
    for _bucket, key in extract_s3_records(event):
        rel = cfg.strip_prefix(key)
        df = get_dataframe(cfg, rel)
        assert_schema_matches(EXPECTED, df)
        name = f"{context.aws_request_id}.parquet"
        written += put_dataframe_partitioned(cfg, "orders", df, ["dt"], filename=name)
        log.info("ingested", extra={"ctx": {"key": key, "files": len(written)}})
    return {"written": written}
