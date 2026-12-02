"""Example ingest Lambda for files dropped in an environment's ``incoming/`` folder.

Each CSV, JSON or Parquet file under ``<prefix>/incoming/`` is schema-checked and written to
``<prefix>/orders/dt=YYYY-MM-DD/`` as Parquet. Output names come from the source key, so a retried
or redelivered event rewrites the same files instead of adding duplicate rows.

Source files are treated as immutable: send a correction as a new file. Re-uploading different
data under the same key only replaces the days the new version contains, so days that dropped
out of it would keep the old rows.

Filter the S3 (or S3 to SQS) notification to the ``<prefix>/incoming/`` prefix. The handler also
skips anything outside that folder, so its own output can never trigger it again.

Package awsdatakit, pandas and pyarrow with the function, for example as a layer. The CDK stack
passes the backend names in as environment variables, so the same code runs unchanged in beta
and prod.
"""

import hashlib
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
        prefix=os.environ.get("DATAKIT_PREFIX", "analytics"),
        glue_database=os.environ["DATAKIT_GLUE_DATABASE"],
        athena_workgroup=os.environ["DATAKIT_ATHENA_WORKGROUP"],
    )
)

EXPECTED = {"order_id": "bigint", "customer": "string", "amount": "double", "dt": "string"}


def output_name(source_key: str) -> str:
    """The same source file always produces the same output file name."""
    return hashlib.sha256(source_key.encode()).hexdigest()[:16] + ".parquet"


@lambda_handler
def handler(event, context, cfg):
    log = get_logger()
    incoming = cfg.resolve_key("incoming/")
    written = []
    for bucket, key in extract_s3_records(event):
        if bucket != cfg.bucket or not key.startswith(incoming) or key.endswith("/"):
            log.warning("skipped", extra={"ctx": {"bucket": bucket, "key": key}})
            continue
        df = get_dataframe(cfg, cfg.strip_prefix(key))
        assert_schema_matches(EXPECTED, df)
        written += put_dataframe_partitioned(
            cfg, "orders", df, ["dt"], filename=output_name(key), overwrite=True
        )
        log.info("ingested", extra={"ctx": {"key": key, "files": len(written)}})
    return {"written": written}
