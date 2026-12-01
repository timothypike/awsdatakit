# awsdatakit

[![ci](https://github.com/timothypike/awsdatakit/actions/workflows/ci.yml/badge.svg)](https://github.com/timothypike/awsdatakit/actions/workflows/ci.yml)

Environment-aware AWS data engineering utilities for Python 3.11+: S3, Glue, Athena, Redshift and
Lambda.

I wrote the original version of this toolkit as a shared utility package for a BI/data engineering
team, where it removed a lot of copy-pasted boto3 code. This is a clean-room rewrite using only
public AWS APIs. It contains no employer code, names, or resources.

## The core idea

Every function takes an `env` (`"beta"`, `"prod"`) instead of a bucket name. The environment config
maps that name to the bucket, key prefix, Glue database, Athena workgroup, Redshift target and
(optionally) the AWS account it must run in. A caller cannot point a write at the wrong backend
by mistyping a bucket, and credentials for the wrong account are rejected before any client is
created.

```python
from awsdatakit import EnvConfig, register_config, safe_put_object

register_config(
    EnvConfig(name="beta", bucket="acme-data-beta", prefix="analytics",
              glue_database="acme_beta", account_id="111111111111"),
    EnvConfig(name="prod", bucket="acme-data-prod", prefix="analytics",
              glue_database="acme_prod", account_id="222222222222"),
)
safe_put_object("beta", "orders/2024-05-01.json", b"{}")   # s3://acme-data-beta/analytics/orders/...
safe_put_object("beta", "orders/2024-05-01.json", b"{}")   # raises ObjectExistsError
```

Config can also come from a JSON file named in `AWSDATAKIT_CONFIG` (`{"envs": {"beta": {...}}}`).

## Modules

| Module | What it does |
|---|---|
| `config` | `EnvConfig`, registry, JSON loading, key validation (rejects `..`, backslashes and empty keys; strips leading slashes). |
| `session` | Cached boto3 sessions and clients per env. Adaptive retries, optional assume-role with auto refresh, STS account check. |
| `s3` | `safe_put_object` (no overwrite unless asked, enforced by S3 `If-None-Match`), get/put JSON, DataFrames, paginated `list_keys`, all-or-nothing partitioned parquet writes. |
| `partitioning` | Hive path builders and parsers. Rejects values that could add path segments. |
| `schema` | Normalize types across pandas, Glue and Athena names. `compare_schemas` reports missing, extra, mistyped and misordered columns. |
| `glue` | Table schema lookup, idempotent partition registration in batches of 100, crawler run and wait. |
| `athena` | Run with the env's workgroup, database and result location. Exponential backoff, timeout that cancels the query, `?` parameters sent as quoted SQL literals (Athena would read an unquoted `2024-05-01` as 2018). |
| `redshift` | Data API for serverless or provisioned. Bound `:name` parameters, same run/wait/fetch shape as Athena. |
| `lambda_utils` | `@lambda_handler` resolves the env from `DATAKIT_ENV`, logs JSON with request id and duration, optional API Gateway responses. `extract_s3_records` unwraps S3, SQS and SNS events. |

## Design decisions

* **No overwrite by default.** A HEAD check gives a clear error. The `If-None-Match: *` header on the
  PUT closes the race between the check and the write.
* **Partitioned writes are all-or-nothing on the pre-check.** If any target partition file exists,
  nothing is written. A failure partway through the writes themselves can still leave a partial set.
* **Relative keys only.** The env prefix is added by the library, so code runs unchanged across envs.
* **Athena returns strings.** That is the API's wire format. Cast after fetching, or compare with
  `compare_schemas`.
* **Dependency injection.** Every AWS-calling function accepts `client=` for stubbing.

## Develop

```bash
git clone https://github.com/timothypike/awsdatakit && cd awsdatakit
python3 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
pytest -q && ruff check . && mypy src
python examples/walkthrough.py     # offline tour using moto
```

Tests use [moto](https://github.com/getmoto/moto) for S3, Glue and STS. botocore 1.44 moved Athena
to the `rest-json` protocol, and moto 5.2 still only routes the older JSON protocol, so Athena and
Redshift are tested with stubbed clients.

## Infrastructure (AWS CDK, Python)

`infra/` deploys, per environment: a versioned, encrypted, private S3 bucket, a Glue database, an
Athena workgroup with a scan cutoff, and an example ingest Lambda pinned to its environment through
`DATAKIT_ENV`.

The Lambda asset contains only `examples/lambda_ingest/handler.py`. Before the function can run it
needs a layer that provides awsdatakit, pandas and pyarrow, and an S3 or SQS trigger. Neither is
part of the stack yet.

```bash
cd infra && python -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt
npx aws-cdk synth -c beta_account=<id> -c prod_account=<id>
```

## License

MIT
