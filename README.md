# awsdatakit

[![ci](https://github.com/timothypike/awsdatakit/actions/workflows/ci.yml/badge.svg)](https://github.com/timothypike/awsdatakit/actions/workflows/ci.yml)

Environment-aware AWS data engineering utilities for Python 3.11+: S3, Glue, Athena, Redshift and
Lambda.

I wrote the original version of this toolkit as a shared utility package for a BI/data engineering
team, where it removed a lot of copy-pasted boto3 code. This is a from-scratch rewrite using only
public AWS APIs. It contains no employer code, names, or resources.

## The core idea

Every function takes an `env` (`"beta"`, `"prod"`) instead of a bucket name. The environment config
maps that name to the bucket, key prefix, Glue database, Athena workgroup, Redshift target and
(optionally) the AWS account it must run in. A caller cannot point a write at the wrong backend
by mistyping a bucket. When an environment lists its account, credentials for any other account
are rejected before a client is created.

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
| `session` | Cached boto3 sessions and clients, keyed by every setting that affects credentials or endpoints. Adaptive retries, optional assume-role with auto refresh, STS account check. |
| `s3` | `safe_put_object` (no overwrite unless asked, enforced by S3 `If-None-Match`, works without `s3:ListBucket`, and a SHA-256 checksum lets an SDK retry of its own upload count as success), get/put JSON, DataFrames, paginated `list_keys`, partitioned Parquet writes that check every target first and reject null partition values and values that collide on one path. |
| `partitioning` | Hive path builders and parsers. Rejects values that could add path segments. |
| `schema` | Normalize types across pandas, Glue and Athena names. `compare_schemas` reports missing, extra, mistyped and misordered columns. |
| `glue` | Table schema lookup, idempotent partition registration in batches of 100 that never lists the catalog, and a crawler run that lets a crawl already in progress finish, starts a new one, and returns that crawl's status. |
| `athena` | Run with the env's workgroup, database and result location. Exponential backoff, timeout that cancels the query, `?` parameters sent as quoted SQL literals (Athena would read an unquoted `2024-05-01` as 2018). Drops the header row only for SELECT results, and returns NULL as `None`. |
| `redshift` | Data API for serverless or provisioned. Bound `:name` parameters (nulls rejected, since the Data API has no null parameter), same run/wait/fetch shape as Athena, results kept exactly as returned (no float conversion of nullable integers). |
| `lambda_utils` | `@lambda_handler` resolves the env from `DATAKIT_ENV` and logs JSON with request id, env and duration. With `http=True` it returns API Gateway responses: 400 for bad keys, 422 for schema drift, 409 for existing objects, and a generic 500 for everything else, so bucket names, account IDs and SQL errors stay in the logs. `extract_s3_records` returns object-created events delivered directly or through SNS, SQS, or both. |

## Design decisions

* **No overwrite by default.** A HEAD check gives a clear error. The `If-None-Match: *` header on the
  PUT closes the race between the check and the write, and still enforces the rule when the caller
  isn't allowed to HEAD the key.
* **Partitioned writes are all-or-nothing on the pre-check.** If any target partition file exists,
  nothing is written. A failure partway through the writes themselves can still leave a partial set,
  and the pre-check needs permission to HEAD the targets.
* **Relative keys only.** The env prefix is added by the library, so code runs unchanged across envs.
* **Athena returns strings.** That is the API's wire format. Cast after fetching, or compare with
  `compare_schemas`.
* **Dependency injection.** Every AWS-calling function accepts `client=` for stubbing.

## Example ingest Lambda

[`examples/lambda_ingest/handler.py`](examples/lambda_ingest/handler.py) reads files dropped in the
environment's `incoming/` folder, checks their schema, and writes Parquet partitioned by day. Output
names come from the source key, so a retried or redelivered event replaces the same files instead of
adding duplicate rows. It skips anything outside `incoming/`, so its own output can't trigger it.
Source files are treated as immutable: send a correction as a new file. It's tested end to end
against moto in `tests/test_example_handler.py`.

## Develop

```bash
git clone https://github.com/timothypike/awsdatakit && cd awsdatakit
python3 -m venv .venv && source .venv/bin/activate   # Python 3.11 or newer
pip install -e ".[dev]"
pytest -q && ruff check . && mypy src
python examples/walkthrough.py     # offline tour using moto
```

Tests use [moto](https://github.com/getmoto/moto) for S3, Glue and STS. moto can't execute SQL, and
botocore 1.44 moved Athena to the `rest-json` protocol, which moto 5.2 doesn't route yet. So Athena
and Redshift are tested with mock clients that assert the requests the library sends and how it
reads the responses. CI runs on Python 3.11 with pandas 2 and 3, and on Python 3.14.

## Infrastructure (AWS CDK, Python)

`infra/` deploys, per environment: a versioned, encrypted, private S3 bucket (old object versions
expire after 30 days), a Glue database, an Athena workgroup with a scan cutoff, and the example
ingest Lambda, pinned to its environment through `DATAKIT_ENV`, with 30-day log retention. The
Lambda can read only `analytics/incoming/*` and write only `analytics/orders/*`, with no delete
permission.

The Lambda asset contains only `examples/lambda_ingest/handler.py`. Before the function can run it
needs a layer that provides awsdatakit, pandas and pyarrow, and an S3 or SQS trigger filtered to
`analytics/incoming/`. Neither is part of the stack yet.

```bash
cd infra && python -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt
npx aws-cdk synth -c beta_account=<id> -c prod_account=<id>
```

## License

MIT
