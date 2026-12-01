"""Glue Data Catalog helpers."""

from __future__ import annotations

import time
from collections.abc import Iterable, Mapping
from typing import Any

from botocore.exceptions import ClientError

from .config import EnvConfig, get_env_config
from .exceptions import ConfigError, DataKitError, QueryTimeoutError
from .schema import Schema, normalize_schema
from .session import get_client


def _glue(cfg: EnvConfig, client: Any | None) -> Any:
    return client if client is not None else get_client(cfg, "glue")


def _db(cfg: EnvConfig, database: str | None) -> str:
    db = database or cfg.glue_database
    if not db:
        raise ConfigError(f"env '{cfg.name}': no glue_database configured and none passed")
    return db


def get_table(
    env: str | EnvConfig, table: str, *, database: str | None = None, client: Any | None = None
) -> dict[str, Any]:
    cfg = get_env_config(env)
    return _glue(cfg, client).get_table(DatabaseName=_db(cfg, database), Name=table)["Table"]  # type: ignore[no-any-return]


def get_table_schema(
    env: str | EnvConfig,
    table: str,
    *,
    database: str | None = None,
    include_partitions: bool = True,
    client: Any | None = None,
) -> Schema:
    t = get_table(env, table, database=database, client=client)
    cols = list(t["StorageDescriptor"]["Columns"])
    if include_partitions:
        cols += t.get("PartitionKeys", [])
    return normalize_schema({c["Name"]: c["Type"] for c in cols})


def list_partitions(
    env: str | EnvConfig, table: str, *, database: str | None = None, client: Any | None = None
) -> list[list[str]]:
    cfg = get_env_config(env)
    pages = _glue(cfg, client).get_paginator("get_partitions").paginate(
        DatabaseName=_db(cfg, database), TableName=table
    )
    return [p["Values"] for page in pages for p in page["Partitions"]]


def add_partitions(
    env: str | EnvConfig,
    table: str,
    partitions: Iterable[Mapping[str, str]],
    *,
    database: str | None = None,
    client: Any | None = None,
) -> int:
    """Register partitions idempotently. Existing ones are skipped. Returns number added.

    Each partition dict maps partition column -> value, in table column order. The S3 location
    is derived from the table location plus the Hive path.
    """
    cfg = get_env_config(env)
    glue = _glue(cfg, client)
    db = _db(cfg, database)
    t = get_table(cfg, table, database=db, client=glue)
    keys = [k["Name"] for k in t.get("PartitionKeys", [])]
    if not keys:
        raise DataKitError(f"table {db}.{table} is not partitioned")
    base = t["StorageDescriptor"]["Location"].rstrip("/")
    existing = {tuple(v) for v in list_partitions(cfg, table, database=db, client=glue)}

    entries = []
    for part in partitions:
        if list(part) != keys:
            raise DataKitError(f"partition columns {list(part)} != table keys {keys}")
        values = tuple(str(part[k]) for k in keys)
        if values in existing:
            continue
        existing.add(values)
        sd = dict(t["StorageDescriptor"])
        hive = "/".join(f"{k}={v}" for k, v in zip(keys, values, strict=True))
        sd["Location"] = f"{base}/{hive}"
        entries.append({"Values": list(values), "StorageDescriptor": sd})

    for i in range(0, len(entries), 100):  # API limit: 100 per call
        resp = glue.batch_create_partition(
            DatabaseName=db, TableName=table, PartitionInputList=entries[i : i + 100]
        )
        errors = [e for e in resp.get("Errors", [])
                  if e["ErrorDetail"]["ErrorCode"] != "AlreadyExistsException"]
        if errors:
            raise DataKitError(f"batch_create_partition failed: {errors[0]['ErrorDetail']}")
    return len(entries)


def run_crawler(
    env: str | EnvConfig, name: str, *, timeout: float = 900, poll: float = 5,
    client: Any | None = None,
) -> str:
    """Start a crawler (tolerating one already running) and wait until it is READY again."""
    cfg = get_env_config(env)
    glue = _glue(cfg, client)
    try:
        glue.start_crawler(Name=name)
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "CrawlerRunningException":
            raise
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        crawler = glue.get_crawler(Name=name)["Crawler"]
        if crawler["State"] == "READY":
            return str(crawler.get("LastCrawl", {}).get("Status", "UNKNOWN"))
        time.sleep(poll)
    raise QueryTimeoutError(f"crawler {name} still running after {timeout}s")
