"""Glue Data Catalog helpers."""

from __future__ import annotations

import math
import time
from collections.abc import Iterable, Mapping
from typing import Any

import pandas as pd
from botocore.exceptions import ClientError

from .config import EnvConfig, get_env_config
from .exceptions import ConfigError, DataKitError, InvalidKeyError, QueryTimeoutError
from .partitioning import partition_path
from .schema import Schema, normalize_schema
from .session import get_client

_BATCH = 100  # BatchCreatePartition accepts at most 100 partitions per call


def _is_null(value: object) -> bool:
    """None, NaN, pd.NA and NaT."""
    if value is None or value is pd.NA or value is pd.NaT:
        return True
    return isinstance(value, float) and math.isnan(value)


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
    partitions: Iterable[Mapping[str, object]],
    *,
    database: str | None = None,
    client: Any | None = None,
) -> int:
    """Register partitions idempotently and return how many were newly created.

    Each partition dict maps partition column to value, in the table's partition column order.
    The S3 location is the table location plus the Hive path, and values are checked the same
    way as :func:`awsdatakit.partitioning.partition_path`. Null values are rejected rather than
    registered as the text ``"None"``. Every requested partition is sent, and Glue's "already
    exists" answer counts as success, so the catalog is never listed and the cost does not grow
    with the table's size.
    """
    cfg = get_env_config(env)
    glue = _glue(cfg, client)
    db = _db(cfg, database)
    t = get_table(cfg, table, database=db, client=glue)
    keys = [k["Name"] for k in t.get("PartitionKeys", [])]
    if not keys:
        raise DataKitError(f"table {db}.{table} is not partitioned")
    base = t["StorageDescriptor"]["Location"].rstrip("/")

    entries: list[dict[str, Any]] = []
    seen: set[tuple[str, ...]] = set()
    for part in partitions:
        if list(part) != keys:
            raise DataKitError(f"partition columns {list(part)} != table keys {keys}")
        nulls = [k for k in keys if _is_null(part[k])]
        if nulls:
            raise InvalidKeyError(f"null partition value for {nulls} in {dict(part)}")
        values = tuple(str(part[k]) for k in keys)
        if values in seen:
            continue
        seen.add(values)
        sd = dict(t["StorageDescriptor"])
        sd["Location"] = f"{base}/{partition_path(list(zip(keys, values, strict=True)))}"
        entries.append({"Values": list(values), "StorageDescriptor": sd})

    created = 0
    for i in range(0, len(entries), _BATCH):
        batch = entries[i : i + _BATCH]
        resp = glue.batch_create_partition(
            DatabaseName=db, TableName=table, PartitionInputList=batch
        )
        errors = resp.get("Errors", [])
        failed = [e for e in errors if e["ErrorDetail"]["ErrorCode"] != "AlreadyExistsException"]
        if failed:
            raise DataKitError(f"batch_create_partition failed: {failed[0]['ErrorDetail']}")
        created += len(batch) - len(errors)
    return created


def run_crawler(
    env: str | EnvConfig,
    name: str,
    *,
    timeout: float = 900,
    poll: float = 5,
    client: Any | None = None,
) -> str:
    """Run a crawl that starts after this call, wait for it, and return its status.

    A crawl that is already running may have started before the caller's data landed, so it is
    allowed to finish first and then a new crawl is started. If another client starts a crawl in
    the gap, that crawl also started after this call and is waited for instead. Completion is
    detected by a new ``LastCrawl`` start time, so a crawler that still reports ``READY`` right
    after the start request is not mistaken for a finished one. The status is ``SUCCEEDED``,
    ``FAILED`` or ``CANCELLED``. ``timeout`` covers the whole wait.
    """
    cfg = get_env_config(env)
    glue = _glue(cfg, client)
    deadline = time.monotonic() + timeout

    def poll_until(done: Any) -> dict[str, Any]:
        while True:
            crawler: dict[str, Any] = glue.get_crawler(Name=name)["Crawler"]
            if done(crawler):
                return crawler
            if time.monotonic() + poll > deadline:
                raise QueryTimeoutError(f"crawler {name} did not finish within {timeout}s")
            time.sleep(poll)

    ready = poll_until(lambda c: c["State"] == "READY")
    previous = ready.get("LastCrawl", {}).get("StartTime")
    try:
        glue.start_crawler(Name=name)
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "CrawlerRunningException":
            raise
    finished = poll_until(
        lambda c: c["State"] == "READY"
        and c.get("LastCrawl", {}).get("StartTime") not in (None, previous)
    )
    return str(finished["LastCrawl"].get("Status", "UNKNOWN"))
