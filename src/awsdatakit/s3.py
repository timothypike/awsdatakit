"""S3 helpers that are env-aware and refuse to overwrite by default."""

from __future__ import annotations

import io
import json
from collections.abc import Iterator, Mapping
from typing import Any

import pandas as pd
from botocore.exceptions import ClientError

from .config import EnvConfig, get_env_config
from .exceptions import ObjectExistsError
from .partitioning import partitioned_key
from .session import get_client

_PRECONDITION_CODES = {"PreconditionFailed", "ConditionalRequestConflict", "412"}


def _client(cfg: EnvConfig, client: Any | None) -> Any:
    return client if client is not None else get_client(cfg, "s3")


def object_exists(env: str | EnvConfig, key: str, *, client: Any | None = None) -> bool:
    cfg = get_env_config(env)
    try:
        _client(cfg, client).head_object(Bucket=cfg.bucket, Key=cfg.resolve_key(key))
        return True
    except ClientError as exc:
        if exc.response["Error"]["Code"] in {"404", "NoSuchKey", "NotFound"}:
            return False
        raise


def safe_put_object(
    env: str | EnvConfig,
    key: str,
    body: bytes | str,
    *,
    overwrite: bool = False,
    content_type: str | None = None,
    metadata: Mapping[str, str] | None = None,
    client: Any | None = None,
) -> str:
    """Write ``body`` to ``key`` under the env's bucket and prefix.

    By default the write fails with :class:`ObjectExistsError` if the key exists. The check is
    enforced by S3 itself (``If-None-Match: *``), so two concurrent writers cannot both succeed.
    A HEAD pre-check gives a clear error early and covers backends without conditional writes.

    Returns the ``s3://`` URI written.
    """
    cfg = get_env_config(env)
    s3 = _client(cfg, client)
    full_key = cfg.resolve_key(key)
    data = body.encode("utf-8") if isinstance(body, str) else body

    kwargs: dict[str, Any] = {"Bucket": cfg.bucket, "Key": full_key, "Body": data}
    if content_type:
        kwargs["ContentType"] = content_type
    if metadata:
        kwargs["Metadata"] = dict(metadata)

    if not overwrite:
        if object_exists(cfg, key, client=s3):
            raise ObjectExistsError(f"s3://{cfg.bucket}/{full_key} already exists")
        kwargs["IfNoneMatch"] = "*"
    try:
        s3.put_object(**kwargs)
    except ClientError as exc:
        if not overwrite and exc.response["Error"]["Code"] in _PRECONDITION_CODES:
            raise ObjectExistsError(f"s3://{cfg.bucket}/{full_key} already exists") from exc
        raise
    return f"s3://{cfg.bucket}/{full_key}"


def get_object_bytes(env: str | EnvConfig, key: str, *, client: Any | None = None) -> bytes:
    cfg = get_env_config(env)
    resp = _client(cfg, client).get_object(Bucket=cfg.bucket, Key=cfg.resolve_key(key))
    return resp["Body"].read()  # type: ignore[no-any-return]


def get_text(env: str | EnvConfig, key: str, *, encoding: str = "utf-8", **kw: Any) -> str:
    return get_object_bytes(env, key, **kw).decode(encoding)


def get_json(env: str | EnvConfig, key: str, **kw: Any) -> Any:
    return json.loads(get_object_bytes(env, key, **kw))


def put_json(env: str | EnvConfig, key: str, obj: Any, **kw: Any) -> str:
    return safe_put_object(
        env, key, json.dumps(obj, sort_keys=True, default=str),
        content_type="application/json", **kw,
    )


def list_keys(
    env: str | EnvConfig, prefix: str = "", *, client: Any | None = None
) -> Iterator[str]:
    """Yield keys under ``prefix`` relative to the env prefix. Handles pagination."""
    cfg = get_env_config(env)
    full = cfg.resolve_key(prefix) if prefix else (f"{cfg.prefix}/" if cfg.prefix else "")
    paginator = _client(cfg, client).get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=cfg.bucket, Prefix=full):
        for obj in page.get("Contents", []):
            yield cfg.strip_prefix(obj["Key"])


def get_dataframe(env: str | EnvConfig, key: str, **kw: Any) -> pd.DataFrame:
    """Read a ``.parquet``, ``.csv`` or ``.json``/``.jsonl`` object into a DataFrame."""
    raw = io.BytesIO(get_object_bytes(env, key, **kw))
    lower = key.lower()
    if lower.endswith(".parquet"):
        return pd.read_parquet(raw)
    if lower.endswith(".csv"):
        return pd.read_csv(raw)
    if lower.endswith((".json", ".jsonl")):
        return pd.read_json(raw, lines=lower.endswith(".jsonl"))
    raise ValueError(f"Unsupported file type for {key!r}")


def put_dataframe_parquet(
    env: str | EnvConfig,
    table_prefix: str,
    df: pd.DataFrame,
    filename: str,
    *,
    partitions: Mapping[str, object] | None = None,
    overwrite: bool = False,
    **kw: Any,
) -> str:
    """Write one parquet file, optionally under a Hive partition path."""
    buf = io.BytesIO()
    df.to_parquet(buf, index=False)
    key = (
        partitioned_key(table_prefix, partitions, filename)
        if partitions
        else f"{table_prefix.strip('/')}/{filename}"
    )
    return safe_put_object(env, key, buf.getvalue(), overwrite=overwrite, **kw)


def put_dataframe_partitioned(
    env: str | EnvConfig,
    table_prefix: str,
    df: pd.DataFrame,
    partition_cols: list[str],
    *,
    filename: str = "part-0000.parquet",
    overwrite: bool = False,
    **kw: Any,
) -> list[str]:
    """Split ``df`` by ``partition_cols`` and write one parquet file per partition.

    Partition columns are encoded in the path and dropped from the file, matching Hive layout.
    If any target already exists and ``overwrite`` is False, nothing is written.
    """
    cfg = get_env_config(env)
    groups = [
        (dict(zip(partition_cols, key if isinstance(key, tuple) else (key,), strict=True)), part)
        for key, part in df.groupby(partition_cols, sort=True)
    ]
    targets = [
        (partitioned_key(table_prefix, parts, filename), frame.drop(columns=partition_cols))
        for parts, frame in groups
    ]
    if not overwrite:  # all-or-nothing pre-check
        clashes = [k for k, _ in targets if object_exists(cfg, k, client=kw.get("client"))]
        if clashes:
            raise ObjectExistsError(f"{len(clashes)} target(s) exist, e.g. {clashes[0]}")
    uris = []
    for key, frame in targets:
        buf = io.BytesIO()
        frame.to_parquet(buf, index=False)
        uris.append(safe_put_object(cfg, key, buf.getvalue(), overwrite=overwrite, **kw))
    return uris
