"""S3 helpers that are env-aware and refuse to overwrite by default."""

from __future__ import annotations

import base64
import hashlib
import io
import json
from collections.abc import Iterator, Mapping
from typing import Any

import pandas as pd
from botocore.exceptions import ClientError

from .config import EnvConfig, get_env_config
from .exceptions import InvalidKeyError, ObjectExistsError
from .partitioning import partitioned_key
from .session import get_client

# 412 from a PUT with If-None-Match: * means the key already exists. A 409
# ConditionalRequestConflict is a transient conflict, not proof of existence, so it is re-raised.
_PRECONDITION_CODES = {"PreconditionFailed", "412"}
# Without s3:ListBucket, HEAD on a missing key returns 403 instead of 404.
_FORBIDDEN_CODES = {"403", "AccessDenied", "Forbidden"}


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


def _exists_if_visible(cfg: EnvConfig, key: str, s3: Any) -> bool:
    """Like :func:`object_exists`, but returns False when HEAD is forbidden.

    Only used before a conditional PUT, which still refuses to overwrite on its own.
    """
    try:
        return object_exists(cfg, key, client=s3)
    except ClientError as exc:
        if exc.response["Error"]["Code"] in _FORBIDDEN_CODES:
            return False
        raise


def _sha256_b64(data: bytes) -> str:
    return base64.b64encode(hashlib.sha256(data).digest()).decode()


def _holds_same_bytes(cfg: EnvConfig, full_key: str, checksum: str, s3: Any) -> bool:
    try:
        head = s3.head_object(Bucket=cfg.bucket, Key=full_key, ChecksumMode="ENABLED")
    except ClientError:
        return False
    return bool(head.get("ChecksumSHA256") == checksum)


def _put(
    cfg: EnvConfig,
    s3: Any,
    key: str,
    data: bytes,
    *,
    overwrite: bool,
    precheck: bool = True,
    content_type: str | None = None,
    metadata: Mapping[str, str] | None = None,
) -> str:
    full_key = cfg.resolve_key(key)
    uri = f"s3://{cfg.bucket}/{full_key}"
    checksum = _sha256_b64(data)
    kwargs: dict[str, Any] = {
        "Bucket": cfg.bucket, "Key": full_key, "Body": data,
        # Name the algorithm as well as the value. Some backends (moto among them) only store
        # the SHA-256 when the algorithm is named, and the retry check below reads it back.
        "ChecksumAlgorithm": "SHA256", "ChecksumSHA256": checksum,
    }
    if content_type:
        kwargs["ContentType"] = content_type
    if metadata:
        kwargs["Metadata"] = dict(metadata)

    if not overwrite:
        if precheck and _exists_if_visible(cfg, key, s3):
            raise ObjectExistsError(f"{uri} already exists")
        kwargs["IfNoneMatch"] = "*"
    try:
        s3.put_object(**kwargs)
    except ClientError as exc:
        if overwrite or exc.response["Error"]["Code"] not in _PRECONDITION_CODES:
            raise
        # The key exists. If it holds exactly these bytes, this was our own write: the SDK
        # retried a PUT whose response was lost, and the retry hit the condition.
        if _holds_same_bytes(cfg, full_key, checksum, s3):
            return uri
        raise ObjectExistsError(f"{uri} already exists") from exc
    return uri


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
    A HEAD pre-check gives a clear error before uploading. If the caller may not HEAD the key
    (no ``s3:ListBucket``), the conditional PUT alone enforces the rule.

    Every upload carries a SHA-256 checksum, which S3 verifies. If the SDK retries an upload
    whose response was lost, the retry fails the condition; the stored checksum then shows the
    object is this exact upload, and the write counts as done instead of raising.

    Returns the ``s3://`` URI written.
    """
    cfg = get_env_config(env)
    data = body.encode("utf-8") if isinstance(body, str) else body
    return _put(
        cfg, _client(cfg, client), key, data,
        overwrite=overwrite, content_type=content_type, metadata=metadata,
    )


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
    """Yield keys that start with ``prefix``, relative to the env prefix. Handles pagination.

    This is S3 prefix matching, so ``"orders"`` also matches ``"orders_archive/..."``. Pass
    ``"orders/"`` to list one folder.
    """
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


def _parquet_bytes(df: pd.DataFrame) -> bytes:
    buf = io.BytesIO()
    df.to_parquet(buf, index=False)
    return buf.getvalue()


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
    key = (
        partitioned_key(table_prefix, partitions, filename)
        if partitions
        else f"{table_prefix.strip('/')}/{filename}"
    )
    return safe_put_object(env, key, _parquet_bytes(df), overwrite=overwrite, **kw)


def put_dataframe_partitioned(
    env: str | EnvConfig,
    table_prefix: str,
    df: pd.DataFrame,
    partition_cols: list[str],
    *,
    filename: str = "part-0000.parquet",
    overwrite: bool = False,
    client: Any | None = None,
) -> list[str]:
    """Split ``df`` by ``partition_cols`` and write one parquet file per partition.

    Partition columns are encoded in the path and dropped from the file, matching Hive layout.
    Before anything is written, the call fails if a partition value is null (those rows would
    otherwise be dropped), if two values map to the same path (``1`` and ``"1"``), or, unless
    ``overwrite`` is True, if any target already exists.

    The existence check needs permission to HEAD the targets. Without it, each file is still
    protected by its own conditional upload, but an existing file is only found when its turn
    comes, after earlier partitions were written.
    """
    cfg = get_env_config(env)
    s3 = _client(cfg, client)
    missing = [c for c in partition_cols if c not in df.columns]
    if missing:
        raise InvalidKeyError(f"partition columns not in DataFrame: {missing}")
    nulls = {c: int(n) for c, n in df[partition_cols].isna().sum().items() if n}
    if nulls:
        raise InvalidKeyError(f"null partition values would drop rows: {nulls}")
    targets: list[tuple[str, pd.DataFrame]] = []
    for values, frame in df.groupby(partition_cols, sort=True, observed=True):
        parts = dict(zip(partition_cols, values if isinstance(values, tuple) else (values,),
                         strict=True))
        targets.append((partitioned_key(table_prefix, parts, filename),
                        frame.drop(columns=partition_cols)))
    keys = [k for k, _ in targets]
    if len(set(keys)) != len(keys):
        dupes = sorted({k for k in keys if keys.count(k) > 1})
        raise InvalidKeyError(f"different partition values map to the same path: {dupes[0]}")
    if not overwrite:
        clashes = [k for k in keys if _exists_if_visible(cfg, k, s3)]
        if clashes:
            raise ObjectExistsError(f"{len(clashes)} target(s) exist, e.g. {clashes[0]}")
    return [
        _put(cfg, s3, key, _parquet_bytes(frame), overwrite=overwrite, precheck=False)
        for key, frame in targets
    ]
