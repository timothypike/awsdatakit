"""Redshift Data API wrapper (serverless workgroup or provisioned cluster)."""

from __future__ import annotations

import time
from collections.abc import Mapping
from typing import Any

import pandas as pd

from .config import EnvConfig, get_env_config
from .exceptions import ConfigError, QueryFailedError, QueryTimeoutError
from .session import get_client


def _target(cfg: EnvConfig) -> dict[str, Any]:
    if not cfg.redshift_database:
        raise ConfigError(f"env '{cfg.name}': redshift_database is not configured")
    target: dict[str, Any] = {"Database": cfg.redshift_database}
    if cfg.redshift_workgroup:
        target["WorkgroupName"] = cfg.redshift_workgroup
    elif cfg.redshift_cluster_id:
        target["ClusterIdentifier"] = cfg.redshift_cluster_id
    else:
        raise ConfigError(f"env '{cfg.name}': set redshift_workgroup or redshift_cluster_id")
    if cfg.redshift_secret_arn:
        target["SecretArn"] = cfg.redshift_secret_arn
    elif cfg.redshift_db_user:
        target["DbUser"] = cfg.redshift_db_user
    return target


def start_statement(
    env: str | EnvConfig,
    sql: str,
    *,
    params: Mapping[str, object] | None = None,
    client: Any | None = None,
) -> str:
    """Start a statement. ``params`` bind to ``:name`` markers (never string-format SQL).

    The Data API sends every value as text and Redshift casts it. It has no null parameter, so
    ``None`` raises ``ValueError``; write ``IS NULL`` in the SQL instead.
    """
    cfg = get_env_config(env)
    rs = client or get_client(cfg, "redshift-data")
    kwargs = _target(cfg) | {"Sql": sql}
    if params:
        nulls = [k for k, v in params.items() if v is None]
        if nulls:
            raise ValueError(f"Redshift Data API parameters cannot be null: {nulls}")
        kwargs["Parameters"] = [{"name": k, "value": str(v)} for k, v in params.items()]
    return str(rs.execute_statement(**kwargs)["Id"])


def wait_for_statement(
    env: str | EnvConfig, statement_id: str, *, timeout: float = 600, client: Any | None = None
) -> dict[str, Any]:
    cfg = get_env_config(env)
    rs = client or get_client(cfg, "redshift-data")
    deadline = time.monotonic() + timeout
    delay = 0.25
    while True:
        desc = rs.describe_statement(Id=statement_id)
        status = desc["Status"]
        if status == "FINISHED":
            return desc  # type: ignore[no-any-return]
        if status in {"FAILED", "ABORTED"}:
            err = desc.get("Error")
            raise QueryFailedError(f"Redshift statement {statement_id} {status}: {err}")
        if time.monotonic() + delay > deadline:
            rs.cancel_statement(Id=statement_id)
            raise QueryTimeoutError(f"Redshift statement {statement_id} exceeded {timeout}s")
        time.sleep(delay)
        delay = min(delay * 2, 5.0)


def fetch_results(
    env: str | EnvConfig, statement_id: str, *, client: Any | None = None
) -> pd.DataFrame:
    """Return a finished statement's results with values exactly as the Data API sent them.

    Values keep their Python types (int, float, str, bool, bytes) and NULL is ``None``. The
    frame uses the ``object`` dtype, because letting pandas infer types would turn an integer
    column containing a NULL into floats and lose precision above 2**53.
    """
    cfg = get_env_config(env)
    rs = client or get_client(cfg, "redshift-data")
    columns: list[str] = []
    rows: list[list[Any]] = []
    for page in rs.get_paginator("get_statement_result").paginate(Id=statement_id):
        if not columns:
            columns = [c["name"] for c in page["ColumnMetadata"]]
        for record in page["Records"]:
            rows.append([None if f.get("isNull") else next(iter(f.values())) for f in record])
    df: pd.DataFrame = pd.DataFrame(rows, columns=columns, dtype=object)
    return df


def run_statement(
    env: str | EnvConfig,
    sql: str,
    *,
    params: Mapping[str, object] | None = None,
    timeout: float = 600,
    fetch: bool = True,
    client: Any | None = None,
) -> pd.DataFrame | None:
    sid = start_statement(env, sql, params=params, client=client)
    desc = wait_for_statement(env, sid, timeout=timeout, client=client)
    if fetch and desc.get("HasResultSet"):
        return fetch_results(env, sid, client=client)
    return None
