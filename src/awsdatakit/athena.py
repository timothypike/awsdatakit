"""Athena query execution: run, wait with backoff, fetch results as a DataFrame."""

from __future__ import annotations

import time
from collections.abc import Sequence
from typing import Any

import pandas as pd

from .config import EnvConfig, get_env_config
from .exceptions import QueryFailedError, QueryTimeoutError
from .session import get_client

_TERMINAL = {"SUCCEEDED", "FAILED", "CANCELLED"}


def start_query(
    env: str | EnvConfig,
    sql: str,
    *,
    params: Sequence[str] | None = None,
    database: str | None = None,
    client: Any | None = None,
) -> str:
    """Start a query in the env's workgroup and database. ``params`` bind to ``?`` markers."""
    cfg = get_env_config(env)
    athena = client or get_client(cfg, "athena")
    kwargs: dict[str, Any] = {
        "QueryString": sql,
        "WorkGroup": cfg.athena_workgroup,
        "ResultConfiguration": {"OutputLocation": cfg.athena_output_location},
    }
    db = database or cfg.glue_database
    if db:
        kwargs["QueryExecutionContext"] = {"Database": db}
    if params:
        kwargs["ExecutionParameters"] = [str(p) for p in params]
    return str(athena.start_query_execution(**kwargs)["QueryExecutionId"])


def wait_for_query(
    env: str | EnvConfig, query_id: str, *, timeout: float = 600, client: Any | None = None
) -> dict[str, Any]:
    cfg = get_env_config(env)
    athena = client or get_client(cfg, "athena")
    deadline = time.monotonic() + timeout
    delay = 0.25
    while True:
        status = athena.get_query_execution(QueryExecutionId=query_id)["QueryExecution"]
        state = status["Status"]["State"]
        if state == "SUCCEEDED":
            return status  # type: ignore[no-any-return]
        if state in _TERMINAL:
            reason = status["Status"].get("StateChangeReason", "no reason given")
            raise QueryFailedError(f"Athena query {query_id} {state}: {reason}")
        if time.monotonic() + delay > deadline:
            athena.stop_query_execution(QueryExecutionId=query_id)
            raise QueryTimeoutError(f"Athena query {query_id} exceeded {timeout}s")
        time.sleep(delay)
        delay = min(delay * 2, 5.0)


def fetch_results(
    env: str | EnvConfig, query_id: str, *, client: Any | None = None
) -> pd.DataFrame:
    cfg = get_env_config(env)
    athena = client or get_client(cfg, "athena")
    columns: list[str] = []
    rows: list[list[str | None]] = []
    first = True
    for page in athena.get_paginator("get_query_results").paginate(QueryExecutionId=query_id):
        result = page["ResultSet"]
        if first:
            columns = [c["Name"] for c in result["ResultSetMetadata"]["ColumnInfo"]]
        for i, row in enumerate(result["Rows"]):
            if first and i == 0:  # Athena repeats column names as the first data row
                first = False
                continue
            rows.append([d.get("VarCharValue") for d in row["Data"]])
        first = False
    df: pd.DataFrame = pd.DataFrame(rows, columns=columns)
    return df


def run_query(
    env: str | EnvConfig,
    sql: str,
    *,
    params: Sequence[str] | None = None,
    database: str | None = None,
    timeout: float = 600,
    client: Any | None = None,
) -> pd.DataFrame:
    """Start, wait, and return results. All values come back as strings (Athena's wire format)."""
    qid = start_query(env, sql, params=params, database=database, client=client)
    wait_for_query(env, qid, timeout=timeout, client=client)
    return fetch_results(env, qid, client=client)
