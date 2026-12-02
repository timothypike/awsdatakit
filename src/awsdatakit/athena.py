"""Athena query execution: run, wait with backoff, fetch results as a DataFrame."""

from __future__ import annotations

import math
import numbers
import time
from collections.abc import Sequence
from datetime import date, datetime
from decimal import Decimal
from typing import Any

import numpy as np
import pandas as pd

from .config import EnvConfig, get_env_config
from .exceptions import QueryFailedError, QueryTimeoutError
from .session import get_client

_TERMINAL = {"SUCCEEDED", "FAILED", "CANCELLED"}


def to_athena_literal(value: object) -> str:
    """Render a Python value as the SQL literal Athena expects in ``ExecutionParameters``.

    Athena substitutes each parameter as a literal, so a string must arrive single-quoted or it
    is parsed as SQL (``2024-05-01`` would become the number 2018). Quotes inside strings are
    doubled, so a value cannot end the literal early. numpy scalars (values taken from a
    DataFrame) render like their Python equivalents. NaN, infinity and timezone-aware datetimes
    have no unambiguous literal and raise ``ValueError``.
    """
    if value is None:
        return "NULL"
    if isinstance(value, (bool, np.bool_)):
        return "true" if value else "false"
    if isinstance(value, numbers.Integral):
        return str(int(value))
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError(f"Athena has no literal for {value}")
        return str(value)
    if isinstance(value, numbers.Real):
        number = float(value)
        if not math.isfinite(number):
            raise ValueError(f"Athena has no literal for {number}")
        return repr(number)
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            raise ValueError("pass a naive datetime in the zone your table stores (usually UTC)")
        return f"TIMESTAMP '{value.isoformat(sep=' ')}'"
    if isinstance(value, date):
        return f"DATE '{value.isoformat()}'"
    return "'" + str(value).replace("'", "''") + "'"


def start_query(
    env: str | EnvConfig,
    sql: str,
    *,
    params: Sequence[object] | None = None,
    database: str | None = None,
    client: Any | None = None,
) -> str:
    """Start a query in the env's workgroup and database.

    ``params`` fill the ``?`` markers in order. Pass plain Python values; strings, dates and
    timestamps are quoted for you (see :func:`to_athena_literal`).
    """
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
        kwargs["ExecutionParameters"] = [to_athena_literal(p) for p in params]
    return str(athena.start_query_execution(**kwargs)["QueryExecutionId"])


def wait_for_query(
    env: str | EnvConfig, query_id: str, *, timeout: float = 600, client: Any | None = None
) -> dict[str, Any]:
    """Poll with exponential backoff until the query ends. Returns the ``QueryExecution``.

    Raises :class:`QueryFailedError` if it fails or is cancelled. If ``timeout`` passes first,
    the query is stopped, so it doesn't keep scanning (and billing), and
    :class:`QueryTimeoutError` is raised.
    """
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
    env: str | EnvConfig,
    query_id: str,
    *,
    statement_type: str | None = None,
    client: Any | None = None,
) -> pd.DataFrame:
    """Return a finished query's results. Every value is a string, and NULL is ``None``.

    Results of ``DML`` statements (SELECT) repeat the column names as their first row, and that
    row is dropped. Other statement types (SHOW, DESCRIBE, DDL) have no such row, so nothing is
    dropped. Pass ``statement_type`` if you already have it, to skip one API call.
    """
    cfg = get_env_config(env)
    athena = client or get_client(cfg, "athena")
    if statement_type is None:
        execution = athena.get_query_execution(QueryExecutionId=query_id)["QueryExecution"]
        statement_type = execution.get("StatementType")
    columns: list[str] = []
    rows: list[list[str | None]] = []
    first_page = True
    for page in athena.get_paginator("get_query_results").paginate(QueryExecutionId=query_id):
        result = page["ResultSet"]
        page_rows = [[d.get("VarCharValue") for d in row["Data"]] for row in result["Rows"]]
        if first_page:
            columns = [c["Name"] for c in result["ResultSetMetadata"]["ColumnInfo"]]
            if statement_type == "DML":
                page_rows = page_rows[1:]
            first_page = False
        rows.extend(page_rows)
    df: pd.DataFrame = pd.DataFrame(rows, columns=columns, dtype=object)
    return df


def run_query(
    env: str | EnvConfig,
    sql: str,
    *,
    params: Sequence[object] | None = None,
    database: str | None = None,
    timeout: float = 600,
    client: Any | None = None,
) -> pd.DataFrame:
    """Start, wait, and return results. All values come back as strings (Athena's wire format)."""
    qid = start_query(env, sql, params=params, database=database, client=client)
    status = wait_for_query(env, qid, timeout=timeout, client=client)
    return fetch_results(env, qid, statement_type=status.get("StatementType"), client=client)
