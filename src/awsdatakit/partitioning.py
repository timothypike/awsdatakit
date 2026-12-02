"""Hive-style partition path helpers. Pure functions, no AWS calls."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from datetime import date, datetime
from typing import Literal

from .exceptions import InvalidKeyError

Granularity = Literal["year", "month", "day", "hour"]
_SAFE = re.compile(r"[A-Za-z0-9_.\-=: ]+")  # used with fullmatch: "$" would allow a final "\n"
_PART = re.compile(r"(?:^|/)([A-Za-z_][A-Za-z0-9_]*)=([^/]*)")


def _check(token: str, what: str) -> str:
    if not token or not _SAFE.fullmatch(token) or token in {".", ".."}:
        raise InvalidKeyError(f"Unsafe partition {what}: {token!r}")
    return token


def partition_path(partitions: Mapping[str, object] | Sequence[tuple[str, object]]) -> str:
    """``{"dt": "2024-01-02", "region": "us"}`` -> ``dt=2024-01-02/region=us``.

    Order is preserved; it must match the table's partition column order.
    """
    items = list(partitions.items()) if isinstance(partitions, Mapping) else list(partitions)
    if not items:
        raise InvalidKeyError("At least one partition is required")
    return "/".join(f"{_check(str(k), 'name')}={_check(str(v), 'value')}" for k, v in items)


def date_partitions(when: date | datetime, granularity: Granularity = "day") -> dict[str, str]:
    """Year/month/day(/hour) partitions with zero-padded values so they sort lexically."""
    parts = {"year": f"{when.year:04d}"}
    if granularity in ("month", "day", "hour"):
        parts["month"] = f"{when.month:02d}"
    if granularity in ("day", "hour"):
        parts["day"] = f"{when.day:02d}"
    if granularity == "hour":
        if not isinstance(when, datetime):
            raise InvalidKeyError("hour granularity needs a datetime")
        parts["hour"] = f"{when.hour:02d}"
    return parts


def dt_partition(when: date | datetime) -> dict[str, str]:
    """Single ``dt=YYYY-MM-DD`` partition."""
    return {"dt": when.strftime("%Y-%m-%d")}


def partitioned_key(
    table_prefix: str,
    partitions: Mapping[str, object] | Sequence[tuple[str, object]],
    filename: str,
) -> str:
    """Build ``<table_prefix>/<k=v/...>/<filename>`` (relative to the env prefix)."""
    if "/" in filename or not filename:
        raise InvalidKeyError(f"filename must be a bare file name: {filename!r}")
    return f"{table_prefix.strip('/')}/{partition_path(partitions)}/{filename}"


def parse_partitions(key: str) -> dict[str, str]:
    """Extract ``k=v`` segments from a key, in order."""
    return {m.group(1): m.group(2) for m in _PART.finditer(key)}
