"""Schema comparison for DataFrames, Glue tables and plain dicts."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

import pandas as pd

from .config import EnvConfig
from .exceptions import SchemaMismatchError

Schema = dict[str, str]  # column name -> normalized type

_ALIASES = {
    "int": "int", "integer": "int", "int32": "int",
    "bigint": "bigint", "long": "bigint", "int64": "bigint",
    "smallint": "smallint", "int16": "smallint", "tinyint": "tinyint", "int8": "tinyint",
    "float": "float", "float32": "float", "real": "float",
    "double": "double", "float64": "double",
    "string": "string", "str": "string", "object": "string", "varchar": "string",
    "text": "string", "large_string": "string",
    "bool": "boolean", "boolean": "boolean",
    "timestamp": "timestamp", "datetime64[ns]": "timestamp", "datetime64[us]": "timestamp",
    "datetime64[ms]": "timestamp", "datetime64[s]": "timestamp",
    "date": "date", "binary": "binary",
}


def normalize_type(t: str) -> str:
    """Map pandas/Glue/Athena/Python type names onto one vocabulary (Athena-style)."""
    t = str(t).strip().lower()
    if t.startswith("varchar(") or t.startswith("char("):
        return "string"
    if t.startswith("decimal") or t.startswith("numeric"):
        return t.replace(" ", "")
    if t.startswith("datetime64"):
        return "timestamp"
    return _ALIASES.get(t, t)


def normalize_schema(schema: Mapping[str, str]) -> Schema:
    return {c.lower(): normalize_type(t) for c, t in schema.items()}


def schema_from_dataframe(df: pd.DataFrame) -> Schema:
    out: Schema = {}
    for col, dtype in df.dtypes.items():
        name = str(dtype)
        if name in ("object", "str", "string") or name.startswith("string"):
            out[str(col)] = "string"
        else:
            out[str(col)] = normalize_type(name.lower())
    return normalize_schema(out)


def schema_from_glue(
    env: str | EnvConfig, database: str, table: str, *, include_partitions: bool = True,
    client: Any | None = None,
) -> Schema:
    from .glue import get_table_schema

    return get_table_schema(env, table, database=database,
                            include_partitions=include_partitions, client=client)


@dataclass(frozen=True)
class SchemaDiff:
    missing: Schema = field(default_factory=dict)  # expected but absent
    extra: Schema = field(default_factory=dict)  # present but not expected
    type_mismatches: dict[str, tuple[str, str]] = field(default_factory=dict)  # col -> (exp, act)
    order_mismatch: bool = False

    @property
    def ok(self) -> bool:
        return not (self.missing or self.extra or self.type_mismatches or self.order_mismatch)

    def __str__(self) -> str:
        if self.ok:
            return "schemas match"
        lines = []
        if self.missing:
            lines.append(f"missing columns: {self.missing}")
        if self.extra:
            lines.append(f"unexpected columns: {self.extra}")
        for col, (exp, act) in self.type_mismatches.items():
            lines.append(f"type mismatch on '{col}': expected {exp}, got {act}")
        if self.order_mismatch:
            lines.append("column order differs")
        return "; ".join(lines)


def compare_schemas(
    expected: Mapping[str, str],
    actual: Mapping[str, str],
    *,
    allow_extra: bool = False,
    check_order: bool = False,
) -> SchemaDiff:
    exp, act = normalize_schema(expected), normalize_schema(actual)
    missing = {c: t for c, t in exp.items() if c not in act}
    extra = {} if allow_extra else {c: t for c, t in act.items() if c not in exp}
    mismatches = {c: (t, act[c]) for c, t in exp.items() if c in act and act[c] != t}
    order = False
    if check_order:
        shared_exp = [c for c in exp if c in act]
        shared_act = [c for c in act if c in exp]
        order = shared_exp != shared_act
    return SchemaDiff(missing, extra, mismatches, order)


def assert_schema_matches(
    expected: Mapping[str, str] | pd.DataFrame,
    actual: Mapping[str, str] | pd.DataFrame,
    **kw: Any,
) -> None:
    """Raise :class:`SchemaMismatchError` with a readable diff if schemas differ."""
    e = schema_from_dataframe(expected) if isinstance(expected, pd.DataFrame) else expected
    a = schema_from_dataframe(actual) if isinstance(actual, pd.DataFrame) else actual
    diff = compare_schemas(e, a, **kw)
    if not diff.ok:
        raise SchemaMismatchError(str(diff), diff)
