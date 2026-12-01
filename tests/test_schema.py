import pandas as pd
import pytest

from awsdatakit import SchemaMismatchError, assert_schema_matches, compare_schemas
from awsdatakit.schema import normalize_type, schema_from_dataframe


def test_dataframe_schema():
    df = pd.DataFrame({"ID": [1], "name": ["a"], "x": [1.5], "ok": [True],
                       "ts": pd.to_datetime(["2024-01-01"])})
    assert schema_from_dataframe(df) == {
        "id": "bigint", "name": "string", "x": "double", "ok": "boolean", "ts": "timestamp"}


def test_aliases():
    assert normalize_type("VARCHAR(20)") == "string"
    assert normalize_type("int64") == "bigint"
    assert normalize_type("Decimal(10, 2)") == "decimal(10,2)"


def test_compare_reports_everything():
    d = compare_schemas({"a": "int", "b": "string", "c": "double"},
                        {"a": "bigint", "b": "string", "z": "string"})
    assert d.missing == {"c": "double"}
    assert d.extra == {"z": "string"}
    assert d.type_mismatches == {"a": ("int", "bigint")}
    assert not d.ok


def test_allow_extra_and_order():
    assert compare_schemas({"a": "int"}, {"a": "int", "b": "string"}, allow_extra=True).ok
    d = compare_schemas({"a": "int", "b": "int"}, {"b": "int", "a": "int"}, check_order=True)
    assert d.order_mismatch


def test_assert_raises_with_diff():
    with pytest.raises(SchemaMismatchError, match="missing columns") as ei:
        assert_schema_matches({"a": "int"}, {})
    assert ei.value.diff.missing == {"a": "int"}


def test_assert_dataframe_vs_glue_style_dict():
    df = pd.DataFrame({"a": [1], "b": ["x"]})
    assert_schema_matches({"a": "bigint", "b": "string"}, df)
