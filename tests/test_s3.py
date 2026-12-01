import boto3
import pandas as pd
import pytest

from awsdatakit import ObjectExistsError, get_dataframe, get_json, list_keys, safe_put_object
from awsdatakit.s3 import get_text, object_exists, put_dataframe_parquet, put_json


def test_put_writes_under_env_bucket_and_prefix(beta):
    uri = safe_put_object("beta", "t/a.txt", "hi")
    assert uri == "s3://dk-beta/team/beta/t/a.txt"
    assert get_text("beta", "t/a.txt") == "hi"
    # nothing leaked to prod
    prod = boto3.client("s3").list_objects_v2(Bucket="dk-prod")
    assert prod["KeyCount"] == 0


def test_put_refuses_overwrite_by_default(beta):
    safe_put_object("beta", "a.txt", "one")
    with pytest.raises(ObjectExistsError):
        safe_put_object("beta", "a.txt", "two")
    assert get_text("beta", "a.txt") == "one"


def test_overwrite_flag(beta):
    safe_put_object("beta", "a.txt", "one")
    safe_put_object("beta", "a.txt", "two", overwrite=True)
    assert get_text("beta", "a.txt") == "two"


def test_conditional_write_catches_race(beta):
    """HEAD says missing, but another writer lands first: S3's precondition must stop us."""
    safe_put_object("beta", "race.txt", "first")
    # simulate the HEAD race by calling put_object with IfNoneMatch directly through the helper
    from unittest.mock import patch

    with patch("awsdatakit.s3.object_exists", return_value=False):
        with pytest.raises(ObjectExistsError):
            safe_put_object("beta", "race.txt", "second")
    assert get_text("beta", "race.txt") == "first"


def test_json_roundtrip_and_exists(beta):
    put_json("beta", "m/x.json", {"b": 1, "a": 2})
    assert get_json("beta", "m/x.json") == {"a": 2, "b": 1}
    assert object_exists("beta", "m/x.json")
    assert not object_exists("beta", "m/none.json")


def test_list_keys_is_relative_and_scoped(beta):
    safe_put_object("beta", "t/1.txt", "x")
    safe_put_object("beta", "t/2.txt", "x")
    safe_put_object("beta", "u/3.txt", "x")
    assert sorted(list_keys("beta", "t")) == ["t/1.txt", "t/2.txt"]
    assert sorted(list_keys("beta")) == ["t/1.txt", "t/2.txt", "u/3.txt"]


def test_dataframe_partitioned_write(beta):
    from awsdatakit import put_dataframe_partitioned

    df = pd.DataFrame({"dt": ["2024-01-01", "2024-01-01", "2024-01-02"], "v": [1, 2, 3]})
    uris = put_dataframe_partitioned("beta", "events", df, ["dt"])
    assert len(uris) == 2
    out = get_dataframe("beta", "events/dt=2024-01-01/part-0000.parquet")
    assert list(out.columns) == ["v"] and out["v"].tolist() == [1, 2]
    with pytest.raises(ObjectExistsError):
        put_dataframe_partitioned("beta", "events", df, ["dt"])
    assert len(list(list_keys("beta", "events"))) == 2  # all-or-nothing: nothing extra written


def test_dataframe_single_file(beta):
    df = pd.DataFrame({"a": [1]})
    put_dataframe_parquet("beta", "t", df, "f.parquet", partitions={"dt": "2024-01-01"})
    assert get_dataframe("beta", "t/dt=2024-01-01/f.parquet")["a"].tolist() == [1]
