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


def _client_error(code, status, op):
    from botocore.exceptions import ClientError

    return ClientError(
        {"Error": {"Code": code, "Message": code}, "ResponseMetadata": {"HTTPStatusCode": status}},
        op,
    )


def test_forbidden_head_falls_back_to_conditional_put():
    """Without s3:ListBucket, HEAD on a missing key is 403. The write must still go through,
    guarded by If-None-Match."""
    from unittest.mock import MagicMock

    from awsdatakit import EnvConfig

    cfg = EnvConfig(name="m", bucket="b", prefix="p")
    s3 = MagicMock()
    s3.head_object.side_effect = _client_error("403", 403, "HeadObject")
    assert safe_put_object(cfg, "a.txt", "x", client=s3) == "s3://b/p/a.txt"
    assert s3.put_object.call_args.kwargs["IfNoneMatch"] == "*"


def test_conditional_put_results_are_mapped_precisely():
    from unittest.mock import MagicMock

    from botocore.exceptions import ClientError

    from awsdatakit import EnvConfig

    cfg = EnvConfig(name="m", bucket="b")
    s3 = MagicMock()
    s3.head_object.side_effect = _client_error("404", 404, "HeadObject")

    s3.put_object.side_effect = _client_error("PreconditionFailed", 412, "PutObject")
    with pytest.raises(ObjectExistsError):
        safe_put_object(cfg, "a.txt", "x", client=s3)

    # 409 is a transient conflict, not proof the key exists: surface it so the caller can retry.
    s3.put_object.side_effect = _client_error("ConditionalRequestConflict", 409, "PutObject")
    with pytest.raises(ClientError) as ei:
        safe_put_object(cfg, "a.txt", "x", client=s3)
    assert not isinstance(ei.value, ObjectExistsError)


def test_null_partition_values_are_rejected_not_dropped(beta):
    from awsdatakit import InvalidKeyError, put_dataframe_partitioned

    df = pd.DataFrame({"dt": ["2024-01-01", None], "v": [1, 2]})
    with pytest.raises(InvalidKeyError, match="null partition values"):
        put_dataframe_partitioned("beta", "events", df, ["dt"])
    with pytest.raises(InvalidKeyError, match="not in DataFrame"):
        put_dataframe_partitioned("beta", "events", df, ["region"])
    assert list(list_keys("beta", "events/")) == []


def test_unused_categories_do_not_create_empty_partitions(beta):
    from awsdatakit import put_dataframe_partitioned

    dt = pd.Categorical(["2024-01-01"], categories=["2024-01-01", "2024-01-02"])
    put_dataframe_partitioned("beta", "events", pd.DataFrame({"dt": dt, "v": [1]}), ["dt"])
    assert list(list_keys("beta", "events/")) == ["events/dt=2024-01-01/part-0000.parquet"]


def test_retry_of_our_own_upload_counts_as_success(beta):
    """The SDK resends a PUT whose response was lost. The resend fails If-None-Match, but the
    stored checksum shows it's our own bytes, so the write must succeed, not raise."""
    from unittest.mock import patch

    from awsdatakit.s3 import _put
    from awsdatakit.session import get_client

    cfg = beta
    s3 = get_client(cfg, "s3")
    first = safe_put_object("beta", "r.txt", "payload")  # the attempt whose response was "lost"
    with patch("awsdatakit.s3.object_exists", return_value=False):  # HEAD ran before it landed
        assert safe_put_object("beta", "r.txt", "payload") == first
        with pytest.raises(ObjectExistsError):  # different bytes: a real conflict
            safe_put_object("beta", "r.txt", "other payload")
    assert get_text("beta", "r.txt") == "payload"
    assert _put(cfg, s3, "r.txt", b"payload", overwrite=False, precheck=False) == first


def test_partition_values_that_collide_on_one_path_are_rejected(beta):
    from awsdatakit import InvalidKeyError, put_dataframe_partitioned

    df = pd.DataFrame({"region": pd.Series([1, "1"], dtype=object), "v": [10, 20]})
    with pytest.raises(InvalidKeyError, match="same path"):
        put_dataframe_partitioned("beta", "events", df, ["region"], overwrite=True)
    assert list(list_keys("beta", "events/")) == []


def test_partitioned_precheck_writes_nothing_when_only_a_later_target_exists(beta):
    """Without the pre-check, dt=2024-01-01 would be written before dt=2024-01-02 failed."""
    from awsdatakit import put_dataframe_partitioned

    safe_put_object("beta", "events/dt=2024-01-02/part-0000.parquet", b"existing")
    df = pd.DataFrame({"dt": ["2024-01-01", "2024-01-02"], "v": [1, 2]})
    with pytest.raises(ObjectExistsError):
        put_dataframe_partitioned("beta", "events", df, ["dt"])
    assert list(list_keys("beta", "events/")) == ["events/dt=2024-01-02/part-0000.parquet"]
