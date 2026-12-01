import json
from datetime import date, datetime

import pytest

from awsdatakit import ConfigError, EnvConfig, InvalidKeyError, get_env_config
from awsdatakit.config import clear_config, load_config_file
from awsdatakit.partitioning import (
    date_partitions,
    dt_partition,
    parse_partitions,
    partition_path,
    partitioned_key,
)


def test_resolve_key_applies_prefix():
    cfg = EnvConfig(name="x", bucket="b", prefix="/a/b/")
    assert cfg.resolve_key("t/f.csv") == "a/b/t/f.csv"
    assert cfg.s3_uri("t/f.csv") == "s3://b/a/b/t/f.csv"
    assert cfg.strip_prefix("a/b/t/f.csv") == "t/f.csv"


@pytest.mark.parametrize("bad", ["", "/", "../x", "a/../../x", "a\\b"])
def test_resolve_key_rejects_unsafe(bad):
    with pytest.raises(InvalidKeyError):
        EnvConfig(name="x", bucket="b").resolve_key(bad)


def test_unknown_env():
    clear_config()
    with pytest.raises(ConfigError, match="Unknown env"):
        get_env_config("nope")


def test_load_config_file(tmp_path):
    clear_config()
    p = tmp_path / "c.json"
    p.write_text(json.dumps({"envs": {"beta": {"bucket": "b1"}, "prod": {"bucket": "b2"}}}))
    load_config_file(p)
    assert get_env_config("prod").bucket == "b2"


def test_config_file_bad_field(tmp_path):
    p = tmp_path / "c.json"
    p.write_text(json.dumps({"envs": {"beta": {"bucket": "b", "nope": 1}}}))
    with pytest.raises(ConfigError):
        load_config_file(p)


def test_partition_helpers():
    assert partition_path({"dt": "2024-01-02", "r": "us"}) == "dt=2024-01-02/r=us"
    assert date_partitions(date(2024, 3, 5)) == {"year": "2024", "month": "03", "day": "05"}
    assert date_partitions(datetime(2024, 3, 5, 7), "hour")["hour"] == "07"
    assert dt_partition(date(2024, 3, 5)) == {"dt": "2024-03-05"}
    key = partitioned_key("tbl/", {"dt": "2024-03-05"}, "a.parquet")
    assert key == "tbl/dt=2024-03-05/a.parquet"
    assert parse_partitions(key) == {"dt": "2024-03-05"}


@pytest.mark.parametrize("bad", ["a/b", "..", "x;y", ""])
def test_partition_value_injection_rejected(bad):
    with pytest.raises(InvalidKeyError):
        partition_path({"dt": bad})
