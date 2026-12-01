
import boto3
import pytest
from moto import mock_aws

from awsdatakit import EnvConfig
from awsdatakit.config import clear_config, register_config
from awsdatakit.session import reset_caches


@pytest.fixture(autouse=True)
def _aws_env(monkeypatch):
    for k in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"):
        monkeypatch.setenv(k, "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    monkeypatch.delenv("AWS_PROFILE", raising=False)
    monkeypatch.delenv("AWSDATAKIT_CONFIG", raising=False)


@pytest.fixture
def aws():
    with mock_aws():
        reset_caches()
        clear_config()
        yield
    reset_caches()
    clear_config()


@pytest.fixture
def beta(aws):
    cfg = EnvConfig(name="beta", bucket="dk-beta", prefix="team/beta", glue_database="dk_db")
    prod = EnvConfig(name="prod", bucket="dk-prod", prefix="team/prod", glue_database="dk_db")
    register_config(cfg, prod)
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket="dk-beta")
    s3.create_bucket(Bucket="dk-prod")
    return cfg
