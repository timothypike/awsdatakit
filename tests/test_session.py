import threading
import time

import boto3

from awsdatakit import EnvConfig, get_client
from awsdatakit.config import with_overrides


def test_client_cache_follows_config_changes(aws):
    cfg = EnvConfig(name="x", bucket="b", region="us-east-1")
    first = get_client(cfg, "s3")
    assert get_client(cfg, "s3") is first  # cached

    moved = get_client(with_overrides(cfg, region="us-west-2"), "s3")
    assert moved is not first  # same env name, different settings: not the stale client
    assert moved.meta.region_name == "us-west-2"
    assert get_client(cfg, "s3") is first


def test_concurrent_first_use_creates_one_client(aws, monkeypatch):
    """boto3 Sessions aren't thread-safe, so a cold cache must create the client exactly once."""
    from concurrent.futures import ThreadPoolExecutor

    created = []
    real_client = boto3.Session.client

    def slow_client(self, service, *args, **kwargs):
        created.append(service)
        time.sleep(0.05)  # widen the race window
        return real_client(self, service, *args, **kwargs)

    monkeypatch.setattr(boto3.Session, "client", slow_client)
    cfg = EnvConfig(name="t", bucket="b")
    with ThreadPoolExecutor(max_workers=8) as pool:
        clients = list(pool.map(lambda _: get_client(cfg, "s3"), range(16)))
    assert len({id(c) for c in clients}) == 1
    assert created == ["s3"]


def test_slow_account_check_does_not_block_other_environments(aws, monkeypatch):
    from awsdatakit import session

    fast = EnvConfig(name="fast", bucket="b")
    get_client(fast, "s3")  # cached before the slow environment starts
    gate = threading.Event()
    real_verify = session._verify_account

    def slow_verify(cfg, sess):
        if cfg.name == "slow":
            gate.wait(5)
        real_verify(cfg, sess)

    monkeypatch.setattr(session, "_verify_account", slow_verify)
    worker = threading.Thread(target=get_client, args=(EnvConfig(name="slow", bucket="b"), "s3"))
    worker.start()
    time.sleep(0.05)  # let the slow environment take its lock
    started = time.perf_counter()
    get_client(fast, "s3")
    get_client(EnvConfig(name="other", bucket="b"), "s3")  # a new environment, built meanwhile
    elapsed = time.perf_counter() - started
    gate.set()
    worker.join(5)
    assert elapsed < 1
