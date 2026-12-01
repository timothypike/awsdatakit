"""boto3 session and client factory, bound to an environment.

* Optional ``role_arn`` is assumed once; credentials refresh automatically.
* Optional ``account_id`` is verified with STS before the first client is handed out, so a
  developer with prod credentials loaded cannot silently run a "beta" job.
* Clients are cached per (env, service) and use adaptive retries.
"""

from __future__ import annotations

import threading
from typing import Any

import boto3
from botocore.config import Config
from botocore.credentials import RefreshableCredentials
from botocore.session import get_session as _get_botocore_session

from .config import EnvConfig, get_env_config
from .exceptions import EnvironmentMismatchError

_RETRY = Config(retries={"max_attempts": 10, "mode": "adaptive"}, user_agent_extra="awsdatakit/0.1")

_lock = threading.Lock()
_sessions: dict[str, boto3.Session] = {}
_clients: dict[tuple[str, str], Any] = {}


def _assumed_role_session(cfg: EnvConfig, base: boto3.Session) -> boto3.Session:
    sts = base.client("sts", region_name=cfg.region, endpoint_url=cfg.endpoint_url)

    def refresh() -> dict[str, Any]:
        creds = sts.assume_role(
            RoleArn=cfg.role_arn, RoleSessionName="awsdatakit", DurationSeconds=3600
        )["Credentials"]
        return {
            "access_key": creds["AccessKeyId"],
            "secret_key": creds["SecretAccessKey"],
            "token": creds["SessionToken"],
            "expiry_time": creds["Expiration"].isoformat(),
        }

    botocore_session = _get_botocore_session()
    botocore_session._credentials = RefreshableCredentials.create_from_metadata(  # noqa: SLF001
        metadata=refresh(), refresh_using=refresh, method="sts-assume-role"
    )
    return boto3.Session(botocore_session=botocore_session, region_name=cfg.region)


def _verify_account(cfg: EnvConfig, session: boto3.Session) -> None:
    if not cfg.account_id:
        return
    sts = session.client("sts", region_name=cfg.region, endpoint_url=cfg.endpoint_url)
    actual = sts.get_caller_identity()["Account"]
    if actual != cfg.account_id:
        raise EnvironmentMismatchError(
            f"env '{cfg.name}' expects account {cfg.account_id} but credentials are for {actual}"
        )


def get_session(env: str | EnvConfig) -> boto3.Session:
    cfg = get_env_config(env)
    with _lock:
        cached = _sessions.get(cfg.name)
        if cached is not None:
            return cached
        base = boto3.Session(profile_name=cfg.profile, region_name=cfg.region)
        session = _assumed_role_session(cfg, base) if cfg.role_arn else base
        _verify_account(cfg, session)
        _sessions[cfg.name] = session
        return session


def get_client(env: str | EnvConfig, service: str) -> Any:
    """Return a cached, retry-configured client for ``service`` in the given environment."""
    cfg = get_env_config(env)
    key = (cfg.name, service)
    with _lock:
        client = _clients.get(key)
    if client is not None:
        return client
    session = get_session(cfg)
    client = session.client(
        service, region_name=cfg.region, endpoint_url=cfg.endpoint_url, config=_RETRY
    )
    with _lock:
        return _clients.setdefault(key, client)


def reset_caches() -> None:
    """Drop cached sessions and clients (used by tests and after credential changes)."""
    with _lock:
        _sessions.clear()
        _clients.clear()
