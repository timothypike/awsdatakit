"""boto3 session and client factory, bound to an environment.

* Optional ``role_arn`` is assumed once; credentials refresh automatically.
* Optional ``account_id`` is verified with STS before the first client is handed out, so a
  developer with prod credentials loaded cannot silently run a "beta" job.
* Sessions and clients are cached per environment settings (name, region, profile, role,
  account, endpoint), so a changed config never reuses a stale client. Clients use adaptive
  retries.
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
# STS calls happen while a session is being built; fail fast instead of hanging for minutes.
_STS = Config(connect_timeout=5, read_timeout=10, retries={"max_attempts": 3, "mode": "standard"})

_SessionKey = tuple[str, str, str | None, str | None, str | None, str | None]

# _lock only guards the dicts and is never held during network calls. Building a session or a
# client happens under that environment's own lock, so one slow STS call doesn't block cached
# lookups or other environments. Lock order is always: environment lock, then _lock.
_lock = threading.Lock()
_env_locks: dict[_SessionKey, threading.Lock] = {}
_sessions: dict[_SessionKey, boto3.Session] = {}
_clients: dict[tuple[_SessionKey, str], Any] = {}


def _session_key(cfg: EnvConfig) -> _SessionKey:
    """Every setting that changes which credentials or endpoint a session uses."""
    return (cfg.name, cfg.region, cfg.profile, cfg.role_arn, cfg.account_id, cfg.endpoint_url)


def _env_lock(skey: _SessionKey) -> threading.Lock:
    with _lock:
        return _env_locks.setdefault(skey, threading.Lock())


def _assumed_role_session(cfg: EnvConfig, base: boto3.Session) -> boto3.Session:
    sts = base.client("sts", region_name=cfg.region, endpoint_url=cfg.endpoint_url, config=_STS)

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
    sts = session.client("sts", region_name=cfg.region, endpoint_url=cfg.endpoint_url, config=_STS)
    actual = sts.get_caller_identity()["Account"]
    if actual != cfg.account_id:
        raise EnvironmentMismatchError(
            f"env '{cfg.name}' expects account {cfg.account_id} but credentials are for {actual}"
        )


def get_session(env: str | EnvConfig) -> boto3.Session:
    cfg = get_env_config(env)
    skey = _session_key(cfg)
    with _lock:
        cached = _sessions.get(skey)
    if cached is not None:
        return cached
    with _env_lock(skey):
        with _lock:
            cached = _sessions.get(skey)
        if cached is not None:  # another thread built it while we waited
            return cached
        base = boto3.Session(profile_name=cfg.profile, region_name=cfg.region)
        session = _assumed_role_session(cfg, base) if cfg.role_arn else base
        _verify_account(cfg, session)
        with _lock:
            _sessions[skey] = session
        return session


def get_client(env: str | EnvConfig, service: str) -> Any:
    """Return a cached, retry-configured client for ``service`` in the given environment."""
    cfg = get_env_config(env)
    skey = _session_key(cfg)
    key = (skey, service)
    with _lock:
        client = _clients.get(key)
    if client is not None:
        return client
    session = get_session(cfg)  # takes the environment lock itself, so call it first
    with _env_lock(skey):
        # Clients are thread-safe, but creating them from a shared boto3 Session is not, so
        # one environment's clients are created one at a time (for example, as a thread pool
        # warms up).
        with _lock:
            client = _clients.get(key)
        if client is None:
            client = session.client(
                service, region_name=cfg.region, endpoint_url=cfg.endpoint_url, config=_RETRY
            )
            with _lock:
                _clients[key] = client
        return client


def reset_caches() -> None:
    """Drop cached sessions and clients (used by tests and after credential changes)."""
    with _lock:
        _sessions.clear()
        _clients.clear()
        _env_locks.clear()
