"""Environment configuration.

Every public function in awsdatakit takes an ``env`` argument (a name such as ``"beta"`` or an
:class:`EnvConfig`). The config maps that name to the bucket, prefix, Glue database, query
workgroups and (optionally) the AWS account the environment must run in. Callers never pass raw
bucket names, so a function cannot be pointed at the wrong backend by accident.

Config sources, in order:
1. ``register_config(...)`` called in code.
2. A JSON file whose path is in ``AWSDATAKIT_CONFIG``.
"""

from __future__ import annotations

import json
import os
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

from .exceptions import ConfigError, InvalidKeyError

CONFIG_ENV_VAR = "AWSDATAKIT_CONFIG"


@dataclass(frozen=True)
class EnvConfig:
    """Everything needed to talk to one environment's backend."""

    name: str
    bucket: str
    region: str = "us-east-1"
    prefix: str = ""
    account_id: str | None = None  # if set, credentials are verified against it
    profile: str | None = None
    role_arn: str | None = None  # assumed before any client is created
    glue_database: str | None = None
    athena_workgroup: str = "primary"
    athena_output: str | None = None  # s3://... ; defaults to s3://bucket/prefix/_athena_results/
    redshift_workgroup: str | None = None  # serverless
    redshift_cluster_id: str | None = None  # provisioned
    redshift_database: str | None = None
    redshift_secret_arn: str | None = None
    redshift_db_user: str | None = None
    endpoint_url: str | None = None  # e.g. LocalStack
    tags: Mapping[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.name:
            raise ConfigError("EnvConfig.name is required")
        if not self.bucket:
            raise ConfigError(f"env '{self.name}': bucket is required")
        object.__setattr__(self, "prefix", self.prefix.strip("/"))

    # -- key handling -------------------------------------------------------------------------
    def resolve_key(self, key: str) -> str:
        """Return the full S3 key for a caller-relative ``key`` under this env's prefix.

        Rejects ``..`` segments, empty keys and backslashes, and strips leading slashes, so a
        relative key can never escape the environment prefix.
        """
        validate_relative_key(key)
        key = key.lstrip("/")
        return f"{self.prefix}/{key}" if self.prefix else key

    def strip_prefix(self, full_key: str) -> str:
        """Inverse of :meth:`resolve_key`."""
        if self.prefix and full_key.startswith(self.prefix + "/"):
            return full_key[len(self.prefix) + 1 :]
        return full_key

    def s3_uri(self, key: str = "") -> str:
        full = self.resolve_key(key) if key else self.prefix
        return f"s3://{self.bucket}/{full}" if full else f"s3://{self.bucket}"

    @property
    def athena_output_location(self) -> str:
        if self.athena_output:
            return self.athena_output
        base = f"s3://{self.bucket}/{self.prefix}/" if self.prefix else f"s3://{self.bucket}/"
        return f"{base}_athena_results/"


def validate_relative_key(key: str) -> None:
    if not key or not key.strip("/"):
        raise InvalidKeyError("S3 key must not be empty")
    if "\\" in key or "\x00" in key:
        raise InvalidKeyError(f"Invalid characters in key: {key!r}")
    if any(part == ".." for part in key.split("/")):
        raise InvalidKeyError(f"Key must not contain '..': {key!r}")


_REGISTRY: dict[str, EnvConfig] = {}


def register_config(*configs: EnvConfig, replace_existing: bool = True) -> None:
    for cfg in configs:
        if cfg.name in _REGISTRY and not replace_existing:
            raise ConfigError(f"env '{cfg.name}' already registered")
        _REGISTRY[cfg.name] = cfg


def clear_config() -> None:
    _REGISTRY.clear()


def load_config_file(path: str | os.PathLike[str]) -> dict[str, EnvConfig]:
    """Load ``{"envs": {"beta": {...}, "prod": {...}}}`` from JSON and register it."""
    try:
        data: Any = json.loads(Path(path).read_text())
    except (OSError, json.JSONDecodeError) as exc:
        raise ConfigError(f"Cannot read config file {path}: {exc}") from exc
    envs = data.get("envs") if isinstance(data, dict) else None
    if not isinstance(envs, dict) or not envs:
        raise ConfigError(f"{path}: expected top-level 'envs' object")
    loaded: dict[str, EnvConfig] = {}
    for name, raw in envs.items():
        try:
            loaded[name] = EnvConfig(name=name, **raw)
        except TypeError as exc:
            raise ConfigError(f"{path}: env '{name}': {exc}") from exc
    register_config(*loaded.values())
    return loaded


def get_env_config(env: str | EnvConfig) -> EnvConfig:
    """Resolve an env name (or pass-through an EnvConfig)."""
    if isinstance(env, EnvConfig):
        return env
    if env not in _REGISTRY:
        path = os.environ.get(CONFIG_ENV_VAR)
        if path:
            load_config_file(path)
    try:
        return _REGISTRY[env]
    except KeyError:
        known = ", ".join(sorted(_REGISTRY)) or "none"
        raise ConfigError(f"Unknown env '{env}'. Registered: {known}") from None


def with_overrides(cfg: EnvConfig, **changes: Any) -> EnvConfig:
    return replace(cfg, **changes)
