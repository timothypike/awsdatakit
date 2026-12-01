"""Lambda handler scaffolding: env resolution, structured logs, uniform error handling."""

from __future__ import annotations

import functools
import json
import logging
import os
import time
import urllib.parse
from collections.abc import Callable
from typing import Any

from .config import EnvConfig, get_env_config
from .exceptions import ConfigError, DataKitError

ENV_VAR = "DATAKIT_ENV"
Handler = Callable[[Any, Any, EnvConfig], Any]


class _JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {"level": record.levelname, "msg": record.getMessage(), "logger": record.name}
        payload.update(getattr(record, "ctx", {}))
        if record.exc_info:
            payload["exc"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def get_logger(name: str = "awsdatakit") -> logging.Logger:
    log = logging.getLogger(name)
    if not any(isinstance(h.formatter, _JsonFormatter) for h in log.handlers):
        handler = logging.StreamHandler()
        handler.setFormatter(_JsonFormatter())
        log.handlers[:] = [handler]
        log.propagate = False
    log.setLevel(os.environ.get("LOG_LEVEL", "INFO"))
    return log


def lambda_handler(
    fn: Handler | None = None, *, env_var: str = ENV_VAR, http: bool = False
) -> Any:
    """Wrap ``fn(event, context, cfg)``.

    * ``cfg`` is resolved from the ``DATAKIT_ENV`` environment variable (set it in the CDK stack),
      so the deployed function can only touch the backend it was deployed for.
    * Each invocation logs start/finish with request id and duration as JSON.
    * With ``http=True`` the result is wrapped as an API Gateway proxy response and
      DataKitErrors map to 4xx/5xx; otherwise exceptions are logged and re-raised so Lambda
      retries and DLQs behave normally.
    """

    def decorator(func: Handler) -> Callable[[Any, Any], Any]:
        @functools.wraps(func)
        def wrapper(event: Any, context: Any) -> Any:
            log = get_logger()
            rid = getattr(context, "aws_request_id", "local")
            name = os.environ.get(env_var)
            if not name:
                raise ConfigError(f"{env_var} is not set on this function")
            cfg = get_env_config(name)
            ctx = {"ctx": {"request_id": rid, "env": cfg.name}}
            start = time.perf_counter()
            log.info("invocation started", extra=ctx)
            try:
                result = func(event, context, cfg)
            except Exception as exc:
                log.exception("invocation failed", extra=ctx)
                if not http:
                    raise
                status = 400 if isinstance(exc, DataKitError) else 500
                return _response(status, {"error": str(exc) if status == 400 else "internal error"})
            ms = round((time.perf_counter() - start) * 1000)
            log.info("invocation finished", extra={"ctx": {**ctx["ctx"], "duration_ms": ms}})
            return _response(200, result) if http else result

        return wrapper

    return decorator(fn) if fn is not None else decorator


def _response(status: int, body: Any) -> dict[str, Any]:
    return {
        "statusCode": status,
        "headers": {"Content-Type": "application/json"},
        "body": json.dumps(body, default=str),
    }


def extract_s3_records(event: dict[str, Any]) -> list[tuple[str, str]]:
    """Return ``(bucket, key)`` pairs from an S3 notification, also unwrapping SQS/SNS envelopes."""
    pairs: list[tuple[str, str]] = []
    for rec in event.get("Records", []):
        if "s3" in rec:
            pairs.append((
                rec["s3"]["bucket"]["name"],
                urllib.parse.unquote_plus(rec["s3"]["object"]["key"]),
            ))
        elif "body" in rec:  # SQS carrying an S3 (or SNS-wrapped S3) notification
            inner = json.loads(rec["body"])
            if "Message" in inner:
                inner = json.loads(inner["Message"])
            pairs.extend(extract_s3_records(inner))
    return pairs
