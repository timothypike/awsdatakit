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
from .exceptions import ConfigError, InvalidKeyError, ObjectExistsError, SchemaMismatchError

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
    * Each invocation logs JSON lines: "invocation started", then "invocation finished" or
      "invocation failed" (with the traceback), each with the request id and environment, and
      the duration on the last line.
    * With ``http=True`` the result is wrapped as an API Gateway proxy response, and every error,
      including a missing environment, maps to a status code by :func:`_http_error`. Otherwise
      exceptions are logged and re-raised so Lambda retries and dead-letter queues behave
      normally.
    """

    def decorator(func: Handler) -> Callable[[Any, Any], Any]:
        @functools.wraps(func)
        def wrapper(event: Any, context: Any) -> Any:
            log = get_logger()
            ctx: dict[str, Any] = {"request_id": getattr(context, "aws_request_id", "local")}
            start = time.perf_counter()
            try:
                name = os.environ.get(env_var)
                if not name:
                    raise ConfigError(f"{env_var} is not set on this function")
                cfg = get_env_config(name)
                ctx["env"] = cfg.name
                log.info("invocation started", extra={"ctx": ctx})
                result = func(event, context, cfg)
                response = _response(200, result) if http else result
            except Exception as exc:
                ctx["duration_ms"] = round((time.perf_counter() - start) * 1000)
                log.exception("invocation failed", extra={"ctx": ctx})
                if not http:
                    raise
                status, message = _http_error(exc)
                return _response(status, {"error": message})
            ctx["duration_ms"] = round((time.perf_counter() - start) * 1000)
            log.info("invocation finished", extra={"ctx": ctx})
            return response

        return wrapper

    return decorator(fn) if fn is not None else decorator


def _http_error(exc: Exception) -> tuple[int, str]:
    """Status code and client-safe message for an error raised under ``http=True``.

    Only errors about the caller's input are 4xx. A bad key echoes the key, and schema drift
    lists the mismatched columns, which includes the expected schema; don't use ``http=True``
    where the schema itself is confidential. An existing object gets a fixed message with no
    bucket or key. Everything else, including config, account and query errors, is a generic
    500, so bucket names, account IDs and SQL errors never reach the client. The full error is
    logged.
    """
    if isinstance(exc, InvalidKeyError):
        return 400, str(exc)
    if isinstance(exc, SchemaMismatchError):
        return 422, str(exc)
    if isinstance(exc, ObjectExistsError):
        return 409, "object already exists"
    return 500, "internal error"


def _response(status: int, body: Any) -> dict[str, Any]:
    return {
        "statusCode": status,
        "headers": {"Content-Type": "application/json"},
        "body": json.dumps(body, default=str),
    }


def extract_s3_records(event: dict[str, Any]) -> list[tuple[str, str]]:
    """Return ``(bucket, key)`` pairs from an S3 notification.

    Accepts S3 events delivered directly, through SNS, through SQS, or through SNS then SQS.
    Only object-created events are returned: deletes, tagging and other S3 events, and records
    of other kinds such as the ``s3:TestEvent`` S3 sends when notifications are set up, yield
    nothing.
    """
    pairs: list[tuple[str, str]] = []
    for rec in event.get("Records", []):
        if "s3" in rec:
            if not rec.get("eventName", "ObjectCreated:").startswith("ObjectCreated:"):
                continue
            pairs.append((
                rec["s3"]["bucket"]["name"],
                urllib.parse.unquote_plus(rec["s3"]["object"]["key"]),
            ))
        elif "Sns" in rec:  # SNS subscription carrying an S3 notification
            pairs.extend(extract_s3_records(json.loads(rec["Sns"]["Message"])))
        elif "body" in rec:  # SQS carrying an S3 (or SNS-wrapped S3) notification
            inner = json.loads(rec["body"])
            if "Message" in inner:
                inner = json.loads(inner["Message"])
            pairs.extend(extract_s3_records(inner))
    return pairs
