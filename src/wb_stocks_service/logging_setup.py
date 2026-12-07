"""Structured logging with strict secret/token redaction and rotation."""

from __future__ import annotations

import json
import logging
import re
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any, Mapping, Optional

SENSITIVE_HEADER_KEYS = frozenset(
    {"authorization", "proxy-authorization", "x-api-key", "cookie", "set-cookie", "token"}
)
JWT_PATTERN = re.compile(r"eyJ[A-Za-z0-9_-]{8,}\.eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}")
REDACTED = "***REDACTED***"


def redact_text(text: str, extra_secrets: tuple[str, ...] = ()) -> str:
    """Remove JWTs and any explicitly registered secrets from arbitrary text."""
    if not text:
        return text
    cleaned = JWT_PATTERN.sub(REDACTED, text)
    for secret in extra_secrets:
        if secret and len(secret) >= 6:
            cleaned = cleaned.replace(secret, REDACTED)
    return cleaned


def sanitize_headers(
    headers: Mapping[str, Any], extra_secrets: tuple[str, ...] = ()
) -> dict[str, str]:
    """Return a copy of HTTP headers with Authorization and sensitive keys masked."""
    result: dict[str, str] = {}
    for k, v in headers.items():
        key_str = str(k)
        if key_str.lower() in SENSITIVE_HEADER_KEYS or "token" in key_str.lower() or "secret" in key_str.lower():
            result[key_str] = REDACTED
        else:
            result[key_str] = redact_text(str(v), extra_secrets=extra_secrets)
    return result


class SecretRedactingFilter(logging.Filter):
    """Logging filter that scrubs JWTs and configured secrets from log messages."""

    def __init__(self, secrets: tuple[str, ...] = ()) -> None:
        super().__init__()
        self._secrets = tuple(s for s in secrets if s)

    def filter(self, record: logging.LogRecord) -> bool:
        if isinstance(record.msg, str):
            record.msg = redact_text(record.msg, self._secrets)
        if record.args:
            if isinstance(record.args, tuple):
                record.args = tuple(
                    redact_text(a, self._secrets) if isinstance(a, str) else a
                    for a in record.args
                )
            elif isinstance(record.args, dict):
                record.args = {
                    k: redact_text(v, self._secrets) if isinstance(v, str) else v
                    for k, v in record.args.items()
                }
        return True


class HttpAuditLogger:
    """Dedicated rotating JSONL logger for WB API HTTP requests and responses."""

    MAX_BODY_CHARS = 32_768

    def __init__(
        self,
        log_path: Path,
        max_bytes: int = 5 * 1024 * 1024,
        backup_count: int = 5,
        secrets: tuple[str, ...] = (),
    ) -> None:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        self._secrets = tuple(s for s in secrets if s)
        self._logger = logging.getLogger(f"wb_http_audit.{log_path.resolve()}")
        self._logger.setLevel(logging.INFO)
        self._logger.propagate = False
        # Clear existing handlers in case of re-init in tests
        for h in list(self._logger.handlers):
            self._logger.removeHandler(h)
            h.close()
        handler = RotatingFileHandler(
            filename=str(log_path),
            maxBytes=max_bytes,
            backupCount=backup_count,
            encoding="utf-8",
        )
        handler.setFormatter(logging.Formatter("%(message)s"))
        self._logger.addHandler(handler)

    def _safe_body(self, body: Any) -> Any:
        if body is None:
            return None
        if isinstance(body, (dict, list)):
            try:
                raw = json.dumps(body, ensure_ascii=False)
            except Exception:
                raw = str(body)
        else:
            raw = str(body)
        raw = redact_text(raw, self._secrets)
        if len(raw) > self.MAX_BODY_CHARS:
            return raw[: self.MAX_BODY_CHARS] + f"... [TRUNCATED total={len(raw)} chars]"
        return raw

    def log_exchange(
        self,
        *,
        method: str,
        url: str,
        request_headers: Mapping[str, Any],
        request_body: Any,
        status_code: Optional[int],
        response_headers: Mapping[str, Any],
        response_body: Any,
        duration_ms: float,
        attempt: int = 1,
        error: Optional[str] = None,
    ) -> None:
        entry = {
            "ts": datetime.now(timezone.utc).isoformat(),
            "method": method,
            "url": redact_text(url, self._secrets),
            "attempt": attempt,
            "duration_ms": round(duration_ms, 2),
            "request_headers": sanitize_headers(request_headers, self._secrets),
            "request_body": self._safe_body(request_body),
            "status_code": status_code,
            "response_headers": sanitize_headers(response_headers, self._secrets),
            "response_body": self._safe_body(response_body),
            "error": redact_text(error, self._secrets) if error else None,
        }
        self._logger.info(json.dumps(entry, ensure_ascii=False))

    def close(self) -> None:
        for h in list(self._logger.handlers):
            self._logger.removeHandler(h)
            h.close()


def setup_logging(
    log_dir: Path,
    max_bytes: int = 5 * 1024 * 1024,
    backup_count: int = 5,
    secrets: tuple[str, ...] = (),
    level: int = logging.INFO,
) -> tuple[logging.Logger, HttpAuditLogger]:
    """Configure root service logger and rotating HTTP audit logger."""
    log_dir.mkdir(parents=True, exist_ok=True)
    redactor = SecretRedactingFilter(secrets)

    service_logger = logging.getLogger("wb_stocks_service")
    service_logger.setLevel(level)
    service_logger.propagate = False
    for h in list(service_logger.handlers):
        service_logger.removeHandler(h)
        h.close()

    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s")

    file_handler = RotatingFileHandler(
        filename=str(log_dir / "service.log"),
        maxBytes=max_bytes,
        backupCount=backup_count,
        encoding="utf-8",
    )
    file_handler.setFormatter(fmt)
    file_handler.addFilter(redactor)

    console_handler = logging.StreamHandler()
    console_handler.setFormatter(fmt)
    console_handler.addFilter(redactor)

    service_logger.addHandler(file_handler)
    service_logger.addHandler(console_handler)

    http_audit = HttpAuditLogger(
        log_path=log_dir / "http_audit.jsonl",
        max_bytes=max_bytes,
        backup_count=backup_count,
        secrets=secrets,
    )
    return service_logger, http_audit

