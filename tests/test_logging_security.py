"""Security tests ensuring JWT tokens and Authorization headers never leak to logs."""

from __future__ import annotations

import json
from pathlib import Path

from wb_stocks_service.logging_setup import REDACTED, sanitize_headers, setup_logging

FAKE_JWT = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJhY2MiOjEsInVpZCI6MTIzNDU2Nzg5fQ.SignaturePart1234567890"


def test_sanitize_headers_masks_authorization_and_jwt() -> None:
    cleaned = sanitize_headers(
        {
            "Authorization": FAKE_JWT,
            "X-Custom-Token": "my-secret-value",
            "X-Echo": f"bearer {FAKE_JWT}",
            "Content-Type": "application/json",
        },
        extra_secrets=(FAKE_JWT,),
    )
    assert cleaned["Authorization"] == REDACTED
    assert cleaned["X-Custom-Token"] == REDACTED
    assert FAKE_JWT not in cleaned["X-Echo"]
    assert cleaned["Content-Type"] == "application/json"


def test_http_audit_and_service_logs_never_contain_secret(tmp_path: Path) -> None:
    svc_logger, http_audit = setup_logging(
        log_dir=tmp_path,
        secrets=(FAKE_JWT,),
    )
    try:
        svc_logger.info("Using token %s for debugging", FAKE_JWT)
        http_audit.log_exchange(
            method="PUT",
            url=f"https://marketplace-api.wildberries.ru/api/v3/stocks/100001?token={FAKE_JWT}",
            request_headers={"Authorization": FAKE_JWT, "Content-Type": "application/json"},
            request_body={"stocks": [{"chrtId": 1, "amount": 5}]},
            status_code=401,
            response_headers={"X-Request-Id": "req-1", "Set-Cookie": "sid=secret"},
            response_body=f"Invalid token {FAKE_JWT}",
            duration_ms=12.5,
            error=f"Auth failed with {FAKE_JWT}",
        )
    finally:
        http_audit.close()
        for h in list(svc_logger.handlers):
            svc_logger.removeHandler(h)
            h.close()

    service_text = (tmp_path / "service.log").read_text(encoding="utf-8")
    audit_text = (tmp_path / "http_audit.jsonl").read_text(encoding="utf-8")

    assert FAKE_JWT not in service_text
    assert REDACTED in service_text

    assert FAKE_JWT not in audit_text
    entry = json.loads(audit_text.strip().splitlines()[0])
    assert entry["request_headers"]["Authorization"] == REDACTED
    assert entry["response_headers"]["Set-Cookie"] == REDACTED
    assert REDACTED in entry["response_body"]
    assert REDACTED in entry["url"]
    assert REDACTED in entry["error"]

