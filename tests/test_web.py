"""Tests for FastAPI dashboard and operator API endpoints."""

from __future__ import annotations

from pathlib import Path

from fastapi.testclient import TestClient
from pydantic import SecretStr

from tests.test_sync_engine import FakeWBSandbox, _build_engine
from wb_stocks_service.models import RunStatus
from wb_stocks_service.web import create_app


def test_web_dashboard_status_sync_and_confirm(tmp_path: Path) -> None:
    csv_path = tmp_path / "stocks.csv"
    # 55 items dropping to 0 -> triggers NEEDS_CONFIRMATION first, then operator confirms via POST /api/confirm
    lines = ["баркод;остаток"] + [f"200000000{i:04d};0" for i in range(55)]
    csv_path.write_text("\n".join(lines) + "\n", encoding="utf-8")

    cards = [
        {"nmID": i + 1, "sizes": [{"chrtID": 2000 + i, "skus": [f"200000000{i:04d}"]}]}
        for i in range(55)
    ]
    main_stocks = {2000 + i: 15 for i in range(55)}
    sandbox = FakeWBSandbox(cards=cards, main_stocks=main_stocks, other_stocks={})

    settings, audit, storage, wb_client, engine = _build_engine(tmp_path, csv_path, sandbox)
    app = create_app(settings=settings, storage=storage, engine=engine)

    try:
        with TestClient(app) as tc:
            # Dashboard HTML loads cleanly
            r_html = tc.get("/")
            assert r_html.status_code == 200
            assert "WB FBS Stocks Sync" in r_html.text

            # Health endpoint before first run
            r_health = tc.get("/health")
            assert r_health.status_code == 200
            assert r_health.json()["status"] == "ok"

            # Status endpoint exposes only filenames, not full server paths
            r_status = tc.get("/api/status")
            assert r_status.status_code == 200
            cfg = r_status.json()["config"]
            assert cfg["stocks_csv_path"] == "stocks.csv"
            assert str(tmp_path) not in cfg["stocks_csv_path"]
            assert cfg["marking_codes_path"] in (None, "marking_codes.txt")

            # Trigger sync -> hits Circuit Breaker
            r_sync = tc.post("/api/sync")
            assert r_sync.status_code == 200
            run1 = r_sync.json()["run"]
            assert run1["status"] == RunStatus.NEEDS_CONFIRMATION.value
            assert run1["updated_count"] == 0

            # Confirm via Web API -> applies all 55 updates
            r_conf = tc.post("/api/confirm")
            assert r_conf.status_code == 200
            run2 = r_conf.json()["run"]
            assert run2["status"] == RunStatus.OK.value
            assert run2["updated_count"] == 55

            # Run history & detail endpoints
            r_runs = tc.get("/api/runs")
            assert r_runs.status_code == 200
            assert len(r_runs.json()["runs"]) == 2

            r_detail = tc.get(f"/api/runs/{run2['run_id']}")
            assert r_detail.status_code == 200
            assert r_detail.json()["run"]["updated_count"] == 55

            assert tc.get("/api/runs/99999").status_code == 404
    finally:
        wb_client.close()
        audit.close()


def test_web_api_key_auth_enforced(tmp_path: Path) -> None:
    csv_path = tmp_path / "stocks.csv"
    csv_path.write_text("баркод;остаток\n2000000000001;5\n", encoding="utf-8")
    cards = [{"nmID": 1, "sizes": [{"chrtID": 2000, "skus": ["2000000000001"]}]}]
    sandbox = FakeWBSandbox(cards=cards, main_stocks={2000: 1}, other_stocks={})

    settings, audit, storage, wb_client, engine = _build_engine(tmp_path, csv_path, sandbox)
    settings.web_api_key = SecretStr("test-secret-api-key")
    app = create_app(settings=settings, storage=storage, engine=engine)

    try:
        with TestClient(app) as tc:
            # Public health and dashboard shell stay reachable
            assert tc.get("/health").status_code == 200
            assert tc.get("/").status_code == 200

            # All /api/* endpoints reject missing or wrong credentials
            assert tc.get("/api/status").status_code == 401
            assert tc.get("/api/runs").status_code == 401
            assert tc.post("/api/sync").status_code == 401
            assert tc.post("/api/confirm").status_code == 401
            assert tc.get("/api/status", headers={"Authorization": "Bearer wrong"}).status_code == 401
            assert tc.post("/api/sync", headers={"X-API-Key": "wrong"}).status_code == 401

            # Valid Bearer and X-API-Key headers are accepted
            r_status = tc.get("/api/status", headers={"Authorization": "Bearer test-secret-api-key"})
            assert r_status.status_code == 200
            r_sync = tc.post("/api/sync", headers={"X-API-Key": "test-secret-api-key"})
            assert r_sync.status_code == 200
            assert r_sync.json()["run"]["updated_count"] == 1
    finally:
        wb_client.close()
        audit.close()

