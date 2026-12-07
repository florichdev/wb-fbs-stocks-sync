"""Unit & integration tests for WBClient (retries, 401 fail-fast, 409 bisection, warehouse guard)."""

from __future__ import annotations

import json
from pathlib import Path

import httpx
import pytest
from pydantic import SecretStr

from wb_stocks_service.config import Settings
from wb_stocks_service.logging_setup import HttpAuditLogger
from wb_stocks_service.wb_client import WBAuthError, WBClient, WBClientError, WBWarehouseError


def _make_settings(tmp_path: Path, **overrides) -> Settings:
    defaults = dict(
        wb_api_token=SecretStr("eyJhbGciOiJIUzI1NiJ9.eyJ1aWQiOjF9.sig1234567890"),
        wb_content_api_url="https://content.test",
        wb_marketplace_api_url="https://market.test",
        wb_common_api_url="https://common.test",
        wb_warehouse_name="Основной склад",
        wb_max_retries=3,
        wb_retry_base_delay_seconds=0.05,
        wb_batch_size=1000,
        log_dir=tmp_path / "logs",
        db_path=tmp_path / "state.db",
    )
    defaults.update(overrides)
    return Settings(_env_file=None, **defaults)


def test_resolve_warehouse_picks_only_main_warehouse(tmp_path: Path) -> None:
    def handler(req: httpx.Request) -> httpx.Response:
        assert req.url.path == "/api/v3/warehouses"
        return httpx.Response(
            200,
            json=[
                {"id": 100002, "name": "Склад Химки", "officeId": 797},
                {"id": 100001, "name": "Основной склад", "officeId": 681},
            ],
        )

    settings = _make_settings(tmp_path)
    audit = HttpAuditLogger(tmp_path / "logs" / "http.jsonl")
    try:
        with WBClient(settings, audit, transport=httpx.MockTransport(handler), sleep_fn=lambda _: None) as client:
            wh = client.resolve_warehouse()
            assert wh.id == 100001
            assert wh.name == "Основной склад"
    finally:
        audit.close()


def test_resolve_warehouse_blocks_id_name_mismatch(tmp_path: Path) -> None:
    def handler(_req: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json=[
                {"id": 100002, "name": "Склад Химки"},
                {"id": 100001, "name": "Основной склад"},
            ],
        )

    settings = _make_settings(tmp_path, wb_warehouse_id=100002, wb_warehouse_name="Основной склад")
    audit = HttpAuditLogger(tmp_path / "logs" / "http.jsonl")
    try:
        with WBClient(settings, audit, transport=httpx.MockTransport(handler), sleep_fn=lambda _: None) as client:
            with pytest.raises(WBWarehouseError):
                client.resolve_warehouse()
    finally:
        audit.close()


def test_empty_token_fails_fast_without_http_call(tmp_path: Path) -> None:
    calls = 0

    def handler(_req: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, json=[])

    settings = _make_settings(tmp_path, wb_api_token=SecretStr(""))
    audit = HttpAuditLogger(tmp_path / "logs" / "http.jsonl")
    try:
        with WBClient(settings, audit, transport=httpx.MockTransport(handler), sleep_fn=lambda _: None) as client:
            with pytest.raises(WBAuthError):
                client.list_warehouses()
            assert calls == 0
    finally:
        audit.close()


def test_401_fails_fast_without_retries(tmp_path: Path) -> None:
    calls = 0

    def handler(_req: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(401, json={"title": "unauthorized"})

    settings = _make_settings(tmp_path, wb_max_retries=4)
    audit = HttpAuditLogger(tmp_path / "logs" / "http.jsonl")
    try:
        with WBClient(settings, audit, transport=httpx.MockTransport(handler), sleep_fn=lambda _: None) as client:
            with pytest.raises(WBAuthError):
                client.list_warehouses()
            assert calls == 1
    finally:
        audit.close()


def test_429_and_503_retry_then_succeed(tmp_path: Path) -> None:
    responses = [
        httpx.Response(429, headers={"X-Ratelimit-Retry": "1"}, json={"title": "too many requests"}),
        httpx.Response(503, text="Service Unavailable"),
        httpx.Response(200, json=[{"id": 100001, "name": "Основной склад"}]),
    ]
    idx = 0
    slept: list[float] = []

    def handler(_req: httpx.Request) -> httpx.Response:
        nonlocal idx
        r = responses[idx]
        idx += 1
        return r

    settings = _make_settings(tmp_path, wb_max_retries=3)
    audit = HttpAuditLogger(tmp_path / "logs" / "http.jsonl")
    try:
        with WBClient(settings, audit, transport=httpx.MockTransport(handler), sleep_fn=slept.append) as client:
            wh = client.resolve_warehouse()
            assert wh.id == 100001
            assert idx == 3
            assert len(slept) == 2
            assert slept[0] >= 1.0
    finally:
        audit.close()


def test_500_exhausts_retries_without_infinite_loop(tmp_path: Path) -> None:
    calls = 0

    def handler(_req: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(500, text="Internal Error")

    settings = _make_settings(tmp_path, wb_max_retries=2)
    audit = HttpAuditLogger(tmp_path / "logs" / "http.jsonl")
    try:
        with WBClient(settings, audit, transport=httpx.MockTransport(handler), sleep_fn=lambda _: None) as client:
            with pytest.raises(WBClientError):
                client.list_warehouses()
            assert calls == 3  # 1 initial + 2 retries
    finally:
        audit.close()


def test_409_structured_error_isolates_bad_chrt_and_updates_valid(tmp_path: Path) -> None:
    applied: dict[int, int] = {}

    def handler(req: httpx.Request) -> httpx.Response:
        body = json.loads(req.content.decode("utf-8"))
        stocks = body["stocks"]
        # Verify payload uses chrtId (not sku!)
        assert all("chrtId" in s and "amount" in s and "sku" not in s for s in stocks)
        cids = [s["chrtId"] for s in stocks]
        if 200 in cids:
            return httpx.Response(
                409,
                json={"data": [{"chrtId": 200, "errors": ["chrtId not found"]}]},
            )
        for s in stocks:
            applied[s["chrtId"]] = s["amount"]
        return httpx.Response(204)

    settings = _make_settings(tmp_path)
    audit = HttpAuditLogger(tmp_path / "logs" / "http.jsonl")
    try:
        with WBClient(settings, audit, transport=httpx.MockTransport(handler), sleep_fn=lambda _: None) as client:
            ok, failed = client.update_stocks(100001, {100: 5, 200: 10, 300: 0})
            assert sorted(ok) == [100, 300]
            assert len(failed) == 1
            assert failed[0][0] == 200
            assert applied == {100: 5, 300: 0}
    finally:
        audit.close()


def test_400_unstructured_error_bisects_batch_and_isolates_single_bad_chrt(tmp_path: Path) -> None:
    applied: dict[int, int] = {}

    def handler(req: httpx.Request) -> httpx.Response:
        body = json.loads(req.content.decode("utf-8"))
        stocks = body["stocks"]
        cids = [s["chrtId"] for s in stocks]
        if 3 in cids:
            return httpx.Response(400, json={"code": "BadStock", "message": "Invalid item"})
        for s in stocks:
            applied[s["chrtId"]] = s["amount"]
        return httpx.Response(204)

    settings = _make_settings(tmp_path)
    audit = HttpAuditLogger(tmp_path / "logs" / "http.jsonl")
    try:
        with WBClient(settings, audit, transport=httpx.MockTransport(handler), sleep_fn=lambda _: None) as client:
            ok, failed = client.update_stocks(100001, {1: 10, 2: 20, 3: 30, 4: 40, 5: 50})
            assert sorted(ok) == [1, 2, 4, 5]
            assert len(failed) == 1
            assert failed[0][0] == 3
            assert applied == {1: 10, 2: 20, 4: 40, 5: 50}
    finally:
        audit.close()


def test_fetch_catalog_uses_ascending_pagination(tmp_path: Path) -> None:
    seen_sorts = []

    def handler(req: httpx.Request) -> httpx.Response:
        body = json.loads(req.content.decode("utf-8"))
        seen_sorts.append(body["settings"].get("sort"))
        cur = body["settings"]["cursor"]
        if "nmID" not in cur:
            return httpx.Response(
                200,
                json={
                    "cards": [
                        {"nmID": 1, "vendorCode": "V1", "title": "T1", "sizes": [{"chrtID": 11, "skus": ["111", "112"]}]},
                        {"nmID": 2, "vendorCode": "V2", "title": "T2", "sizes": [{"chrtID": 22, "skus": ["222"]}]},
                    ],
                    "cursor": {"updatedAt": "2026-12-01T00:00:00Z", "nmID": 2, "total": 2},
                },
            )
        return httpx.Response(
            200,
            json={
                "cards": [
                    {"nmID": 3, "vendorCode": "V3", "title": "T3", "sizes": [{"chrtID": 33, "skus": ["333"]}]},
                ],
                "cursor": {"updatedAt": "2026-12-02T00:00:00Z", "nmID": 3, "total": 1},
            },
        )

    settings = _make_settings(tmp_path)
    audit = HttpAuditLogger(tmp_path / "logs" / "http.jsonl")
    try:
        with WBClient(settings, audit, transport=httpx.MockTransport(handler), sleep_fn=lambda _: None) as client:
            cat = client.fetch_catalog(page_limit=2)
            assert cat.cards_count == 3
            assert cat.sku_to_chrt == {"111": 11, "112": 11, "222": 22, "333": 33}
            assert cat.chrt_to_skus[11] == ["111", "112"]
            assert all(s == {"ascending": True} for s in seen_sorts)
    finally:
        audit.close()
