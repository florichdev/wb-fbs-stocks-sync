"""Integration tests for SyncEngine covering multi-warehouse sync, order subtraction, Chestny ZNAK, and safety guards."""

from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional

import httpx
from pydantic import SecretStr

from wb_stocks_service.config import Settings
from wb_stocks_service.logging_setup import HttpAuditLogger
from wb_stocks_service.models import IssueCategory, RunStatus
from wb_stocks_service.storage import StateStorage
from wb_stocks_service.sync_engine import SyncEngine
from wb_stocks_service.wb_client import WBClient


class FakeWBSandbox:
    """In-memory mock of WB Content + Marketplace APIs (stocks, orders, supplies, sgtin meta)."""

    def __init__(
        self,
        cards: list[dict],
        main_stocks: dict[int, int],
        other_stocks: dict[int, int],
        orders: Optional[list[dict]] = None,
        order_statuses: Optional[dict[int, tuple[str, str]]] = None,
        fail_auth: bool = False,
    ) -> None:
        self.cards = cards
        self.warehouses = {
            100002: {"id": 100002, "name": "Склад Химки", "stocks": dict(other_stocks)},
            100001: {"id": 100001, "name": "Основной склад", "stocks": dict(main_stocks)},
        }
        self.orders: list[dict] = list(orders or [])
        self.order_statuses: dict[int, tuple[str, str]] = dict(order_statuses or {})
        self.supplies: dict[str, dict] = {}
        self.order_sgtins: dict[int, list[str]] = {}
        self._supply_seq = 1
        self.fail_auth = fail_auth
        self.put_calls: list[tuple[int, list[dict]]] = []

    def transport(self) -> httpx.MockTransport:
        def handler(req: httpx.Request) -> httpx.Response:
            if self.fail_auth:
                return httpx.Response(401, json={"title": "unauthorized"})

            path = req.url.path
            if path == "/api/v3/warehouses" and req.method == "GET":
                return httpx.Response(
                    200,
                    json=[{"id": w["id"], "name": w["name"]} for w in self.warehouses.values()],
                )

            if path == "/content/v2/get/cards/list" and req.method == "POST":
                return httpx.Response(
                    200,
                    json={"cards": self.cards, "cursor": {"total": len(self.cards)}},
                )

            if path == "/api/v3/orders/new" and req.method == "GET":
                new_list = [
                    o for o in self.orders
                    if self.order_statuses.get(o["id"], ("new", "waiting"))[0] == "new"
                ]
                return httpx.Response(200, json={"orders": new_list})

            if path == "/api/v3/orders" and req.method == "GET":
                return httpx.Response(200, json={"next": 0, "orders": self.orders})

            if path == "/api/v3/orders/status" and req.method == "POST":
                body = json.loads(req.content.decode("utf-8"))
                out = []
                for oid in body.get("orders", []):
                    sup_st, wb_st = self.order_statuses.get(oid, ("new", "waiting"))
                    out.append({"id": oid, "supplierStatus": sup_st, "wbStatus": wb_st})
                return httpx.Response(200, json={"orders": out})

            if path == "/api/v3/supplies" and req.method == "POST":
                body = json.loads(req.content.decode("utf-8"))
                sid = f"WB-GI-{self._supply_seq:07d}"
                self._supply_seq += 1
                self.supplies[sid] = {"id": sid, "name": body.get("name", ""), "orders": []}
                return httpx.Response(201, json={"id": sid})

            if path.startswith("/api/marketplace/v3/supplies/") and path.endswith("/orders") and req.method == "PATCH":
                sid = path.split("/")[5]
                body = json.loads(req.content.decode("utf-8"))
                if sid not in self.supplies:
                    return httpx.Response(404, json={"code": "NotFound"})
                for oid in body.get("orders", []):
                    self.supplies[sid]["orders"].append(oid)
                    self.order_statuses[oid] = ("confirm", "waiting")
                return httpx.Response(204)

            if path.startswith("/api/v3/orders/") and path.endswith("/meta/sgtin") and req.method == "PUT":
                oid = int(path.split("/")[4])
                body = json.loads(req.content.decode("utf-8"))
                sup_st, _ = self.order_statuses.get(oid, ("new", "waiting"))
                if sup_st != "confirm":
                    return httpx.Response(409, json={"code": "OrderNotConfirmed"})
                self.order_sgtins[oid] = list(body.get("sgtins", []))
                return httpx.Response(204)

            if path == "/api/marketplace/v3/orders/meta" and req.method == "POST":
                body = json.loads(req.content.decode("utf-8"))
                out = []
                by_id = {o["id"]: o for o in self.orders}
                for oid in body.get("orders", []):
                    o = by_id.get(oid, {})
                    details = []
                    if "sgtin" in (o.get("requiredMeta") or []):
                        attached = self.order_sgtins.get(oid)
                        details.append(
                            {
                                "key": "sgtin",
                                "value": attached if attached else None,
                                "decision": "filled" if attached else "required",
                            }
                        )
                    out.append({"id": oid, "metaDetails": details})
                return httpx.Response(200, json={"orders": out})

            if path.startswith("/api/v3/stocks/"):
                wh_id = int(path.rsplit("/", 1)[1])
                wh = self.warehouses[wh_id]
                body = json.loads(req.content.decode("utf-8"))
                if req.method == "POST":
                    chrt_ids = body["chrtIds"]
                    return httpx.Response(
                        200,
                        json={
                            "stocks": [
                                {"chrtId": cid, "amount": wh["stocks"][cid]}
                                for cid in chrt_ids
                                if cid in wh["stocks"]
                            ]
                        },
                    )
                if req.method == "PUT":
                    stocks = body["stocks"]
                    self.put_calls.append((wh_id, stocks))
                    for item in stocks:
                        wh["stocks"][int(item["chrtId"])] = int(item["amount"])
                    return httpx.Response(204)

            return httpx.Response(404, text=f"Unhandled {req.method} {path}")

        return httpx.MockTransport(handler)


def _build_engine(tmp_path: Path, csv_path: Path, sandbox: FakeWBSandbox, **overrides):
    defaults = dict(
        wb_api_token=SecretStr("eyJhbGciOiJIUzI1NiJ9.eyJ1aWQiOjF9.sig1234567890"),
        wb_content_api_url="https://content.test",
        wb_marketplace_api_url="https://market.test",
        wb_common_api_url="https://common.test",
        wb_warehouse_name="Основной склад",
        stocks_csv_path=csv_path,
        marking_codes_path=None,
        file_stability_check_seconds=0.0,
        wb_retry_base_delay_seconds=0.05,
        db_path=tmp_path / "state.db",
        log_dir=tmp_path / "logs",
    )
    defaults.update(overrides)
    settings = Settings(_env_file=None, **defaults)
    audit = HttpAuditLogger(tmp_path / "logs" / "http.jsonl")
    storage = StateStorage(settings.db_path)
    client = WBClient(settings, audit, transport=sandbox.transport(), sleep_fn=lambda _: None)
    engine = SyncEngine(settings, client, storage, verify_after_put=True)
    return settings, audit, storage, client, engine


def test_full_sync_rules_multi_sku_missing_and_second_warehouse_untouched(tmp_path: Path) -> None:
    csv_path = tmp_path / "stocks.csv"
    csv_path.write_text(
        "баркод;остаток\n"
        "1001;50\n"
        "1002;20\n"
        "2001;30\n"
        "2002;45\n"
        "3001;10\n"
        "3002;н/д\n"
        "4001;-2\n"
        "5001;10\n"
        "5001;99\n"
        "9999;15\n",
        encoding="utf-8",
    )

    cards = [
        {"nmID": 1, "sizes": [{"chrtID": 100, "skus": ["1001"]}, {"chrtID": 102, "skus": ["1002"]}]},
        {"nmID": 2, "sizes": [{"chrtID": 200, "skus": ["2001", "2002"]}]},
        {"nmID": 3, "sizes": [{"chrtID": 300, "skus": ["3001", "3002"]}]},
        {"nmID": 4, "sizes": [{"chrtID": 400, "skus": ["4001"]}, {"chrtID": 500, "skus": ["5001"]}]},
        {"nmID": 6, "sizes": [{"chrtID": 600, "skus": ["6001"]}]},
    ]
    sandbox = FakeWBSandbox(
        cards=cards,
        main_stocks={100: 10, 102: 20, 200: 5, 300: 88, 400: 7, 500: 12, 600: 77},
        other_stocks={100: 999, 200: 888, 600: 777},
    )

    _, audit, _, client, engine = _build_engine(tmp_path, csv_path, sandbox)
    try:
        report = engine.run_once()
        assert report.status == RunStatus.OK
        assert report.warehouse_id == 100001
        assert report.updated_count == 2
        assert report.unchanged_count == 1
        assert report.multi_sku_aggregated == 1
        assert report.not_in_wb_count == 1
        assert report.invalid_rows_count == 2
        assert report.conflicting_duplicates_count == 2

        main = sandbox.warehouses[100001]["stocks"]
        assert main[100] == 50
        assert main[102] == 20
        assert main[200] == 75
        assert main[300] == 88
        assert main[400] == 7
        assert main[500] == 12
        assert main[600] == 77

        assert all(wh_id == 100001 for wh_id, _ in sandbox.put_calls)
        assert sandbox.warehouses[100002]["stocks"] == {100: 999, 200: 888, 600: 777}
    finally:
        client.close()
        audit.close()


def test_multi_warehouse_order_subtraction_and_chestny_znak(tmp_path: Path) -> None:
    csv_path = tmp_path / "stocks.csv"
    csv_path.write_text(
        "баркод;склад;остаток\n"
        "4600000001011;Основной;10\n"
        "4600000001028;Основной;1\n"   # 2 active orders -> 1 - 2 = -1 -> clamped to 0!
        "4600000001035;Основной;20\n"
        "4600000001011;Химки;30\n",
        encoding="utf-8",
    )
    kiz_path = tmp_path / "marking_codes.txt"
    kiz_path.write_bytes(
        b"010460000000102821DEMO02DEF5678\x1d93Z3W4\n"   # matches 4600000001028 (DEMO-102 L)
        b"010460000000104221DEMO04JKL3456\x1d93M7N8\n"   # unrelated SKU DEMO-104 -> must NOT be used!
        b"010460000000101121DEMO01ABC1234\x1d93X1Y2\n"   # matches 4600000001011 (DEMO-101 S)
    )

    cards = [
        {
            "nmID": 1,
            "vendorCode": "DEMO-101",
            "sizes": [{"chrtID": 671, "skus": ["4600000001011"]}],
        },
        {
            "nmID": 2,
            "vendorCode": "DEMO-102",
            "sizes": [
                {"chrtID": 562, "skus": ["4600000001028"]},
                {"chrtID": 792, "skus": ["4600000001035"]},
            ],
        },
    ]
    orders = [
        # Active new marked order on Основной (has matching KIZ!)
        {"id": 501, "warehouseId": 100001, "chrtId": 671, "skus": ["4600000001011"], "article": "DEMO-101", "requiredMeta": ["sgtin"]},
        # Active new marked order on Основной (NO matching KIZ -> must NOT use wrong KIZ!)
        {"id": 502, "warehouseId": 100001, "chrtId": 792, "skus": ["4600000001035"], "article": "DEMO-102", "requiredMeta": ["sgtin"]},
        # Active new marked order on Основной (has matching KIZ!)
        {"id": 503, "warehouseId": 100001, "chrtId": 562, "skus": ["4600000001028"], "article": "DEMO-102", "requiredMeta": ["sgtin"]},
        # Active confirm order on Основной for chrt 562 -> 2 active orders total (1 - 2 -> clamp 0!)
        {"id": 504, "warehouseId": 100001, "chrtId": 562, "skus": ["4600000001028"], "article": "DEMO-102", "requiredMeta": []},
        # Complete (shipped) order on Основной for chrt 671 -> must NOT be subtracted!
        {"id": 505, "warehouseId": 100001, "chrtId": 671, "skus": ["4600000001011"], "article": "DEMO-101", "requiredMeta": []},
        # Canceled order on Основной for chrt 671 -> must NOT be subtracted!
        {"id": 506, "warehouseId": 100001, "chrtId": 671, "skus": ["4600000001011"], "article": "DEMO-101", "requiredMeta": []},
        # Active new order on Химки for chrt 671 (30 - 1 = 29, isolated from Основной!)
        {"id": 507, "warehouseId": 100002, "chrtId": 671, "skus": ["4600000001011"], "article": "DEMO-101", "requiredMeta": []},
    ]
    order_statuses = {
        501: ("new", "waiting"),
        502: ("new", "waiting"),
        503: ("new", "waiting"),
        504: ("confirm", "waiting"),
        505: ("complete", "sorted"),
        506: ("cancel", "canceled"),
        507: ("new", "waiting"),
    }

    sandbox = FakeWBSandbox(
        cards=cards,
        main_stocks={671: 100, 562: 100, 792: 100},
        other_stocks={671: 100},
        orders=orders,
        order_statuses=order_statuses,
    )
    _, audit, storage, client, engine = _build_engine(
        tmp_path, csv_path, sandbox, marking_codes_path=kiz_path
    )
    try:
        r1 = engine.run_once()
        # WARNING because order 502 has no matching KIZ code
        assert r1.status == RunStatus.WARNING
        assert r1.marking_orders_processed == 2
        assert r1.active_orders_subtracted == 5  # 501, 502, 503, 504 on Main + 507 on Khimki

        # Verify per-warehouse net stocks
        assert sandbox.warehouses[100001]["stocks"][671] == 9   # 10 - 1 (505 complete & 506 cancel ignored!)
        assert sandbox.warehouses[100001]["stocks"][562] == 0   # 1 - 2 clamped to 0!
        assert sandbox.warehouses[100001]["stocks"][792] == 19  # 20 - 1
        assert sandbox.warehouses[100002]["stocks"][671] == 29  # 30 - 1 (isolated on Химки!)

        # Verify Chestny ZNAK assignments: strictly matched by EAN-13, order 502 untouched!
        assert 501 in sandbox.order_sgtins
        assert sandbox.order_sgtins[501] == ["010460000000101121DEMO01ABC1234\x1d93X1Y2"]
        assert 503 in sandbox.order_sgtins
        assert sandbox.order_sgtins[503] == ["010460000000102821DEMO02DEF5678\x1d93Z3W4"]
        assert 502 not in sandbox.order_sgtins

        # Verify supply contains ONLY 501 and 503 (not 502 without KIZ!)
        assert len(sandbox.supplies) == 1
        only_supply = next(iter(sandbox.supplies.values()))
        assert sorted(only_supply["orders"]) == [501, 503]

        # Verify issues logged for missing KIZ and oversell clamp
        cats = {i.category for i in r1.issues}
        assert IssueCategory.MISSING_MARKING_CODE in cats
        assert IssueCategory.OVERSELL_CLAMPED in cats

        # Second cycle is completely idempotent (0 stock updates, 0 duplicate KIZ assignments!)
        r2 = engine.run_once()
        assert r2.updated_count == 0
        assert r2.marking_orders_processed == 0
        assert len(storage.list_marking_assignments()) == 2
    finally:
        client.close()
        audit.close()


def test_stale_file_freezes_wb_never_sets_1(tmp_path: Path) -> None:
    csv_path = tmp_path / "stocks.csv"
    csv_path.write_text("баркод;остаток\n1001;50\n", encoding="utf-8")
    old_ts = (datetime.now(timezone.utc) - timedelta(hours=2)).timestamp()
    os.utime(csv_path, (old_ts, old_ts))

    sandbox = FakeWBSandbox(
        cards=[{"nmID": 1, "sizes": [{"chrtID": 100, "skus": ["1001"]}]}],
        main_stocks={100: 0},
        other_stocks={},
    )
    _, audit, _, client, engine = _build_engine(tmp_path, csv_path, sandbox)
    try:
        report = engine.run_once()
        assert report.status == RunStatus.ALERT_STALE_FILE
        assert sandbox.put_calls == []
        assert sandbox.warehouses[100001]["stocks"][100] == 0
    finally:
        client.close()
        audit.close()


def test_missing_file_freezes_wb_never_sets_1(tmp_path: Path) -> None:
    csv_path = tmp_path / "missing.csv"
    sandbox = FakeWBSandbox(
        cards=[{"nmID": 1, "sizes": [{"chrtID": 100, "skus": ["1001"]}]}],
        main_stocks={100: 0},
        other_stocks={},
    )
    _, audit, _, client, engine = _build_engine(tmp_path, csv_path, sandbox)
    try:
        report = engine.run_once()
        assert report.status == RunStatus.ALERT_MISSING_FILE
        assert sandbox.put_calls == []
        assert sandbox.warehouses[100001]["stocks"][100] == 0
    finally:
        client.close()
        audit.close()


def test_circuit_breaker_mass_zeroing_pauses_then_runs_after_confirm(tmp_path: Path) -> None:
    csv_path = tmp_path / "stocks.csv"
    lines = ["баркод;остаток"] + [f"100000000{i:04d};0" for i in range(60)]
    csv_path.write_text("\n".join(lines) + "\n", encoding="utf-8")

    cards = [
        {"nmID": i + 1, "sizes": [{"chrtID": 1000 + i, "skus": [f"100000000{i:04d}"]}]}
        for i in range(60)
    ]
    main_stocks = {1000 + i: 10 for i in range(60)}
    sandbox = FakeWBSandbox(cards=cards, main_stocks=main_stocks, other_stocks={})

    _, audit, _, client, engine = _build_engine(tmp_path, csv_path, sandbox)
    try:
        r1 = engine.run_once()
        assert r1.status == RunStatus.NEEDS_CONFIRMATION
        assert sandbox.put_calls == []
        assert all(v == 10 for v in sandbox.warehouses[100001]["stocks"].values())

        r2 = engine.run_once(confirm=True)
        assert r2.status == RunStatus.OK
        assert r2.updated_count == 60
        assert all(v == 0 for v in sandbox.warehouses[100001]["stocks"].values())
    finally:
        client.close()
        audit.close()


def test_circuit_breaker_truncated_csv(tmp_path: Path) -> None:
    csv_path = tmp_path / "stocks.csv"
    lines = ["баркод;остаток"] + [f"100000000{i:04d};5" for i in range(10)]
    csv_path.write_text("\n".join(lines) + "\n", encoding="utf-8")

    cards = [
        {"nmID": i + 1, "sizes": [{"chrtID": 1000 + i, "skus": [f"100000000{i:04d}"]}]}
        for i in range(120)
    ]
    main_stocks = {1000 + i: 10 for i in range(120)}
    sandbox = FakeWBSandbox(cards=cards, main_stocks=main_stocks, other_stocks={})

    _, audit, _, client, engine = _build_engine(tmp_path, csv_path, sandbox)
    try:
        r1 = engine.run_once()
        assert r1.status == RunStatus.NEEDS_CONFIRMATION
        assert sandbox.put_calls == []
    finally:
        client.close()
        audit.close()


def test_auth_error_recorded_as_auth_error(tmp_path: Path) -> None:
    csv_path = tmp_path / "stocks.csv"
    csv_path.write_text("баркод;остаток\n1001;5\n", encoding="utf-8")
    sandbox = FakeWBSandbox(cards=[], main_stocks={}, other_stocks={}, fail_auth=True)
    _, audit, _, client, engine = _build_engine(tmp_path, csv_path, sandbox)
    try:
        report = engine.run_once()
        assert report.status == RunStatus.AUTH_ERROR
        assert report.api_requests_count == 1
    finally:
        client.close()
        audit.close()
