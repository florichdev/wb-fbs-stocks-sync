"""Wildberries API v2/v3 HTTP client with rate-limiting, smart retries, and 409 bisection."""

from __future__ import annotations

import logging
import random
import time
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any, Callable, Optional
from urllib.parse import urlparse

import httpx

from .config import Settings
from .logging_setup import HttpAuditLogger
from .models import CatalogData, OrderInfo, WarehouseInfo

logger = logging.getLogger("wb_stocks_service.wb_client")

RETRYABLE_STATUS_CODES = frozenset({429, 500, 502, 503, 504})


class WBClientError(RuntimeError):
    """Base error for WB API interactions."""


class WBAuthError(WBClientError):
    """Raised on 401/403 authentication or permission failures (fail-fast)."""


class WBWarehouseError(WBClientError):
    """Raised when target warehouse cannot be uniquely and safely resolved."""


class WBBatchValidationError(WBClientError):
    """Raised on 400/409/422 errors during stock batch update."""

    def __init__(self, status_code: int, message: str, payload: Any = None) -> None:
        super().__init__(f"HTTP {status_code}: {message}")
        self.status_code = status_code
        self.message = message
        self.payload = payload


class WBClient:
    """Synchronous HTTP client for WB Content, Marketplace, and Common APIs."""

    def __init__(
        self,
        settings: Settings,
        http_audit: HttpAuditLogger,
        *,
        transport: Optional[httpx.BaseTransport] = None,
        sleep_fn: Callable[[float], None] = time.sleep,
        monotonic_fn: Callable[[], float] = time.monotonic,
    ) -> None:
        self._settings = settings
        self._http_audit = http_audit
        self._sleep = sleep_fn
        self._monotonic = monotonic_fn
        self._next_allowed: dict[str, float] = {}
        self.request_count = 0

        token = settings.wb_api_token.get_secret_value().strip()
        self._has_token = bool(token)
        self._headers = {
            "Authorization": token,
            "Content-Type": "application/json",
            "Accept": "application/json",
        }
        self._client = httpx.Client(
            timeout=settings.wb_http_timeout_seconds,
            transport=transport,
        )

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> "WBClient":
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def reset_request_counter(self) -> None:
        self.request_count = 0

    def _domain_key(self, url: str) -> str:
        return urlparse(url).netloc or url

    def _wait_rate_limit(self, domain: str) -> None:
        next_ts = self._next_allowed.get(domain, 0.0)
        now = self._monotonic()
        if next_ts > now:
            self._sleep(next_ts - now)

    def _update_rate_limit_from_headers(self, domain: str, headers: httpx.Headers) -> None:
        remaining_raw = headers.get("x-ratelimit-remaining")
        reset_raw = headers.get("x-ratelimit-reset")
        if remaining_raw is not None:
            try:
                remaining = int(remaining_raw)
            except ValueError:
                remaining = 1
            if remaining <= 0:
                reset_sec = 1.05
                if reset_raw is not None:
                    try:
                        reset_sec = max(float(reset_raw) + 0.05, 0.2)
                    except ValueError:
                        pass
                self._next_allowed[domain] = max(
                    self._next_allowed.get(domain, 0.0),
                    self._monotonic() + reset_sec,
                )

    def _compute_retry_delay(self, attempt: int, headers: Optional[httpx.Headers] = None) -> float:
        if headers is not None:
            for hdr in ("x-ratelimit-retry", "retry-after", "x-ratelimit-reset"):
                val = headers.get(hdr)
                if val:
                    try:
                        parsed = float(val)
                        if parsed > 0:
                            return min(parsed + random.uniform(0.05, 0.25), 60.0)
                    except ValueError:
                        pass
        base = self._settings.wb_retry_base_delay_seconds
        return min(base * (2 ** (attempt - 1)) + random.uniform(0.05, 0.35), 60.0)

    def _request(
        self,
        method: str,
        url: str,
        *,
        json_body: Any = None,
    ) -> httpx.Response:
        if not self._has_token:
            raise WBAuthError("WB_API_TOKEN не задан в .env или переменных окружения")
        domain = self._domain_key(url)
        max_attempts = self._settings.wb_max_retries + 1

        for attempt in range(1, max_attempts + 1):
            self._wait_rate_limit(domain)
            started = self._monotonic()
            self.request_count += 1
            try:
                resp = self._client.request(
                    method=method,
                    url=url,
                    headers=self._headers,
                    json=json_body,
                )
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                duration_ms = (self._monotonic() - started) * 1000.0
                self._http_audit.log_exchange(
                    method=method,
                    url=url,
                    request_headers=self._headers,
                    request_body=json_body,
                    status_code=None,
                    response_headers={},
                    response_body=None,
                    duration_ms=duration_ms,
                    attempt=attempt,
                    error=str(exc),
                )
                if attempt >= max_attempts:
                    raise WBClientError(f"Сетевая ошибка при {method} {url}: {exc}") from exc
                delay = self._compute_retry_delay(attempt)
                logger.warning(
                    "Network error on %s %s (attempt %d/%d): %s; retrying in %.2fs",
                    method,
                    url,
                    attempt,
                    max_attempts,
                    exc,
                    delay,
                )
                self._sleep(delay)
                continue

            duration_ms = (self._monotonic() - started) * 1000.0
            self._http_audit.log_exchange(
                method=method,
                url=url,
                request_headers=self._headers,
                request_body=json_body,
                status_code=resp.status_code,
                response_headers=resp.headers,
                response_body=resp.text,
                duration_ms=duration_ms,
                attempt=attempt,
            )
            self._update_rate_limit_from_headers(domain, resp.headers)

            if resp.status_code in (401, 403):
                raise WBAuthError(
                    f"Ошибка авторизации WB API (HTTP {resp.status_code}) на {url}: {resp.text[:300]}"
                )

            if resp.status_code in RETRYABLE_STATUS_CODES:
                if attempt >= max_attempts:
                    raise WBClientError(
                        f"WB API вернул HTTP {resp.status_code} после {max_attempts} попыток на {url}: {resp.text[:300]}"
                    )
                delay = self._compute_retry_delay(attempt, resp.headers)
                logger.warning(
                    "Retryable HTTP %d on %s %s (attempt %d/%d); sleeping %.2fs",
                    resp.status_code,
                    method,
                    url,
                    attempt,
                    max_attempts,
                    delay,
                )
                self._sleep(delay)
                continue

            return resp

        raise WBClientError(f"Исчерпаны попытки для {method} {url}")

    def ping(self) -> dict[str, Any]:
        """Verify API connectivity and token validity via Common API /ping."""
        url = f"{self._settings.wb_common_api_url}/ping"
        resp = self._request("GET", url)
        if resp.status_code != 200:
            raise WBClientError(f"Common API /ping вернул HTTP {resp.status_code}: {resp.text[:200]}")
        return resp.json()

    def list_warehouses(self) -> list[WarehouseInfo]:
        """List all seller FBS warehouses."""
        url = f"{self._settings.wb_marketplace_api_url}/api/v3/warehouses"
        resp = self._request("GET", url)
        if resp.status_code != 200:
            raise WBClientError(
                f"Не удалось получить список складов (HTTP {resp.status_code}): {resp.text[:300]}"
            )
        items = resp.json()
        return [
            WarehouseInfo(
                id=int(w["id"]),
                name=str(w.get("name", "")).strip(),
                office_id=w.get("officeId"),
            )
            for w in items
        ]

    def resolve_warehouse(self) -> WarehouseInfo:
        """Strictly resolve the single allowed target warehouse (never touch other warehouses)."""
        warehouses = self.list_warehouses()
        target_name = self._settings.wb_warehouse_name.strip()
        target_id = self._settings.wb_warehouse_id

        if target_id is not None:
            for wh in warehouses:
                if wh.id == target_id:
                    if target_name and wh.name != target_name:
                        raise WBWarehouseError(
                            f"Конфликт настроек склада: WB_WAREHOUSE_ID={target_id} имеет имя '{wh.name}', "
                            f"а WB_WAREHOUSE_NAME='{target_name}'. Запись заблокирована для безопасности."
                        )
                    return wh
            raise WBWarehouseError(
                f"Склад с ID={target_id} не найден среди доступных: {[(w.id, w.name) for w in warehouses]}"
            )

        matches = [w for w in warehouses if w.name == target_name]
        if len(matches) == 1:
            return matches[0]
        if not matches:
            raise WBWarehouseError(
                f"Склад '{target_name}' не найден. Доступные склады: {[(w.id, w.name) for w in warehouses]}"
            )
        raise WBWarehouseError(
            f"Найдено несколько складов с именем '{target_name}': {[w.id for w in matches]}. "
            "Задайте WB_WAREHOUSE_ID явно."
        )

    def resolve_warehouses(
        self, csv_keys: list[str]
    ) -> tuple[dict[str, WarehouseInfo], list[str]]:
        """Resolve all CSV warehouse keys (aliases or exact WB names) against WB warehouses."""
        warehouses = self.list_warehouses()
        by_name = {w.name: w for w in warehouses}
        alias_map = self._settings.warehouse_alias_map()

        resolved: dict[str, WarehouseInfo] = {}
        unknown: list[str] = []
        for key in csv_keys:
            k = key.strip()
            target_name = alias_map.get(k, k)
            wh = by_name.get(target_name)
            if wh is None:
                # Case-insensitive fallback
                for name, candidate in by_name.items():
                    if name.lower() == target_name.lower():
                        wh = candidate
                        break
            if wh is not None:
                resolved[k] = wh
            else:
                unknown.append(k)
        return resolved, unknown

    def get_new_orders(self) -> list[dict[str, Any]]:
        """Fetch new FBS assembly orders (includes requiredMeta / optionalMeta)."""
        url = f"{self._settings.wb_marketplace_api_url}/api/v3/orders/new"
        resp = self._request("GET", url)
        if resp.status_code != 200:
            raise WBClientError(
                f"Ошибка получения новых заказов (HTTP {resp.status_code}): {resp.text[:300]}"
            )
        return list(resp.json().get("orders") or [])

    def get_all_orders(self, page_limit: int = 1000) -> list[dict[str, Any]]:
        """Fetch all FBS assembly orders via cursor pagination."""
        url = f"{self._settings.wb_marketplace_api_url}/api/v3/orders"
        orders: list[dict[str, Any]] = []
        seen_ids: set[int] = set()
        nxt = 0
        while True:
            resp = self._request("GET", f"{url}?limit={page_limit}&next={nxt}")
            if resp.status_code != 200:
                raise WBClientError(
                    f"Ошибка получения списка заказов (HTTP {resp.status_code}): {resp.text[:300]}"
                )
            data = resp.json()
            batch = data.get("orders") or []
            for o in batch:
                oid = int(o["id"])
                if oid not in seen_ids:
                    seen_ids.add(oid)
                    orders.append(o)
            next_cursor = int(data.get("next") or 0)
            if not batch or len(batch) < page_limit or not next_cursor or next_cursor == nxt:
                break
            nxt = next_cursor
        return orders

    def get_orders_statuses(self, order_ids: list[int]) -> dict[int, tuple[str, str]]:
        """Fetch (supplierStatus, wbStatus) for given order IDs in batches up to 1000."""
        url = f"{self._settings.wb_marketplace_api_url}/api/v3/orders/status"
        result: dict[int, tuple[str, str]] = {}
        for start in range(0, len(order_ids), 1000):
            batch = [int(oid) for oid in order_ids[start : start + 1000]]
            if not batch:
                continue
            resp = self._request("POST", url, json_body={"orders": batch})
            if resp.status_code != 200:
                raise WBClientError(
                    f"Ошибка получения статусов заказов (HTTP {resp.status_code}): {resp.text[:300]}"
                )
            for item in resp.json().get("orders") or []:
                result[int(item["id"])] = (
                    str(item.get("supplierStatus") or ""),
                    str(item.get("wbStatus") or ""),
                )
        return result

    def get_orders_with_statuses(self) -> list[OrderInfo]:
        """Combine /orders, /orders/new (for requiredMeta), and /orders/status into typed OrderInfo list."""
        new_orders = self.get_new_orders()
        new_by_id = {int(o["id"]): o for o in new_orders}

        all_orders = self.get_all_orders()
        by_id: dict[int, dict[str, Any]] = {int(o["id"]): o for o in all_orders}
        # Merge any brand-new order not yet returned in /orders
        for oid, o in new_by_id.items():
            if oid not in by_id:
                by_id[oid] = o

        if not by_id:
            return []

        statuses = self.get_orders_statuses(sorted(by_id.keys()))
        result: list[OrderInfo] = []
        for oid, o in sorted(by_id.items()):
            new_rec = new_by_id.get(oid) or {}
            req_meta = tuple(str(m) for m in (new_rec.get("requiredMeta") or o.get("requiredMeta") or []))
            sup_status, wb_status = statuses.get(oid, ("new" if oid in new_by_id else "", ""))
            skus = tuple(str(s).strip() for s in (o.get("skus") or new_rec.get("skus") or []) if str(s).strip())
            result.append(
                OrderInfo(
                    id=oid,
                    warehouse_id=int(o["warehouseId"]),
                    chrt_id=int(o["chrtId"]),
                    skus=skus,
                    article=str(o.get("article") or new_rec.get("article") or ""),
                    required_meta=req_meta,
                    supplier_status=sup_status,
                    wb_status=wb_status,
                    created_at=str(o.get("createdAt") or ""),
                    supply_id=o.get("supplyId"),
                )
            )
        return result

    def create_supply(self, name: str) -> str:
        """Create a new FBS supply and return its ID (e.g. WB-GI-...)."""
        url = f"{self._settings.wb_marketplace_api_url}/api/v3/supplies"
        resp = self._request("POST", url, json_body={"name": name})
        if resp.status_code not in (200, 201):
            raise WBClientError(
                f"Ошибка создания поставки (HTTP {resp.status_code}): {resp.text[:300]}"
            )
        supply_id = str(resp.json().get("id") or "").strip()
        if not supply_id:
            raise WBClientError(f"WB API не вернул ID поставки: {resp.text[:200]}")
        logger.info("Created WB FBS supply: %s (%s)", supply_id, name)
        return supply_id

    def add_orders_to_supply(self, supply_id: str, order_ids: list[int]) -> None:
        """Add FBS assembly orders to an open supply (moves orders to 'confirm' status)."""
        if not order_ids:
            return
        url = f"{self._settings.wb_marketplace_api_url}/api/marketplace/v3/supplies/{supply_id}/orders"
        for start in range(0, len(order_ids), 100):
            batch = [int(oid) for oid in order_ids[start : start + 100]]
            resp = self._request("PATCH", url, json_body={"orders": batch})
            if resp.status_code not in (200, 204):
                raise WBClientError(
                    f"Ошибка добавления заданий {batch} в поставку {supply_id} "
                    f"(HTTP {resp.status_code}): {resp.text[:300]}"
                )

    def set_order_sgtin(self, order_id: int, sgtins: list[str]) -> None:
        """Attach Chestny ZNAK SGTIN code(s) to an assembly order."""
        url = f"{self._settings.wb_marketplace_api_url}/api/v3/orders/{order_id}/meta/sgtin"
        resp = self._request("PUT", url, json_body={"sgtins": sgtins})
        if resp.status_code not in (200, 204):
            raise WBClientError(
                f"Ошибка привязки SGTIN к заданию {order_id} (HTTP {resp.status_code}): {resp.text[:300]}"
            )

    def get_orders_meta(self, order_ids: list[int]) -> dict[int, list[dict[str, Any]]]:
        """Fetch metadata details (including sgtin validation state) for orders."""
        if not order_ids:
            return {}
        url = f"{self._settings.wb_marketplace_api_url}/api/marketplace/v3/orders/meta"
        result: dict[int, list[dict[str, Any]]] = {}
        for start in range(0, len(order_ids), 100):
            batch = [int(oid) for oid in order_ids[start : start + 100]]
            resp = self._request("POST", url, json_body={"orders": batch})
            if resp.status_code != 200:
                raise WBClientError(
                    f"Ошибка чтения метаданных заказов (HTTP {resp.status_code}): {resp.text[:300]}"
                )
            for item in resp.json().get("orders") or []:
                result[int(item["id"])] = list(item.get("metaDetails") or [])
        return result

    def fetch_catalog(self, page_limit: int = 100) -> CatalogData:
        """Load all product cards via Content API v2 using ascending cursor pagination.

        Note: ascending=True is explicitly specified because descending cursor pagination
        in the training WB API drops cards (578 vs 602 cards).
        """
        url = f"{self._settings.wb_content_api_url}/content/v2/get/cards/list"
        cursor: dict[str, Any] = {"limit": page_limit}
        seen_nm_ids: set[int] = set()
        sku_to_chrt: dict[str, int] = {}
        chrt_to_skus: dict[int, list[str]] = defaultdict(list)
        sku_to_meta: dict[str, dict[str, str | int]] = {}

        while True:
            payload = {
                "settings": {
                    "cursor": cursor,
                    "filter": {"withPhoto": -1},
                    "sort": {"ascending": True},
                }
            }
            resp = self._request("POST", url, json_body=payload)
            if resp.status_code != 200:
                raise WBClientError(
                    f"Ошибка загрузки карточек (HTTP {resp.status_code}): {resp.text[:300]}"
                )
            data = resp.json()
            cards = data.get("cards") or []
            resp_cursor = data.get("cursor") or {}

            for card in cards:
                nm_id = int(card["nmID"])
                if nm_id in seen_nm_ids:
                    continue
                seen_nm_ids.add(nm_id)
                vendor_code = str(card.get("vendorCode", ""))
                title = str(card.get("title", ""))
                for size in card.get("sizes") or []:
                    chrt_id = int(size["chrtID"])
                    tech_size = str(size.get("techSize", ""))
                    for raw_sku in size.get("skus") or []:
                        sku = str(raw_sku).strip()
                        if not sku:
                            continue
                        sku_to_chrt[sku] = chrt_id
                        if sku not in chrt_to_skus[chrt_id]:
                            chrt_to_skus[chrt_id].append(sku)
                        sku_to_meta[sku] = {
                            "nmID": nm_id,
                            "chrtID": chrt_id,
                            "vendorCode": vendor_code,
                            "title": title,
                            "techSize": tech_size,
                        }

            total_in_page = resp_cursor.get("total", len(cards))
            if not cards or len(cards) < page_limit or total_in_page < page_limit:
                break

            next_updated = resp_cursor.get("updatedAt")
            next_nm = resp_cursor.get("nmID")
            if not next_updated or next_nm is None:
                break
            cursor = {
                "limit": page_limit,
                "updatedAt": next_updated,
                "nmID": next_nm,
            }

        logger.info(
            "Loaded WB catalog: %d cards, %d unique SKUs, %d unique chrtIds",
            len(seen_nm_ids),
            len(sku_to_chrt),
            len(chrt_to_skus),
        )
        return CatalogData(
            fetched_at=datetime.now(timezone.utc),
            cards_count=len(seen_nm_ids),
            sku_to_chrt=sku_to_chrt,
            chrt_to_skus=dict(chrt_to_skus),
            sku_to_meta=sku_to_meta,
        )

    def get_stocks(self, warehouse_id: int, chrt_ids: list[int]) -> dict[int, int]:
        """Fetch current FBS stocks for the given chrtIds (batched by wb_batch_size)."""
        url = f"{self._settings.wb_marketplace_api_url}/api/v3/stocks/{warehouse_id}"
        batch_size = self._settings.wb_batch_size
        result: dict[int, int] = {}

        for start in range(0, len(chrt_ids), batch_size):
            batch = [int(cid) for cid in chrt_ids[start : start + batch_size]]
            if not batch:
                continue
            resp = self._request("POST", url, json_body={"chrtIds": batch})
            if resp.status_code != 200:
                raise WBClientError(
                    f"Ошибка чтения остатков склада {warehouse_id} (HTTP {resp.status_code}): {resp.text[:300]}"
                )
            data = resp.json()
            for item in data.get("stocks") or []:
                result[int(item["chrtId"])] = int(item["amount"])
        return result

    def _put_stocks_chunk(self, warehouse_id: int, items: list[tuple[int, int]]) -> None:
        url = f"{self._settings.wb_marketplace_api_url}/api/v3/stocks/{warehouse_id}"
        payload = {
            "stocks": [
                {"chrtId": int(chrt_id), "amount": int(amount)}
                for chrt_id, amount in items
            ]
        }
        resp = self._request("PUT", url, json_body=payload)
        if resp.status_code in (200, 204):
            return
        if resp.status_code in (400, 409, 422):
            parsed: Any = None
            try:
                parsed = resp.json()
            except Exception:
                parsed = resp.text
            raise WBBatchValidationError(resp.status_code, resp.text[:400], payload=parsed)
        raise WBClientError(
            f"Неожиданный ответ WB API при обновлении остатков (HTTP {resp.status_code}): {resp.text[:300]}"
        )

    @staticmethod
    def _extract_failed_chrts_from_error(payload: Any) -> dict[int, str]:
        """Try to extract per-chrtId failure messages from a WB 409/400 response body."""
        bad: dict[int, str] = {}
        if not isinstance(payload, dict):
            return bad
        # Common WB Marketplace error shapes: {"data": [{"chrtId": ..., "errors": [...]}]}
        data_list = payload.get("data")
        if isinstance(data_list, list):
            for entry in data_list:
                if isinstance(entry, dict):
                    cid = entry.get("chrtId") or entry.get("chrtID")
                    if cid is not None:
                        try:
                            cid_int = int(cid)
                        except (TypeError, ValueError):
                            continue
                        errs = entry.get("errors") or entry.get("message") or entry.get("code")
                        if isinstance(errs, list):
                            err_msg = "; ".join(str(e) for e in errs)
                        else:
                            err_msg = str(errs or payload.get("message") or "Validation error")
                        bad[cid_int] = err_msg
        return bad

    def _update_chunk_with_isolation(
        self,
        warehouse_id: int,
        items: list[tuple[int, int]],
    ) -> tuple[list[int], list[tuple[int, str]]]:
        """Send a chunk; on 400/409/422, isolate offending chrtIds via parsing or bisection."""
        if not items:
            return [], []

        try:
            self._put_stocks_chunk(warehouse_id, items)
            return [cid for cid, _ in items], []
        except WBBatchValidationError as exc:
            if len(items) == 1:
                cid = items[0][0]
                return [], [(cid, str(exc))]

            parsed_bad = self._extract_failed_chrts_from_error(exc.payload)
            batch_cids = {cid for cid, _ in items}
            matched_bad = {cid: msg for cid, msg in parsed_bad.items() if cid in batch_cids}
            if matched_bad and len(matched_bad) < len(items):
                remaining = [(cid, amt) for cid, amt in items if cid not in matched_bad]
                ok, extra_fail = self._update_chunk_with_isolation(warehouse_id, remaining)
                failed = [(cid, f"HTTP {exc.status_code}: {msg}") for cid, msg in matched_bad.items()]
                return ok, failed + extra_fail

            # Bisect batch in half to isolate the exact bad chrtId(s)
            mid = len(items) // 2
            left_ok, left_fail = self._update_chunk_with_isolation(warehouse_id, items[:mid])
            right_ok, right_fail = self._update_chunk_with_isolation(warehouse_id, items[mid:])
            return left_ok + right_ok, left_fail + right_fail

    def update_stocks(
        self,
        warehouse_id: int,
        updates: dict[int, int],
    ) -> tuple[list[int], list[tuple[int, str]]]:
        """Push stock updates in batches up to wb_batch_size with 409/400 SKU isolation."""
        all_items = sorted(updates.items(), key=lambda kv: kv[0])
        batch_size = self._settings.wb_batch_size
        succeeded: list[int] = []
        failed: list[tuple[int, str]] = []

        for start in range(0, len(all_items), batch_size):
            chunk = all_items[start : start + batch_size]
            ok, err = self._update_chunk_with_isolation(warehouse_id, chunk)
            succeeded.extend(ok)
            failed.extend(err)

        return succeeded, failed
