"""Core stock synchronization engine: multi-warehouse, active order subtraction, and Chestny ZNAK marking."""

from __future__ import annotations

import logging
import threading
import time
from collections import defaultdict
from datetime import datetime, timezone
from typing import Optional

import httpx

from .config import Settings
from .csv_parser import FileBeingWrittenError, parse_marking_codes, parse_stocks_csv
from .models import (
    CatalogData,
    IssueCategory,
    OrderInfo,
    RunStatus,
    SyncIssue,
    SyncRunReport,
    WarehouseInfo,
)
from .storage import StateStorage
from .wb_client import WBAuthError, WBClient, WBClientError, WBWarehouseError

logger = logging.getLogger("wb_stocks_service.sync_engine")

ACTIVE_SUPPLIER_STATUSES = frozenset({"new", "confirm"})
INACTIVE_WB_STATUSES = frozenset(
    {"sorted", "sold", "canceled", "canceled_by_client", "declined_by_client", "defect", "ready_for_pickup"}
)


def is_active_order(order: OrderInfo) -> bool:
    """Return True if an FBS order is still unshipped and must be subtracted from warehouse stock."""
    if order.supplier_status not in ACTIVE_SUPPLIER_STATUSES:
        return False
    if order.wb_status and order.wb_status in INACTIVE_WB_STATUSES:
        return False
    return True


class SyncEngine:
    """Orchestrates end-to-end multi-warehouse CSV -> WB FBS stock sync & Chestny ZNAK marking."""

    def __init__(
        self,
        settings: Settings,
        wb_client: WBClient,
        storage: StateStorage,
        *,
        verify_after_put: bool = True,
    ) -> None:
        self._settings = settings
        self._wb = wb_client
        self._storage = storage
        self._verify_after_put = verify_after_put
        self._run_lock = threading.Lock()
        self._cached_warehouses: dict[str, WarehouseInfo] = {}
        self._cached_catalog: Optional[CatalogData] = None

    def _send_alert(self, status: RunStatus, message: str, extra: Optional[dict] = None) -> None:
        logger.error("OPERATOR ALERT [%s]: %s", status.value, message)
        url = self._settings.alert_webhook_url
        if not url:
            return
        payload = {
            "ts": datetime.now(timezone.utc).isoformat(),
            "status": status.value,
            "message": message,
            "extra": extra or {},
        }
        try:
            with httpx.Client(timeout=10.0) as client:
                client.post(url, json=payload)
        except Exception as exc:
            logger.warning("Failed to send alert webhook: %s", exc)

    def _resolve_target_warehouses(
        self,
        csv_keys: list[str],
        has_warehouse_column: bool,
        force_refresh: bool = False,
    ) -> tuple[dict[str, WarehouseInfo], list[str]]:
        if not has_warehouse_column:
            key = csv_keys[0] if csv_keys else self._settings.wb_warehouse_name
            if force_refresh or key not in self._cached_warehouses:
                wh = self._wb.resolve_warehouse()
                self._cached_warehouses[key] = wh
            return {key: self._cached_warehouses[key]}, []

        missing_keys = [k for k in csv_keys if force_refresh or k not in self._cached_warehouses]
        unknown: list[str] = []
        if missing_keys:
            resolved, unknown = self._wb.resolve_warehouses(missing_keys)
            self._cached_warehouses.update(resolved)
        result = {k: self._cached_warehouses[k] for k in csv_keys if k in self._cached_warehouses}
        return result, unknown

    def _get_catalog(self, now: datetime, force_refresh: bool = False) -> CatalogData:
        ttl = self._settings.wb_catalog_cache_ttl_seconds
        if (
            self._cached_catalog is None
            or force_refresh
            or ttl <= 0
            or (now - self._cached_catalog.fetched_at).total_seconds() > ttl
        ):
            self._cached_catalog = self._wb.fetch_catalog()
        return self._cached_catalog

    def _process_marked_orders(
        self,
        orders: list[OrderInfo],
        wh_id_to_name: dict[int, str],
        report: SyncRunReport,
        *,
        dry_run: bool = False,
    ) -> None:
        """Assemble orders requiring Chestny ZNAK sgtin into per-warehouse supply and attach matching codes."""
        codes_path = self._settings.marking_codes_path
        if codes_path is None or not codes_path.exists():
            return

        marking_codes = parse_marking_codes(codes_path)
        available_eans = {c.ean13 for c in marking_codes}
        used_sgtins = self._storage.get_used_sgtins()
        assigned_orders = self._storage.get_assigned_order_ids()

        # Candidate active orders that require sgtin (either explicitly in requiredMeta or confirm orders to double-check)
        candidates: list[OrderInfo] = []
        confirm_to_check: list[OrderInfo] = []
        for order in orders:
            if not is_active_order(order) or order.id in assigned_orders:
                continue
            if "sgtin" in order.required_meta:
                candidates.append(order)
            elif order.supplier_status == "confirm" and any(s in available_eans for s in order.skus):
                confirm_to_check.append(order)

        meta_cache: dict[int, list[dict]] = {}
        check_ids = [o.id for o in candidates] + [o.id for o in confirm_to_check]
        if check_ids:
            try:
                meta_cache = self._wb.get_orders_meta(check_ids)
            except WBClientError as exc:
                logger.warning("Could not pre-check orders meta: %s", exc)

        for order in confirm_to_check:
            details = meta_cache.get(order.id, [])
            if any(d.get("key") == "sgtin" and d.get("decision") == "required" for d in details):
                candidates.append(order)

        for order in sorted(candidates, key=lambda o: o.id):
            wh_name = wh_id_to_name.get(order.warehouse_id, str(order.warehouse_id))
            details = meta_cache.get(order.id, [])
            # Check if WB already has a non-empty sgtin attached
            existing_sgtin = next(
                (d.get("value") for d in details if d.get("key") == "sgtin" and d.get("value")),
                None,
            )
            if existing_sgtin:
                val_str = existing_sgtin[0] if isinstance(existing_sgtin, list) else str(existing_sgtin)
                self._storage.save_marking_assignment(
                    order_id=order.id,
                    warehouse_id=order.warehouse_id,
                    supply_id=order.supply_id or self._storage.get_supply_id(order.warehouse_id) or "",
                    barcode=order.skus[0] if order.skus else "",
                    article=order.article,
                    sgtin=val_str,
                    verified=True,
                )
                used_sgtins.add(val_str)
                continue

            # Find an unused KIZ code strictly matching one of this order's barcodes (EAN-13)
            matched_code = next(
                (
                    c
                    for c in marking_codes
                    if c.raw_code not in used_sgtins and c.ean13 in order.skus
                ),
                None,
            )
            if matched_code is None:
                report.issues.append(
                    SyncIssue(
                        category=IssueCategory.MISSING_MARKING_CODE,
                        barcode=", ".join(order.skus) or str(order.chrt_id),
                        chrt_id=order.chrt_id,
                        warehouse=wh_name,
                        raw_value=f"order={order.id} ({order.article})",
                        reason=(
                            f"Для маркированного задания #{order.id} ({order.article}, баркод "
                            f"{', '.join(order.skus)}) нет свободного подходящего кода ЧЗ в "
                            f"{codes_path.name} — задание не добавлено в поставку."
                        ),
                    )
                )
                continue

            if dry_run:
                report.marking_orders_processed += 1
                continue

            try:
                supply_id = self._storage.get_supply_id(order.warehouse_id)
                if not supply_id:
                    supply_id = self._wb.create_supply(
                        f"{self._settings.marking_supply_name} ({wh_name})"
                    )
                    self._storage.set_supply_id(order.warehouse_id, supply_id)

                if order.supplier_status == "new":
                    self._wb.add_orders_to_supply(supply_id, [order.id])

                self._wb.set_order_sgtin(order.id, [matched_code.raw_code])

                # Verify sgtin was persisted on WB
                verified = False
                try:
                    post_meta = self._wb.get_orders_meta([order.id]).get(order.id, [])
                    verified = any(
                        d.get("key") == "sgtin" and bool(d.get("value"))
                        for d in post_meta
                    )
                except WBClientError:
                    verified = False

                self._storage.save_marking_assignment(
                    order_id=order.id,
                    warehouse_id=order.warehouse_id,
                    supply_id=supply_id,
                    barcode=matched_code.ean13,
                    article=order.article,
                    sgtin=matched_code.raw_code,
                    verified=verified,
                )
                used_sgtins.add(matched_code.raw_code)
                report.marking_orders_processed += 1
                logger.info(
                    "Assigned Chestny ZNAK SGTIN to order #%d (%s, barcode=%s, supply=%s, verified=%s)",
                    order.id,
                    order.article,
                    matched_code.ean13,
                    supply_id,
                    verified,
                )
            except WBClientError as exc:
                report.issues.append(
                    SyncIssue(
                        category=IssueCategory.MARKING_API_ERROR,
                        barcode=matched_code.ean13,
                        chrt_id=order.chrt_id,
                        warehouse=wh_name,
                        raw_value=f"order={order.id}",
                        reason=f"Ошибка обработки маркированного задания #{order.id}: {exc}",
                    )
                )

    def _finalize(self, report: SyncRunReport, started_mono: float) -> SyncRunReport:
        report.finished_at = datetime.now(timezone.utc)
        report.duration_ms = round((time.monotonic() - started_mono) * 1000.0, 2)
        report.api_requests_count = self._wb.request_count

        report.invalid_rows_count = sum(
            1
            for i in report.issues
            if i.category in (IssueCategory.INVALID_ROW, IssueCategory.UNKNOWN_WAREHOUSE)
        )
        report.conflicting_duplicates_count = sum(
            1
            for i in report.issues
            if i.category in (IssueCategory.CONFLICTING_DUPLICATE, IssueCategory.MULTI_SKU_CONFLICT)
        )
        report.identical_duplicates_count = sum(
            1 for i in report.issues if i.category == IssueCategory.IDENTICAL_DUPLICATE
        )
        report.not_in_wb_count = sum(
            1 for i in report.issues if i.category == IssueCategory.NOT_IN_WB
        )
        report.wb_api_errors_count = sum(
            1
            for i in report.issues
            if i.category in (IssueCategory.WB_API_ERROR, IssueCategory.MARKING_API_ERROR)
        )

        self._storage.save_run(report)
        return report

    def run_once(
        self,
        *,
        now: Optional[datetime] = None,
        force_full: bool = False,
        force_refresh_catalog: bool = False,
        confirm: bool = False,
        ignore_stale: bool = False,
        dry_run: bool = False,
    ) -> SyncRunReport:
        """Execute a single guarded multi-warehouse synchronization & marking pass."""
        if not self._run_lock.acquire(blocking=False):
            raise RuntimeError("Синхронизация уже выполняется в другом потоке")

        started_mono = time.monotonic()
        now_dt = now or datetime.now(timezone.utc)
        self._wb.reset_request_counter()

        report = SyncRunReport(
            started_at=now_dt,
            dry_run=dry_run,
            warehouse_name=self._settings.wb_warehouse_name,
        )

        try:
            # 1. Read & validate stocks.csv
            try:
                csv_res = parse_stocks_csv(
                    self._settings.stocks_csv_path,
                    default_warehouse=self._settings.wb_warehouse_name,
                    now=now_dt,
                    stability_delay_seconds=self._settings.file_stability_check_seconds,
                )
            except FileBeingWrittenError as exc:
                report.status = RunStatus.WARNING
                report.message = f"{exc}. Проход пропущен, повторим на следующем цикле."
                report.warnings.append(report.message)
                return self._finalize(report, started_mono)

            if not csv_res.file_exists:
                report.status = RunStatus.ALERT_MISSING_FILE
                report.message = (
                    f"Файл выгрузки {self._settings.stocks_csv_path} не найден. "
                    "Остатки на WB НЕ изменялись (защита от оверселла). Требуется проверка выгрузки."
                )
                self._send_alert(report.status, report.message)
                return self._finalize(report, started_mono)

            report.file_mtime = csv_res.file_mtime
            report.file_age_seconds = csv_res.file_age_seconds
            report.file_hash = csv_res.file_hash
            report.total_csv_rows = csv_res.total_rows
            report.valid_csv_skus = sum(len(m) for m in csv_res.warehouse_stocks.values())
            report.issues.extend(csv_res.issues)

            # 2. Freshness check (> 1 hour -> freeze & alert human, NEVER set 1!)
            age = csv_res.file_age_seconds or 0.0
            if not ignore_stale and age > self._settings.file_stale_max_age_seconds:
                age_min = int(age // 60)
                max_min = int(self._settings.file_stale_max_age_seconds // 60)
                report.status = RunStatus.ALERT_STALE_FILE
                report.message = (
                    f"Файл stocks.csv устарел: не обновлялся {age_min} мин (порог {max_min} мин). "
                    "Остатки на WB НЕ изменялись (не выставляем '1', чтобы избежать отмен и штрафов). "
                    "Проверьте складскую выгрузку."
                )
                self._send_alert(
                    report.status,
                    report.message,
                    {"file_age_seconds": round(age, 1), "file_mtime": str(csv_res.file_mtime)},
                )
                return self._finalize(report, started_mono)

            if not ignore_stale and age > self._settings.file_stale_warn_age_seconds:
                report.warnings.append(
                    f"Раннее предупреждение: файл stocks.csv не обновлялся {int(age // 60)} мин."
                )

            if csv_res.total_rows == 0 or not csv_res.warehouse_stocks:
                report.status = RunStatus.NEEDS_CONFIRMATION
                report.message = (
                    "Файл stocks.csv пуст или не содержит валидных строк — обновление WB остановлено."
                )
                self._send_alert(report.status, report.message)
                return self._finalize(report, started_mono)

            # 3. Resolve warehouses and load WB catalog
            csv_wh_keys = list(csv_res.warehouse_stocks.keys())
            resolved_whs, unknown_whs = self._resolve_target_warehouses(
                csv_wh_keys,
                has_warehouse_column=csv_res.has_warehouse_column,
                force_refresh=force_refresh_catalog,
            )
            for unk in unknown_whs:
                report.issues.append(
                    SyncIssue(
                        category=IssueCategory.UNKNOWN_WAREHOUSE,
                        barcode="<склад>",
                        warehouse=unk,
                        reason=f"Склад «{unk}» из CSV не найден на WB — строки пропущены",
                    )
                )

            if not resolved_whs:
                raise WBWarehouseError(
                    f"Ни один из складов CSV ({csv_wh_keys}) не найден среди складов WB."
                )

            wh_list = list(resolved_whs.values())
            if len(wh_list) == 1:
                report.warehouse_id = wh_list[0].id
                report.warehouse_name = wh_list[0].name
            else:
                report.warehouse_id = None
                report.warehouse_name = ", ".join(f"{w.name} ({w.id})" for w in wh_list)

            wh_id_to_name = {w.id: w.name for w in wh_list}
            catalog = self._get_catalog(now=now_dt, force_refresh=force_refresh_catalog)

            # 4. Fetch FBS orders & statuses (active order subtraction + Chestny ZNAK marking)
            orders: list[OrderInfo] = []
            active_order_counts: dict[tuple[int, int], int] = defaultdict(int)
            if self._settings.subtract_active_orders or (
                self._settings.marking_codes_path and self._settings.marking_codes_path.exists()
            ):
                orders = self._wb.get_orders_with_statuses()
                for order in orders:
                    if is_active_order(order):
                        active_order_counts[(order.warehouse_id, order.chrt_id)] += 1

            # 5. Process marked orders (supply + Chestny ZNAK SGTIN)
            self._process_marked_orders(orders, wh_id_to_name, report, dry_run=dry_run)

            # 6. Prepare per-warehouse desired stocks & check Circuit Breaker BEFORE any PUT
            if confirm and report.file_hash:
                self._storage.confirm_file_hash(report.file_hash, confirmed_by="cli")
            is_confirmed = confirm or self._storage.is_hash_confirmed(report.file_hash)

            planned_per_wh: list[tuple[str, WarehouseInfo, dict[int, int], dict[int, int], int, int]] = []
            breaker_reasons: list[str] = []
            total_not_in_wb = 0

            for csv_key, wh in resolved_whs.items():
                barcodes_map = csv_res.warehouse_stocks[csv_key]
                bad_for_wh = csv_res.warehouse_bad_barcodes.get(csv_key, set())
                chrt_parts: dict[int, list[tuple[str, int]]] = defaultdict(list)

                for barcode, amount in barcodes_map.items():
                    chrt_id = catalog.sku_to_chrt.get(barcode)
                    if chrt_id is None:
                        total_not_in_wb += 1
                        report.issues.append(
                            SyncIssue(
                                category=IssueCategory.NOT_IN_WB,
                                barcode=barcode,
                                raw_value=str(amount),
                                warehouse=wh.name,
                                reason="Баркод отсутствует в карточках WB — пропущен",
                            )
                        )
                        continue
                    chrt_parts[chrt_id].append((barcode, amount))

                desired_stocks: dict[int, int] = {}
                wh_multi_sku = 0
                wh_orders_sub = 0

                for chrt_id, parts in chrt_parts.items():
                    siblings = catalog.chrt_to_skus.get(chrt_id, [])
                    broken_siblings = [s for s in siblings if s in bad_for_wh]
                    if broken_siblings:
                        report.issues.append(
                            SyncIssue(
                                category=IssueCategory.MULTI_SKU_CONFLICT,
                                barcode=", ".join(siblings),
                                chrt_id=chrt_id,
                                warehouse=wh.name,
                                reason=(
                                    f"Для размера chrtId={chrt_id} на складе «{wh.name}» один из баркодов "
                                    f"({', '.join(broken_siblings)}) содержит ошибку/конфликт — пропущено."
                                ),
                            )
                        )
                        continue

                    raw_total = sum(amt for _, amt in parts)
                    if len(parts) > 1:
                        wh_multi_sku += 1

                    if self._settings.subtract_active_orders:
                        ordered = active_order_counts.get((wh.id, chrt_id), 0)
                        if ordered > 0:
                            wh_orders_sub += ordered
                            net = raw_total - ordered
                            if net < 0:
                                report.issues.append(
                                    SyncIssue(
                                        category=IssueCategory.OVERSELL_CLAMPED,
                                        barcode=", ".join(s for s, _ in parts),
                                        chrt_id=chrt_id,
                                        warehouse=wh.name,
                                        raw_value=f"{raw_total} - {ordered}",
                                        reason=(
                                            f"Остаток на складе «{wh.name}» ушёл в минус после вычета "
                                            f"{ordered} активных заказов ({raw_total} - {ordered} = {net}); передано 0"
                                        ),
                                    )
                                )
                                net = 0
                            desired_stocks[chrt_id] = net
                        else:
                            desired_stocks[chrt_id] = raw_total
                    else:
                        desired_stocks[chrt_id] = raw_total

                report.matched_chrts += len(desired_stocks)
                report.multi_sku_aggregated += wh_multi_sku
                report.active_orders_subtracted += wh_orders_sub

                if not desired_stocks:
                    continue

                current_stocks = self._wb.get_stocks(wh.id, sorted(desired_stocks.keys()))

                # Per-warehouse Circuit Breaker checks
                new_zeroings = sum(
                    1
                    for cid, desired_amt in desired_stocks.items()
                    if desired_amt == 0 and current_stocks.get(cid, 0) > 0
                )
                zero_ratio = new_zeroings / max(len(desired_stocks), 1)
                if (
                    new_zeroings >= self._settings.circuit_breaker_min_zero_count
                    and zero_ratio >= self._settings.circuit_breaker_zero_ratio
                ):
                    breaker_reasons.append(
                        f"склад «{wh.name}»: массовое обнуление {new_zeroings} из {len(desired_stocks)} "
                        f"({zero_ratio * 100:.1f}% >= {self._settings.circuit_breaker_zero_ratio * 100:.0f}%)"
                    )

                prev_wh_raw = self._storage.get_kv(f"last_good_matched:{wh.id}")
                prev_wh = int(prev_wh_raw) if (prev_wh_raw and prev_wh_raw.isdigit()) else 0
                # For single-warehouse mode fall back to catalog size; for multi-warehouse use warehouse's own baseline
                if len(resolved_whs) == 1 and not csv_res.has_warehouse_column:
                    baseline_size = max(prev_wh, len(catalog.chrt_to_skus))
                else:
                    baseline_size = max(prev_wh, len(current_stocks))
                valid_ratio = len(desired_stocks) / max(baseline_size, 1)
                if (
                    baseline_size >= 100
                    and valid_ratio < self._settings.circuit_breaker_min_valid_ratio
                ):
                    breaker_reasons.append(
                        f"склад «{wh.name}»: резкое сокращение выгрузки ({len(desired_stocks)} из "
                        f"{baseline_size}, {valid_ratio * 100:.1f}% < "
                        f"{self._settings.circuit_breaker_min_valid_ratio * 100:.0f}%)"
                    )

                planned_per_wh.append((csv_key, wh, desired_stocks, current_stocks, wh_orders_sub, wh_multi_sku))

            if total_not_in_wb > self._settings.unknown_sku_warn_threshold:
                report.warnings.append(
                    f"Много баркодов вне WB: {total_not_in_wb} "
                    f"(порог предупреждения: {self._settings.unknown_sku_warn_threshold})."
                )

            if not planned_per_wh:
                report.status = RunStatus.WARNING
                report.message = "Ни один валидный баркод из CSV не совпал с каталогом WB."
                return self._finalize(report, started_mono)

            if breaker_reasons and not is_confirmed:
                report.status = RunStatus.NEEDS_CONFIRMATION
                report.message = (
                    "Сработал предохранитель (Circuit Breaker): "
                    + "; ".join(breaker_reasons)
                    + ". Запись на WB приостановлена. Подтвердите обновление на веб-странице "
                    "или запустите с флагом --confirm."
                )
                self._send_alert(report.status, report.message, {"file_hash": report.file_hash})
                return self._finalize(report, started_mono)

            # 7. Push per-warehouse stock updates
            total_failed = 0
            for _csv_key, wh, desired_stocks, current_stocks, wh_orders_sub, wh_multi_sku in planned_per_wh:
                changed_items = {
                    cid: amt
                    for cid, amt in desired_stocks.items()
                    if current_stocks.get(cid) != amt
                }
                to_send = (
                    changed_items
                    if (self._settings.delta_sync_enabled and not force_full)
                    else desired_stocks
                )
                wh_unchanged = len(desired_stocks) - len(changed_items)
                report.unchanged_count += wh_unchanged

                wh_updated = 0
                wh_errors = 0

                if dry_run:
                    wh_updated = len(to_send)
                elif to_send:
                    succeeded, failed = self._wb.update_stocks(wh.id, to_send)
                    wh_updated = len(succeeded)
                    wh_errors = len(failed)
                    total_failed += wh_errors

                    for cid, err_msg in failed:
                        skus = catalog.chrt_to_skus.get(cid, [str(cid)])
                        report.issues.append(
                            SyncIssue(
                                category=IssueCategory.WB_API_ERROR,
                                barcode=", ".join(skus),
                                chrt_id=cid,
                                warehouse=wh.name,
                                raw_value=str(to_send.get(cid)),
                                reason=err_msg,
                            )
                        )

                    # Post-PUT spot verification against silent HTTP 204
                    if self._verify_after_put and succeeded:
                        sample_ids = succeeded[:100]
                        verified = self._wb.get_stocks(wh.id, sample_ids)
                        mismatches = [
                            cid for cid in sample_ids if verified.get(cid) != to_send.get(cid)
                        ]
                        if mismatches:
                            report.warnings.append(
                                f"Склад «{wh.name}»: контрольная сверка после PUT выявила "
                                f"расхождение по {len(mismatches)} из {len(sample_ids)} размеров."
                            )

                report.updated_count += wh_updated
                report.warehouse_summaries.append(
                    {
                        "warehouse_id": wh.id,
                        "warehouse_name": wh.name,
                        "matched_chrts": len(desired_stocks),
                        "multi_sku_aggregated": wh_multi_sku,
                        "active_orders_subtracted": wh_orders_sub,
                        "updated_count": wh_updated,
                        "unchanged_count": wh_unchanged,
                        "errors_count": wh_errors,
                        "supply_id": self._storage.get_supply_id(wh.id),
                    }
                )

            missing_kiz_count = sum(
                1 for i in report.issues if i.category == IssueCategory.MISSING_MARKING_CODE
            )
            marking_err_count = sum(
                1 for i in report.issues if i.category == IssueCategory.MARKING_API_ERROR
            )

            if dry_run:
                report.status = RunStatus.WARNING if report.warnings else RunStatus.OK
                report.message = (
                    f"[DRY-RUN] Запланировано обновить {report.updated_count} размеров "
                    f"(без изменений: {report.unchanged_count}, вычтено заказов: {report.active_orders_subtracted}, "
                    f"маркировка к привязке: {report.marking_orders_processed})."
                )
            elif total_failed and not report.updated_count:
                report.status = RunStatus.ERROR
                report.message = f"Не удалось обновить остатки: {total_failed} ошибок WB API."
            elif total_failed or marking_err_count or report.warnings or missing_kiz_count:
                report.status = RunStatus.WARNING
                parts_msg = [
                    f"обновлено {report.updated_count}",
                    f"без изменений {report.unchanged_count}",
                    f"вычтено заказов {report.active_orders_subtracted}",
                ]
                if report.marking_orders_processed:
                    parts_msg.append(f"маркировано {report.marking_orders_processed}")
                if missing_kiz_count:
                    parts_msg.append(f"без кода ЧЗ: {missing_kiz_count}")
                if total_failed or marking_err_count:
                    parts_msg.append(f"ошибок API: {total_failed + marking_err_count}")
                report.message = "Синхронизация завершена с предупреждениями: " + ", ".join(parts_msg) + "."
            else:
                report.status = RunStatus.OK
                report.message = (
                    f"Синхронизация успешна: обновлено {report.updated_count}, "
                    f"без изменений {report.unchanged_count}, "
                    f"вычтено заказов {report.active_orders_subtracted}, "
                    f"маркировано {report.marking_orders_processed}."
                )

            return self._finalize(report, started_mono)

        except WBAuthError as exc:
            report.status = RunStatus.AUTH_ERROR
            report.message = f"Ошибка авторизации WB API (проверьте токен): {exc}"
            self._send_alert(report.status, report.message)
            return self._finalize(report, started_mono)
        except (WBWarehouseError, WBClientError) as exc:
            report.status = RunStatus.ERROR
            report.message = f"Ошибка взаимодействия с WB API: {exc}"
            logger.exception("Sync run failed with WBClientError")
            return self._finalize(report, started_mono)
        except Exception as exc:
            report.status = RunStatus.ERROR
            report.message = f"Непредвиденная ошибка синхронизации: {exc}"
            logger.exception("Unexpected error during sync run")
            return self._finalize(report, started_mono)
        finally:
            self._run_lock.release()
