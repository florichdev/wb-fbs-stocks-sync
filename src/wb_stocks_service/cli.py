"""CLI entry point: daemon mode (sync scheduler + web UI) and single-pass mode (--once)."""

from __future__ import annotations

import argparse
import logging
import sys
import threading
from pathlib import Path
from typing import Optional

import uvicorn

from .config import Settings
from .logging_setup import setup_logging
from .models import RunStatus, SyncRunReport
from .storage import StateStorage
from .sync_engine import SyncEngine
from .web import create_app

logger = logging.getLogger("wb_stocks_service.cli")


def _print_summary(report: SyncRunReport) -> None:
    print("=" * 72)
    print(f"WB FBS Stocks Sync | Проход #{report.run_id} | Статус: {report.status.value}")
    print("-" * 72)
    print(f"Склад(ы):             {report.warehouse_name}")
    print(f"Сообщение:            {report.message}")
    print(f"Строк в CSV:          {report.total_csv_rows} (валидных пар склад+баркод: {report.valid_csv_skus})")
    print(
        f"Совпало размеров WB:  {report.matched_chrts} "
        f"(multi-SKU: {report.multi_sku_aggregated}, вычтено заказов: {report.active_orders_subtracted})"
    )
    print(
        f"Обновлено на WB:      {report.updated_count} | Без изменений: {report.unchanged_count} | "
        f"Маркировано (ЧЗ): {report.marking_orders_processed}"
    )
    print(
        f"Пропущено / ошибки:   битые={report.invalid_rows_count}, "
        f"конфликты={report.conflicting_duplicates_count}, "
        f"нет на WB={report.not_in_wb_count}, "
        f"ошибки API={report.wb_api_errors_count}"
    )
    if report.warehouse_summaries:
        print("По складам:")
        for ws in report.warehouse_summaries:
            print(
                f"  - {ws['warehouse_name']} (ID {ws['warehouse_id']}): "
                f"совпало={ws['matched_chrts']}, вычтено заказов={ws['active_orders_subtracted']}, "
                f"обновлено={ws['updated_count']}, без изм.={ws['unchanged_count']}, "
                f"ошибок={ws['errors_count']}, поставка ЧЗ={ws.get('supply_id') or '—'}"
            )
    print(f"Идентичных дублей:    {report.identical_duplicates_count}")
    print(f"API-запросов:         {report.api_requests_count} | Длительность: {report.duration_ms / 1000:.2f} с")
    if report.warnings:
        print("Предупреждения:")
        for w in report.warnings:
            print(f"  - {w}")
    print("=" * 72)


def _exit_code_for_status(status: RunStatus) -> int:
    if status in (RunStatus.OK, RunStatus.WARNING):
        return 0
    if status == RunStatus.NEEDS_CONFIRMATION:
        return 2
    return 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="wb-stocks-sync",
        description="Сервис синхронизации FBS-остатков для Wildberries",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Выполнить ровно один проход синхронизации и завершиться (для этапа «Проверка»)",
    )
    parser.add_argument(
        "--confirm",
        action="store_true",
        help="Подтвердить выполнение, если сработал предохранитель (Circuit Breaker)",
    )
    parser.add_argument(
        "--full",
        action="store_true",
        help="Отправить все совпавшие размеры, игнорируя дельта-оптимизацию",
    )
    parser.add_argument(
        "--ignore-stale",
        action="store_true",
        help="Игнорировать проверку возраста файла (> 1 ч) — только для ручного тестирования",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Проверить CSV и каталог WB без отправки PUT-запросов на изменение остатков",
    )
    parser.add_argument(
        "--csv",
        type=Path,
        default=None,
        help="Переопределить путь к stocks.csv",
    )
    parser.add_argument(
        "--marking-codes",
        type=Path,
        default=None,
        help="Переопределить путь к файлу кодов маркировки Честного знака",
    )
    parser.add_argument(
        "--web-only",
        action="store_true",
        help="Запустить только веб-интерфейс мониторинга без фоновой синхронизации",
    )
    return parser


def main(argv: Optional[list[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    settings = Settings()
    if args.csv is not None:
        settings.stocks_csv_path = args.csv
    if args.marking_codes is not None:
        settings.marking_codes_path = args.marking_codes

    raw_token = settings.wb_api_token.get_secret_value()
    _, http_audit = setup_logging(
        log_dir=settings.log_dir,
        max_bytes=settings.log_max_bytes,
        backup_count=settings.log_backup_count,
        secrets=(raw_token,) if raw_token else (),
    )

    from .wb_client import WBClient  # local import after logging setup

    storage = StateStorage(settings.db_path)
    wb_client = WBClient(settings=settings, http_audit=http_audit)
    engine = SyncEngine(settings=settings, wb_client=wb_client, storage=storage)

    if args.once:
        try:
            report = engine.run_once(
                force_full=args.full,
                confirm=args.confirm,
                ignore_stale=args.ignore_stale,
                dry_run=args.dry_run,
            )
            _print_summary(report)
            return _exit_code_for_status(report.status)
        finally:
            wb_client.close()
            http_audit.close()

    # Daemon mode: background sync loop + FastAPI monitoring page
    stop_event = threading.Event()
    worker_thread: Optional[threading.Thread] = None

    def _sync_loop() -> None:
        logger.info(
            "Background sync loop started (interval=%ds, csv=%s, warehouse=%s)",
            settings.sync_interval_seconds,
            settings.stocks_csv_path,
            settings.wb_warehouse_name,
        )
        first_pass = True
        while not stop_event.is_set():
            try:
                report = engine.run_once(
                    force_full=args.full and first_pass,
                    confirm=args.confirm and first_pass,
                    ignore_stale=args.ignore_stale,
                    dry_run=args.dry_run,
                )
                logger.info(
                    "Sync pass #%s finished: status=%s updated=%d unchanged=%d errors=%d",
                    report.run_id,
                    report.status.value,
                    report.updated_count,
                    report.unchanged_count,
                    report.wb_api_errors_count,
                )
            except RuntimeError as exc:
                logger.info("Skipped scheduled pass: %s", exc)
            except Exception:
                logger.exception("Unhandled error in background sync loop")
            first_pass = False
            stop_event.wait(timeout=settings.sync_interval_seconds)
        logger.info("Background sync loop stopped")

    def _on_startup() -> None:
        nonlocal worker_thread
        if not args.web_only:
            worker_thread = threading.Thread(
                target=_sync_loop, name="wb-sync-worker", daemon=True
            )
            worker_thread.start()

    def _on_shutdown() -> None:
        stop_event.set()
        if worker_thread is not None and worker_thread.is_alive():
            worker_thread.join(timeout=5.0)
        wb_client.close()
        http_audit.close()

    app = create_app(
        settings=settings,
        storage=storage,
        engine=engine,
        on_startup=_on_startup,
        on_shutdown=_on_shutdown,
    )
    logger.info("Starting Web UI at http://%s:%d", settings.web_host, settings.web_port)
    uvicorn.run(
        app,
        host=settings.web_host,
        port=settings.web_port,
        log_level="warning",
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())

