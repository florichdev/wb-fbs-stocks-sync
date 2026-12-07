"""SQLite persistence for sync runs, issues, marking assignments, and confirmations."""

from __future__ import annotations

import json
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

from .models import IssueCategory, RunStatus, SyncIssue, SyncRunReport

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS sync_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    started_at TEXT NOT NULL,
    finished_at TEXT NOT NULL,
    duration_ms REAL NOT NULL,
    status TEXT NOT NULL,
    message TEXT NOT NULL,
    warehouse_id INTEGER,
    warehouse_name TEXT NOT NULL DEFAULT '',
    file_mtime TEXT,
    file_age_seconds REAL,
    file_hash TEXT NOT NULL DEFAULT '',
    total_csv_rows INTEGER NOT NULL DEFAULT 0,
    valid_csv_skus INTEGER NOT NULL DEFAULT 0,
    matched_chrts INTEGER NOT NULL DEFAULT 0,
    multi_sku_aggregated INTEGER NOT NULL DEFAULT 0,
    active_orders_subtracted INTEGER NOT NULL DEFAULT 0,
    marking_orders_processed INTEGER NOT NULL DEFAULT 0,
    updated_count INTEGER NOT NULL DEFAULT 0,
    unchanged_count INTEGER NOT NULL DEFAULT 0,
    invalid_rows_count INTEGER NOT NULL DEFAULT 0,
    conflicting_duplicates_count INTEGER NOT NULL DEFAULT 0,
    identical_duplicates_count INTEGER NOT NULL DEFAULT 0,
    not_in_wb_count INTEGER NOT NULL DEFAULT 0,
    wb_api_errors_count INTEGER NOT NULL DEFAULT 0,
    api_requests_count INTEGER NOT NULL DEFAULT 0,
    dry_run INTEGER NOT NULL DEFAULT 0,
    warnings_json TEXT NOT NULL DEFAULT '[]',
    warehouse_summaries_json TEXT NOT NULL DEFAULT '[]'
);

CREATE TABLE IF NOT EXISTS run_issues (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id INTEGER NOT NULL REFERENCES sync_runs(id) ON DELETE CASCADE,
    category TEXT NOT NULL,
    barcode TEXT NOT NULL,
    line_number INTEGER,
    raw_value TEXT,
    chrt_id INTEGER,
    warehouse TEXT,
    reason TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_run_issues_run_cat ON run_issues(run_id, category);

CREATE TABLE IF NOT EXISTS confirmed_hashes (
    file_hash TEXT PRIMARY KEY,
    confirmed_at TEXT NOT NULL,
    confirmed_by TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS marking_assignments (
    order_id INTEGER PRIMARY KEY,
    warehouse_id INTEGER NOT NULL,
    supply_id TEXT NOT NULL,
    barcode TEXT NOT NULL,
    article TEXT NOT NULL DEFAULT '',
    sgtin TEXT NOT NULL UNIQUE,
    assigned_at TEXT NOT NULL,
    verified INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS kv_state (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""


def _dt_to_iso(dt: Optional[datetime]) -> Optional[str]:
    return dt.isoformat() if dt is not None else None


def _iso_to_dt(raw: Optional[str]) -> Optional[datetime]:
    if not raw:
        return None
    return datetime.fromisoformat(raw)


class StateStorage:
    """Thread-safe SQLite store for service state, marking assignments, and run history."""

    def __init__(self, db_path: Path) -> None:
        self._db_path = db_path
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self._db_path), timeout=15.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA journal_mode = WAL")
        return conn

    def _init_db(self) -> None:
        with self._lock, self._connect() as conn:
            conn.executescript(SCHEMA_SQL)
            # Lightweight migrations for DBs created in Round 1
            run_cols = {
                row["name"] for row in conn.execute("PRAGMA table_info(sync_runs)").fetchall()
            }
            if "active_orders_subtracted" not in run_cols:
                conn.execute("ALTER TABLE sync_runs ADD COLUMN active_orders_subtracted INTEGER NOT NULL DEFAULT 0")
            if "marking_orders_processed" not in run_cols:
                conn.execute("ALTER TABLE sync_runs ADD COLUMN marking_orders_processed INTEGER NOT NULL DEFAULT 0")
            if "warehouse_summaries_json" not in run_cols:
                conn.execute("ALTER TABLE sync_runs ADD COLUMN warehouse_summaries_json TEXT NOT NULL DEFAULT '[]'")

            issue_cols = {
                row["name"] for row in conn.execute("PRAGMA table_info(run_issues)").fetchall()
            }
            if "warehouse" not in issue_cols:
                conn.execute("ALTER TABLE run_issues ADD COLUMN warehouse TEXT")

    def save_run(self, report: SyncRunReport) -> int:
        with self._lock, self._connect() as conn:
            cur = conn.execute(
                """
                INSERT INTO sync_runs (
                    started_at, finished_at, duration_ms, status, message,
                    warehouse_id, warehouse_name, file_mtime, file_age_seconds, file_hash,
                    total_csv_rows, valid_csv_skus, matched_chrts, multi_sku_aggregated,
                    active_orders_subtracted, marking_orders_processed,
                    updated_count, unchanged_count, invalid_rows_count,
                    conflicting_duplicates_count, identical_duplicates_count,
                    not_in_wb_count, wb_api_errors_count, api_requests_count,
                    dry_run, warnings_json, warehouse_summaries_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    _dt_to_iso(report.started_at or datetime.now(timezone.utc)),
                    _dt_to_iso(report.finished_at or datetime.now(timezone.utc)),
                    report.duration_ms,
                    report.status.value,
                    report.message,
                    report.warehouse_id,
                    report.warehouse_name,
                    _dt_to_iso(report.file_mtime),
                    report.file_age_seconds,
                    report.file_hash,
                    report.total_csv_rows,
                    report.valid_csv_skus,
                    report.matched_chrts,
                    report.multi_sku_aggregated,
                    report.active_orders_subtracted,
                    report.marking_orders_processed,
                    report.updated_count,
                    report.unchanged_count,
                    report.invalid_rows_count,
                    report.conflicting_duplicates_count,
                    report.identical_duplicates_count,
                    report.not_in_wb_count,
                    report.wb_api_errors_count,
                    report.api_requests_count,
                    1 if report.dry_run else 0,
                    json.dumps(report.warnings, ensure_ascii=False),
                    json.dumps(report.warehouse_summaries, ensure_ascii=False),
                ),
            )
            run_id = int(cur.lastrowid)
            if report.issues:
                conn.executemany(
                    """
                    INSERT INTO run_issues (run_id, category, barcode, line_number, raw_value, chrt_id, warehouse, reason)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    [
                        (
                            run_id,
                            iss.category.value,
                            iss.barcode,
                            iss.line_number,
                            iss.raw_value,
                            iss.chrt_id,
                            iss.warehouse,
                            iss.reason,
                        )
                        for iss in report.issues
                    ],
                )
            if report.status in (RunStatus.OK, RunStatus.WARNING) and not report.dry_run:
                if report.valid_csv_skus > 0:
                    conn.execute(
                        "INSERT OR REPLACE INTO kv_state (key, value) VALUES ('last_good_valid_skus', ?)",
                        (str(report.valid_csv_skus),),
                    )
                for ws in report.warehouse_summaries:
                    wh_id = ws.get("warehouse_id")
                    matched = ws.get("matched_chrts", 0)
                    if wh_id and matched > 0:
                        conn.execute(
                            "INSERT OR REPLACE INTO kv_state (key, value) VALUES (?, ?)",
                            (f"last_good_matched:{wh_id}", str(matched)),
                        )
            report.run_id = run_id
            return run_id

    def _row_to_report(self, row: sqlite3.Row, issues: list[SyncIssue]) -> SyncRunReport:
        return SyncRunReport(
            run_id=int(row["id"]),
            started_at=_iso_to_dt(row["started_at"]),
            finished_at=_iso_to_dt(row["finished_at"]),
            duration_ms=float(row["duration_ms"]),
            status=RunStatus(row["status"]),
            message=str(row["message"]),
            warehouse_id=row["warehouse_id"],
            warehouse_name=str(row["warehouse_name"]),
            file_mtime=_iso_to_dt(row["file_mtime"]),
            file_age_seconds=row["file_age_seconds"],
            file_hash=str(row["file_hash"]),
            total_csv_rows=int(row["total_csv_rows"]),
            valid_csv_skus=int(row["valid_csv_skus"]),
            matched_chrts=int(row["matched_chrts"]),
            multi_sku_aggregated=int(row["multi_sku_aggregated"]),
            active_orders_subtracted=int(row["active_orders_subtracted"] or 0),
            marking_orders_processed=int(row["marking_orders_processed"] or 0),
            updated_count=int(row["updated_count"]),
            unchanged_count=int(row["unchanged_count"]),
            invalid_rows_count=int(row["invalid_rows_count"]),
            conflicting_duplicates_count=int(row["conflicting_duplicates_count"]),
            identical_duplicates_count=int(row["identical_duplicates_count"]),
            not_in_wb_count=int(row["not_in_wb_count"]),
            wb_api_errors_count=int(row["wb_api_errors_count"]),
            api_requests_count=int(row["api_requests_count"]),
            dry_run=bool(row["dry_run"]),
            warnings=json.loads(row["warnings_json"] or "[]"),
            warehouse_summaries=json.loads(row["warehouse_summaries_json"] or "[]"),
            issues=issues,
        )

    def _load_issues(self, conn: sqlite3.Connection, run_id: int) -> list[SyncIssue]:
        rows = conn.execute(
            """
            SELECT category, barcode, line_number, raw_value, chrt_id, warehouse, reason
            FROM run_issues
            WHERE run_id = ?
            ORDER BY id ASC
            """,
            (run_id,),
        ).fetchall()
        return [
            SyncIssue(
                category=IssueCategory(r["category"]),
                barcode=str(r["barcode"]),
                line_number=r["line_number"],
                raw_value=r["raw_value"],
                chrt_id=r["chrt_id"],
                warehouse=r["warehouse"],
                reason=str(r["reason"]),
            )
            for r in rows
        ]

    def get_latest_run(self) -> Optional[SyncRunReport]:
        with self._lock, self._connect() as conn:
            row = conn.execute("SELECT * FROM sync_runs ORDER BY id DESC LIMIT 1").fetchone()
            if row is None:
                return None
            issues = self._load_issues(conn, int(row["id"]))
            return self._row_to_report(row, issues)

    def get_run(self, run_id: int) -> Optional[SyncRunReport]:
        with self._lock, self._connect() as conn:
            row = conn.execute("SELECT * FROM sync_runs WHERE id = ?", (run_id,)).fetchone()
            if row is None:
                return None
            issues = self._load_issues(conn, int(row["id"]))
            return self._row_to_report(row, issues)

    def list_runs(self, limit: int = 20) -> list[SyncRunReport]:
        with self._lock, self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM sync_runs ORDER BY id DESC LIMIT ?", (limit,)
            ).fetchall()
            return [self._row_to_report(r, []) for r in rows]

    def confirm_file_hash(self, file_hash: str, confirmed_by: str = "operator") -> None:
        if not file_hash:
            return
        with self._lock, self._connect() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO confirmed_hashes (file_hash, confirmed_at, confirmed_by) VALUES (?, ?, ?)",
                (file_hash, datetime.now(timezone.utc).isoformat(), confirmed_by),
            )

    def is_hash_confirmed(self, file_hash: str) -> bool:
        if not file_hash:
            return False
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "SELECT 1 FROM confirmed_hashes WHERE file_hash = ?", (file_hash,)
            ).fetchone()
            return row is not None

    def get_used_sgtins(self) -> set[str]:
        with self._lock, self._connect() as conn:
            rows = conn.execute("SELECT sgtin FROM marking_assignments").fetchall()
            return {str(r["sgtin"]) for r in rows}

    def get_assigned_order_ids(self) -> set[int]:
        with self._lock, self._connect() as conn:
            rows = conn.execute("SELECT order_id FROM marking_assignments").fetchall()
            return {int(r["order_id"]) for r in rows}

    def save_marking_assignment(
        self,
        *,
        order_id: int,
        warehouse_id: int,
        supply_id: str,
        barcode: str,
        article: str,
        sgtin: str,
        verified: bool = True,
    ) -> None:
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO marking_assignments
                (order_id, warehouse_id, supply_id, barcode, article, sgtin, assigned_at, verified)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    order_id,
                    warehouse_id,
                    supply_id,
                    barcode,
                    article,
                    sgtin,
                    datetime.now(timezone.utc).isoformat(),
                    1 if verified else 0,
                ),
            )

    def list_marking_assignments(self) -> list[dict[str, Any]]:
        with self._lock, self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM marking_assignments ORDER BY assigned_at DESC"
            ).fetchall()
            return [dict(r) for r in rows]

    def get_supply_id(self, warehouse_id: int) -> Optional[str]:
        return self.get_kv(f"marking_supply_id:{warehouse_id}")

    def set_supply_id(self, warehouse_id: int, supply_id: str) -> None:
        self.set_kv(f"marking_supply_id:{warehouse_id}", supply_id)

    def get_kv(self, key: str) -> Optional[str]:
        with self._lock, self._connect() as conn:
            row = conn.execute("SELECT value FROM kv_state WHERE key = ?", (key,)).fetchone()
            return str(row["value"]) if row is not None else None

    def set_kv(self, key: str, value: str) -> None:
        with self._lock, self._connect() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO kv_state (key, value) VALUES (?, ?)", (key, value)
            )
