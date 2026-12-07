"""Domain models for CSV parsing, WB catalog, orders, marking codes, sync runs, and issues."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any, Optional


class RunStatus(str, Enum):
    OK = "OK"
    WARNING = "WARNING"
    ALERT_STALE_FILE = "ALERT_STALE_FILE"
    ALERT_MISSING_FILE = "ALERT_MISSING_FILE"
    NEEDS_CONFIRMATION = "NEEDS_CONFIRMATION"
    AUTH_ERROR = "AUTH_ERROR"
    ERROR = "ERROR"


class IssueCategory(str, Enum):
    INVALID_ROW = "invalid_row"
    CONFLICTING_DUPLICATE = "conflicting_duplicate"
    IDENTICAL_DUPLICATE = "identical_duplicate"
    UNKNOWN_WAREHOUSE = "unknown_warehouse"
    NOT_IN_WB = "not_in_wb"
    MULTI_SKU_CONFLICT = "multi_sku_conflict"
    OVERSELL_CLAMPED = "oversell_clamped"
    MISSING_MARKING_CODE = "missing_marking_code"
    MARKING_API_ERROR = "marking_api_error"
    WB_API_ERROR = "wb_api_error"


@dataclass(frozen=True)
class SyncIssue:
    category: IssueCategory
    barcode: str
    reason: str
    line_number: Optional[int] = None
    raw_value: Optional[str] = None
    chrt_id: Optional[int] = None
    warehouse: Optional[str] = None


@dataclass(frozen=True)
class MarkingCode:
    raw_code: str
    ean13: str
    gtin14: str
    serial: str
    line_number: int


@dataclass(frozen=True)
class OrderInfo:
    id: int
    warehouse_id: int
    chrt_id: int
    skus: tuple[str, ...]
    article: str
    required_meta: tuple[str, ...]
    supplier_status: str
    wb_status: str
    created_at: str = ""
    supply_id: Optional[str] = None


@dataclass
class CsvParseResult:
    file_path: str
    file_exists: bool
    file_mtime: Optional[datetime] = None
    file_age_seconds: Optional[float] = None
    file_size_bytes: int = 0
    file_hash: str = ""
    total_rows: int = 0
    has_warehouse_column: bool = False
    # Per-warehouse stocks: warehouse_key -> {barcode: amount}
    warehouse_stocks: dict[str, dict[str, int]] = field(default_factory=dict)
    warehouse_bad_barcodes: dict[str, set[str]] = field(default_factory=dict)
    # Backward-compatible flat views (for single-warehouse CSVs or aggregate count)
    valid_barcodes: dict[str, int] = field(default_factory=dict)
    bad_barcodes: set[str] = field(default_factory=set)
    issues: list[SyncIssue] = field(default_factory=list)
    encoding_used: str = "utf-8-sig"
    delimiter_used: str = ";"


@dataclass(frozen=True)
class WarehouseInfo:
    id: int
    name: str
    office_id: Optional[int] = None


@dataclass
class CatalogData:
    fetched_at: datetime
    cards_count: int
    sku_to_chrt: dict[str, int]
    chrt_to_skus: dict[int, list[str]]
    sku_to_meta: dict[str, dict[str, str | int]] = field(default_factory=dict)


@dataclass
class SyncRunReport:
    run_id: Optional[int] = None
    started_at: Optional[datetime] = None
    finished_at: Optional[datetime] = None
    duration_ms: float = 0.0
    status: RunStatus = RunStatus.OK
    message: str = ""
    warehouse_id: Optional[int] = None
    warehouse_name: str = ""
    file_mtime: Optional[datetime] = None
    file_age_seconds: Optional[float] = None
    file_hash: str = ""
    total_csv_rows: int = 0
    valid_csv_skus: int = 0
    matched_chrts: int = 0
    multi_sku_aggregated: int = 0
    active_orders_subtracted: int = 0
    marking_orders_processed: int = 0
    updated_count: int = 0
    unchanged_count: int = 0
    invalid_rows_count: int = 0
    conflicting_duplicates_count: int = 0
    identical_duplicates_count: int = 0
    not_in_wb_count: int = 0
    wb_api_errors_count: int = 0
    api_requests_count: int = 0
    dry_run: bool = False
    issues: list[SyncIssue] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    warehouse_summaries: list[dict[str, Any]] = field(default_factory=list)
