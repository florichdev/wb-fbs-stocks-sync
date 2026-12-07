"""CSV parsing (2-column and 3-column multi-warehouse) and Chestny ZNAK marking codes parser."""

from __future__ import annotations

import csv
import hashlib
import io
import re
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from .models import CsvParseResult, IssueCategory, MarkingCode, SyncIssue

MAX_REASONABLE_STOCK = 10_000_000
INT_PATTERN = re.compile(r"^[+-]?\d+$")
HEADER_BARCODE_NAMES = frozenset({"баркод", "barcode", "sku", "штрихкод"})
HEADER_WAREHOUSE_NAMES = frozenset({"склад", "warehouse", "wh"})
HEADER_AMOUNT_NAMES = frozenset({"остаток", "amount", "stock", "qty", "quantity", "количество"})

# Chestny ZNAK GS1 DataMatrix: 01 + 14-digit GTIN + 21 + serial + optional (\x1d + 93 + crypto)
KIZ_PATTERN = re.compile(r"^01(\d{14})21([^\x1d\r\n]{6,20})(?:\x1d.*)?$")


class FileBeingWrittenError(RuntimeError):
    """Raised when stocks.csv keeps changing size/mtime during stability check."""


def _read_bytes_with_stability_check(
    path: Path, stability_delay: float, max_attempts: int = 3
) -> tuple[bytes, float]:
    """Read file bytes only after confirming size and mtime are stable."""
    for attempt in range(max_attempts):
        st1 = path.stat()
        if stability_delay > 0:
            time.sleep(stability_delay)
            st2 = path.stat()
            if st1.st_size != st2.st_size or st1.st_mtime_ns != st2.st_mtime_ns:
                if attempt + 1 < max_attempts:
                    continue
                raise FileBeingWrittenError(
                    f"Файл {path} изменяется в процессе чтения (размер/mtime нестабильны)"
                )
        raw = path.read_bytes()
        st3 = path.stat()
        if st1.st_mtime_ns != st3.st_mtime_ns or len(raw) != st3.st_size:
            if attempt + 1 < max_attempts:
                continue
            raise FileBeingWrittenError(
                f"Файл {path} был перезаписан во время чтения"
            )
        return raw, st3.st_mtime
    raise FileBeingWrittenError(f"Не удалось стабильно прочитать файл {path}")


def _decode_text(raw: bytes) -> tuple[str, str]:
    for enc in ("utf-8-sig", "utf-8", "cp1251"):
        try:
            return raw.decode(enc), enc
        except UnicodeDecodeError:
            continue
    raise ValueError("Не удалось декодировать CSV (поддерживаются UTF-8 и CP1251)")


def _detect_delimiter(first_line: str) -> str:
    if ";" in first_line:
        return ";"
    if "," in first_line:
        return ","
    if "\t" in first_line:
        return "\t"
    return ";"


def parse_stocks_csv(
    path: Path,
    *,
    default_warehouse: str = "Основной склад",
    now: Optional[datetime] = None,
    stability_delay_seconds: float = 0.5,
) -> CsvParseResult:
    """Read, validate, and classify all rows from 2-column or 3-column stocks.csv."""
    now_dt = now or datetime.now(timezone.utc)
    if not path.exists() or not path.is_file():
        return CsvParseResult(file_path=str(path), file_exists=False)

    raw, mtime_ts = _read_bytes_with_stability_check(path, stability_delay_seconds)
    file_mtime = datetime.fromtimestamp(mtime_ts, tz=timezone.utc)
    file_age = max(0.0, (now_dt - file_mtime).total_seconds())
    file_hash = hashlib.sha256(raw).hexdigest()

    result = CsvParseResult(
        file_path=str(path),
        file_exists=True,
        file_mtime=file_mtime,
        file_age_seconds=file_age,
        file_size_bytes=len(raw),
        file_hash=file_hash,
    )

    if not raw.strip():
        return result

    text, encoding_used = _decode_text(raw)
    result.encoding_used = encoding_used

    lines = text.splitlines()
    if not lines:
        return result

    delimiter = _detect_delimiter(lines[0])
    result.delimiter_used = delimiter

    reader = csv.reader(io.StringIO(text), delimiter=delimiter)
    first_row = next(reader, None)
    if first_row is None:
        return result

    rows_iter = list(reader)
    start_line = 2

    bc_idx = 0
    wh_idx: Optional[int] = None
    amt_idx = 1
    expected_cols = 2

    norm_first = [c.strip().lower() for c in first_row]
    is_3col_header = (
        len(norm_first) == 3
        and any(c in HEADER_BARCODE_NAMES for c in norm_first)
        and any(c in HEADER_WAREHOUSE_NAMES for c in norm_first)
        and any(c in HEADER_AMOUNT_NAMES for c in norm_first)
    )
    is_2col_header = (
        len(norm_first) == 2
        and norm_first[0] in HEADER_BARCODE_NAMES
        and norm_first[1] in HEADER_AMOUNT_NAMES
    )

    if is_3col_header:
        result.has_warehouse_column = True
        expected_cols = 3
        for idx, col in enumerate(norm_first):
            if col in HEADER_BARCODE_NAMES:
                bc_idx = idx
            elif col in HEADER_WAREHOUSE_NAMES:
                wh_idx = idx
            elif col in HEADER_AMOUNT_NAMES:
                amt_idx = idx
    elif is_2col_header:
        result.has_warehouse_column = False
        expected_cols = 2
    else:
        rows_iter.insert(0, first_row)
        start_line = 1
        if len(first_row) == 3:
            result.has_warehouse_column = True
            expected_cols = 3
            bc_idx, wh_idx, amt_idx = 0, 1, 2

    # Track occurrences per (warehouse_key, barcode)
    occurrences: dict[tuple[str, str], list[tuple[int, int]]] = defaultdict(list)
    wh_bad: dict[str, set[str]] = defaultdict(set)

    for offset, row in enumerate(rows_iter):
        line_no = start_line + offset
        if not row or all(not cell.strip() for cell in row):
            continue

        result.total_rows += 1

        if len(row) != expected_cols:
            raw_joined = delimiter.join(row)
            bc_guess = row[0].strip() if row else ""
            wh_guess = row[wh_idx].strip() if (wh_idx is not None and len(row) > wh_idx) else default_warehouse
            if bc_guess:
                wh_bad[wh_guess].add(bc_guess)
                result.bad_barcodes.add(bc_guess)
            result.issues.append(
                SyncIssue(
                    category=IssueCategory.INVALID_ROW,
                    barcode=bc_guess or f"<строка {line_no}>",
                    line_number=line_no,
                    raw_value=raw_joined,
                    warehouse=wh_guess,
                    reason=f"Ожидалось {expected_cols} колонки, получено {len(row)}",
                )
            )
            continue

        barcode = row[bc_idx].strip()
        wh_key = row[wh_idx].strip() if wh_idx is not None else default_warehouse
        raw_amount = row[amt_idx].strip()

        if not wh_key:
            if barcode:
                wh_bad[default_warehouse].add(barcode)
                result.bad_barcodes.add(barcode)
            result.issues.append(
                SyncIssue(
                    category=IssueCategory.INVALID_ROW,
                    barcode=barcode or f"<строка {line_no}>",
                    line_number=line_no,
                    raw_value=raw_amount,
                    warehouse="",
                    reason="Пустое название склада",
                )
            )
            continue

        if not barcode or any(ch.isspace() for ch in barcode):
            result.issues.append(
                SyncIssue(
                    category=IssueCategory.INVALID_ROW,
                    barcode=barcode or f"<строка {line_no}>",
                    line_number=line_no,
                    raw_value=raw_amount,
                    warehouse=wh_key,
                    reason="Пустой или некорректный баркод",
                )
            )
            continue

        if not raw_amount:
            wh_bad[wh_key].add(barcode)
            result.bad_barcodes.add(barcode)
            result.issues.append(
                SyncIssue(
                    category=IssueCategory.INVALID_ROW,
                    barcode=barcode,
                    line_number=line_no,
                    raw_value=raw_amount,
                    warehouse=wh_key,
                    reason="Пустое значение остатка",
                )
            )
            continue

        if not INT_PATTERN.match(raw_amount):
            wh_bad[wh_key].add(barcode)
            result.bad_barcodes.add(barcode)
            reason = (
                f"Дробное значение остатка ({raw_amount})"
                if ("," in raw_amount or "." in raw_amount)
                else f"Нечисловое значение остатка ({raw_amount})"
            )
            result.issues.append(
                SyncIssue(
                    category=IssueCategory.INVALID_ROW,
                    barcode=barcode,
                    line_number=line_no,
                    raw_value=raw_amount,
                    warehouse=wh_key,
                    reason=reason,
                )
            )
            continue

        amount = int(raw_amount)
        if amount < 0:
            wh_bad[wh_key].add(barcode)
            result.bad_barcodes.add(barcode)
            result.issues.append(
                SyncIssue(
                    category=IssueCategory.INVALID_ROW,
                    barcode=barcode,
                    line_number=line_no,
                    raw_value=raw_amount,
                    warehouse=wh_key,
                    reason=f"Отрицательный остаток ({amount})",
                )
            )
            continue

        if amount > MAX_REASONABLE_STOCK:
            wh_bad[wh_key].add(barcode)
            result.bad_barcodes.add(barcode)
            result.issues.append(
                SyncIssue(
                    category=IssueCategory.INVALID_ROW,
                    barcode=barcode,
                    line_number=line_no,
                    raw_value=raw_amount,
                    warehouse=wh_key,
                    reason=f"Слишком большой остаток ({amount} > {MAX_REASONABLE_STOCK})",
                )
            )
            continue

        occurrences[(wh_key, barcode)].append((line_no, amount))

    wh_stocks: dict[str, dict[str, int]] = defaultdict(dict)

    for (wh_key, barcode), items in occurrences.items():
        if barcode in wh_bad.get(wh_key, set()):
            lines_str = ", ".join(str(ln) for ln, _ in items)
            vals_str = ", ".join(str(val) for _, val in items)
            result.issues.append(
                SyncIssue(
                    category=IssueCategory.CONFLICTING_DUPLICATE,
                    barcode=barcode,
                    line_number=items[0][0],
                    raw_value=vals_str,
                    warehouse=wh_key,
                    reason=f"Баркод имеет и валидную (стр. {lines_str}), и битую строку на складе «{wh_key}» — пропущен",
                )
            )
            continue

        if len(items) == 1:
            wh_stocks[wh_key][barcode] = items[0][1]
            continue

        unique_amounts = {val for _, val in items}
        lines_str = ", ".join(str(ln) for ln, _ in items)
        vals_str = ", ".join(str(val) for _, val in items)
        if len(unique_amounts) == 1:
            wh_stocks[wh_key][barcode] = items[0][1]
            result.issues.append(
                SyncIssue(
                    category=IssueCategory.IDENTICAL_DUPLICATE,
                    barcode=barcode,
                    line_number=items[0][0],
                    raw_value=str(items[0][1]),
                    warehouse=wh_key,
                    reason=f"Идентичный дубль в строках {lines_str} на складе «{wh_key}» (остаток {items[0][1]}) — дедуплицирован",
                )
            )
        else:
            wh_bad[wh_key].add(barcode)
            result.bad_barcodes.add(barcode)
            result.issues.append(
                SyncIssue(
                    category=IssueCategory.CONFLICTING_DUPLICATE,
                    barcode=barcode,
                    line_number=items[0][0],
                    raw_value=vals_str,
                    warehouse=wh_key,
                    reason=f"Конфликт дублей в строках {lines_str} на складе «{wh_key}»: разные остатки ({vals_str}) — пропущен",
                )
            )

    result.warehouse_stocks = dict(wh_stocks)
    result.warehouse_bad_barcodes = {k: set(v) for k, v in wh_bad.items()}

    # Populate flat valid_barcodes for single-warehouse compatibility
    if len(result.warehouse_stocks) == 1:
        only_map = next(iter(result.warehouse_stocks.values()))
        result.valid_barcodes = dict(only_map)
    else:
        for wh_map in result.warehouse_stocks.values():
            for bc, amt in wh_map.items():
                result.valid_barcodes[bc] = amt

    return result


def parse_marking_codes(path: Path) -> list[MarkingCode]:
    """Parse Chestny ZNAK DataMatrix codes preserving GS (0x1d) separators."""
    if not path.exists() or not path.is_file():
        return []
    raw = path.read_bytes()
    text, _ = _decode_text(raw)
    codes: list[MarkingCode] = []
    seen_raw: set[str] = set()
    for line_no, raw_line in enumerate(re.split(r"\r?\n", text), start=1):
        # Preserve \x1d (ASCII 29 GS) — never use str.splitlines() which splits on \x1d!
        code = raw_line.strip(" \t\r\n")
        if not code or code in seen_raw:
            continue
        m = KIZ_PATTERN.match(code)
        if not m:
            continue
        gtin14 = m.group(1)
        serial = m.group(2)
        # EAN-13 inside 14-digit GTIN (strip leading '0' if present)
        ean13 = gtin14[1:] if gtin14.startswith("0") else gtin14
        seen_raw.add(code)
        codes.append(
            MarkingCode(
                raw_code=code,
                ean13=ean13,
                gtin14=gtin14,
                serial=serial,
                line_number=line_no,
            )
        )
    return codes
