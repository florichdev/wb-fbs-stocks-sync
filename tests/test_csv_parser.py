"""Unit tests for 2-column & 3-column CSV parsing, anomaly detection, and marking codes."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import pytest

from wb_stocks_service.csv_parser import (
    FileBeingWrittenError,
    parse_marking_codes,
    parse_stocks_csv,
)
from wb_stocks_service.models import IssueCategory

SAMPLE_CSV = Path(__file__).resolve().parent.parent / "examples" / "stocks_sample.csv"
SAMPLE_KIZ = Path(__file__).resolve().parent.parent / "examples" / "marking_codes_sample.txt"


def test_parse_multi_warehouse_sample_stocks_csv() -> None:
    res = parse_stocks_csv(SAMPLE_CSV, stability_delay_seconds=0.0)
    assert res.file_exists is True
    assert res.delimiter_used == ";"
    assert res.has_warehouse_column is True
    assert res.total_rows == 19
    assert set(res.warehouse_stocks.keys()) == {"Основной", "Химки"}

    invalid = [i for i in res.issues if i.category == IssueCategory.INVALID_ROW]
    conflicting = [i for i in res.issues if i.category == IssueCategory.CONFLICTING_DUPLICATE]
    identical = [i for i in res.issues if i.category == IssueCategory.IDENTICAL_DUPLICATE]

    # 4 bad rows on Основной (-3, н/д, 12,5, empty) + 1 bad row on Химки (н/д) = 5
    assert len(invalid) == 5
    assert "4600000001097" not in res.warehouse_stocks["Основной"]
    assert "4600000001103" not in res.warehouse_stocks["Основной"]
    assert "4600000001110" not in res.warehouse_stocks["Основной"]
    assert "4600000001127" not in res.warehouse_stocks["Основной"]
    assert "4600000001134" not in res.warehouse_stocks["Химки"]

    # Conflicting duplicate on Основной: 4600000001080 (18 vs 42) -> excluded
    assert len(conflicting) == 1
    assert conflicting[0].barcode == "4600000001080"
    assert "4600000001080" not in res.warehouse_stocks["Основной"]

    # Identical duplicate on Основной: 4600000001073 (30) -> kept once
    assert len(identical) == 1
    assert res.warehouse_stocks["Основной"]["4600000001073"] == 30

    assert len(res.warehouse_stocks["Основной"]) == 7
    assert len(res.warehouse_stocks["Химки"]) == 4


def test_parse_sample_marking_codes_preserves_gs_and_extracts_ean13() -> None:
    codes = parse_marking_codes(SAMPLE_KIZ)
    assert len(codes) == 4
    eans = [c.ean13 for c in codes]
    assert eans == [
        "4600000001011",
        "4600000001028",
        "4600000001035",
        "4600000001042",
    ]
    assert all("\x1d93" in c.raw_code for c in codes)


def test_missing_file(tmp_path: Path) -> None:
    res = parse_stocks_csv(tmp_path / "does_not_exist.csv", stability_delay_seconds=0.0)
    assert res.file_exists is False
    assert res.total_rows == 0


def test_2col_cp1251_and_edge_anomalies(tmp_path: Path) -> None:
    csv_file = tmp_path / "stocks.csv"
    content = (
        "баркод;остаток\r\n"
        "1000000000001;10\r\n"
        "1000000000002;-5\r\n"
        "1000000000003;abc\r\n"
        "1000000000004;12,5\r\n"
        "1000000000005;\r\n"
        "1000000000006;5;extra\r\n"
        "1000000000007;20\r\n"
        "1000000000007;30\r\n"
        "1000000000008;15\r\n"
        "1000000000008;15\r\n"
        "1000000000009;10\r\n"
        "1000000000009;н/д\r\n"
        "1000000000010;999999999\r\n"
    )
    csv_file.write_bytes(content.encode("cp1251"))

    res = parse_stocks_csv(
        csv_file,
        now=datetime.now(timezone.utc),
        stability_delay_seconds=0.0,
    )
    assert res.encoding_used == "cp1251"
    assert res.has_warehouse_column is False
    assert res.valid_barcodes == {
        "1000000000001": 10,
        "1000000000008": 15,
    }
    assert "1000000000007" not in res.valid_barcodes
    assert "1000000000009" not in res.valid_barcodes
    assert "1000000000010" not in res.valid_barcodes


def test_stability_check_detects_concurrent_write(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    csv_file = tmp_path / "stocks.csv"
    csv_file.write_text("баркод;остаток\n111;5\n", encoding="utf-8")

    def mutating_sleep(_sec: float) -> None:
        with csv_file.open("a", encoding="utf-8") as f:
            f.write("222;10\n")

    monkeypatch.setattr("wb_stocks_service.csv_parser.time.sleep", mutating_sleep)
    with pytest.raises(FileBeingWrittenError):
        parse_stocks_csv(csv_file, stability_delay_seconds=0.01)
