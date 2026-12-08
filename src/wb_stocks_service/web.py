"""FastAPI web dashboard and JSON API for monitoring WB stock synchronization."""

from __future__ import annotations

from contextlib import asynccontextmanager
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
import hmac
from typing import Any, Callable, Optional

from fastapi import Depends, FastAPI, Header, HTTPException, Query
from fastapi.responses import HTMLResponse

from .config import Settings
from .models import IssueCategory, RunStatus, SyncRunReport
from .storage import StateStorage
from .sync_engine import SyncEngine

MSK_TZ = timezone(timedelta(hours=3))


def _fmt_dt(dt: Optional[datetime]) -> Optional[str]:
    if dt is None:
        return None
    return dt.astimezone(MSK_TZ).strftime("%d.%m.%Y %H:%M:%S MSK")


def _serialize_report(report: Optional[SyncRunReport]) -> Optional[dict[str, Any]]:
    if report is None:
        return None
    data = asdict(report)
    data["status"] = report.status.value
    data["started_at"] = report.started_at.isoformat() if report.started_at else None
    data["finished_at"] = report.finished_at.isoformat() if report.finished_at else None
    data["file_mtime"] = report.file_mtime.isoformat() if report.file_mtime else None
    data["started_at_msk"] = _fmt_dt(report.started_at)
    data["finished_at_msk"] = _fmt_dt(report.finished_at)
    data["file_mtime_msk"] = _fmt_dt(report.file_mtime)
    data["issues"] = [
        {
            "category": iss.category.value,
            "barcode": iss.barcode,
            "line_number": iss.line_number,
            "raw_value": iss.raw_value,
            "chrt_id": iss.chrt_id,
            "warehouse": iss.warehouse,
            "reason": iss.reason,
        }
        for iss in report.issues
    ]
    return data


DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="ru">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>WB FBS Stocks Sync</title>
<link rel="icon" type="image/svg+xml" href="data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 32 32'%3E%3Crect width='32' height='32' rx='8' fill='%230a0a0a'/%3E%3Cpolygon points='16,5 25.5,10.5 25.5,21.5 16,27 6.5,21.5 6.5,10.5' fill='none' stroke='%23ffffff' stroke-width='1.8' stroke-linejoin='round'/%3E%3Cpath d='M16 5v11m0 0l9.5-5.5M16 16L6.5 10.5' stroke='%23ffffff' stroke-width='1.5' stroke-linecap='round' opacity='.75'/%3E%3C/svg%3E">
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link href="https://fonts.googleapis.com/css2?family=Montserrat:wght@400;500;600;700&display=swap" rel="stylesheet">
<style>
  :root {
    color-scheme: dark;
    --font: 'Montserrat', -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif;
    --mono: ui-monospace, 'Cascadia Mono', 'SFMono-Regular', Menlo, Consolas, monospace;

    /* FlorichDev Graphite Monochrome Design System */
    --bg-app: #18181b;
    --bg-surface: #1e1e22;
    --bg-card: #222226;
    --bg-input: #27272c;
    --bg-hover: #2d2d33;
    --bg-active: #34343b;

    --border-subtle: #323238;
    --border-medium: #42424a;
    --border-strong: #5c5c66;
    --border-active: #f4f4f5;

    --text-primary: #fafafa;
    --text-secondary: #b8b8c2;
    --text-muted: #8b8b96;
    --text-dim: #6c6c77;

    --radius-xs: 6px;
    --radius-sm: 10px;
    --radius-md: 14px;
    --radius-full: 9999px;
  }

  * {
    box-sizing: border-box;
    margin: 0;
    padding: 0;
  }

  html, body {
    min-height: 100%;
    background: var(--bg-app);
    color: var(--text-primary);
    font-family: var(--font);
    -webkit-font-smoothing: antialiased;
    font-feature-settings: "cv02", "cv03";
    line-height: 1.5;
  }

  body {
    background:
      radial-gradient(circle at 50% 0%, #27272d 0%, transparent 55%),
      var(--bg-app);
    background-attachment: fixed;
  }

  ::-webkit-scrollbar {
    width: 7px;
    height: 7px;
  }

  ::-webkit-scrollbar-track {
    background: var(--bg-app);
  }

  ::-webkit-scrollbar-thumb {
    background: #3f3f46;
    border-radius: 6px;
  }

  ::-webkit-scrollbar-thumb:hover {
    background: #52525b;
  }

  button, input {
    font-family: var(--font);
  }

  .num {
    font-variant-numeric: tabular-nums;
  }

  .mono {
    font-family: var(--mono);
    font-variant-numeric: tabular-nums;
    font-size: 12px;
  }

  .ico {
    width: 15px;
    height: 15px;
    stroke: currentColor;
    stroke-width: 1.75;
    fill: none;
    stroke-linecap: round;
    stroke-linejoin: round;
    flex-shrink: 0;
  }

  /* ===== Top Navigation Bar ===== */
  .topbar {
    position: sticky;
    top: 0;
    z-index: 30;
    height: 62px;
    border-bottom: 1px solid var(--border-subtle);
    background: rgba(24, 24, 27, 0.88);
    backdrop-filter: blur(14px);
    display: flex;
    align-items: center;
    justify-content: center;
    padding: 0 20px;
    user-select: none;
  }

  .topbar-inner {
    width: 100%;
    max-width: 1040px;
    display: grid;
    grid-template-columns: 1fr auto 1fr;
    align-items: center;
    gap: 16px;
  }

  .brand {
    display: inline-flex;
    align-items: center;
    gap: 11px;
    min-width: 0;
  }

  .brand-mark {
    width: 30px;
    height: 30px;
    border-radius: 8px;
    background: var(--bg-card);
    border: 1px solid var(--border-subtle);
    display: inline-flex;
    align-items: center;
    justify-content: center;
    flex-shrink: 0;
  }

  .brand-name {
    font-size: 13.5px;
    font-weight: 600;
    letter-spacing: -0.02em;
    color: var(--text-primary);
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }

  .nav-tabs {
    display: inline-flex;
    align-items: center;
    gap: 4px;
    padding: 4px;
    border-radius: var(--radius-sm);
    background: var(--bg-surface);
    border: 1px solid var(--border-subtle);
  }

  .nav-tab {
    display: inline-flex;
    align-items: center;
    justify-content: center;
    gap: 7px;
    height: 32px;
    padding: 0 14px;
    border-radius: 7px;
    border: 1px solid transparent;
    background: transparent;
    color: var(--text-secondary);
    font-size: 12.5px;
    font-weight: 500;
    cursor: pointer;
    transition: background 0.15s ease, color 0.15s ease, border-color 0.15s ease;
    white-space: nowrap;
  }

  .nav-tab:hover {
    color: var(--text-primary);
    background: var(--bg-hover);
  }

  .nav-tab.active {
    color: #0a0a0a;
    background: #ffffff;
    font-weight: 600;
  }

  .tab-count {
    display: inline-flex;
    align-items: center;
    justify-content: center;
    min-width: 18px;
    height: 18px;
    padding: 0 5px;
    border-radius: var(--radius-full);
    font-size: 10.5px;
    font-weight: 700;
    background: var(--bg-active);
    color: var(--text-primary);
  }

  .nav-tab.active .tab-count {
    background: #0a0a0a;
    color: #ffffff;
  }

  .state-pill {
    justify-self: end;
    display: inline-flex;
    align-items: center;
    gap: 8px;
    height: 32px;
    padding: 0 12px;
    border-radius: var(--radius-full);
    background: var(--bg-surface);
    border: 1px solid var(--border-subtle);
    font-size: 12px;
    font-weight: 500;
    color: var(--text-secondary);
    white-space: nowrap;
  }

  .state-dot {
    width: 7px;
    height: 7px;
    border-radius: 50%;
    background: #ffffff;
    opacity: 0.85;
    flex-shrink: 0;
  }

  .state-dot.idle {
    background: var(--text-muted);
    opacity: 0.6;
  }

  .state-dot.busy {
    animation: monoPulse 1.15s infinite;
  }

  .state-dot.warn {
    opacity: 0.55;
    animation: monoBlink 1.4s infinite;
  }

  .state-dot.alert {
    background: #ffffff;
    box-shadow: 0 0 0 3px rgba(255, 255, 255, 0.2);
  }

  @keyframes monoPulse {
    0% { box-shadow: 0 0 0 0 rgba(255, 255, 255, 0.65); }
    70% { box-shadow: 0 0 0 7px rgba(255, 255, 255, 0); }
    100% { box-shadow: 0 0 0 0 rgba(255, 255, 255, 0); }
  }

  @keyframes monoBlink {
    0%, 100% { opacity: 0.9; }
    50% { opacity: 0.25; }
  }

  /* ===== Layout Shell ===== */
  .main {
    width: 100%;
    max-width: 1040px;
    margin: 0 auto;
    padding: 26px 20px 64px;
  }

  .view {
    display: none;
    flex-direction: column;
    gap: 16px;
  }

  .view.active {
    display: flex;
  }

  /* ===== Buttons ===== */
  .btn {
    display: inline-flex;
    align-items: center;
    justify-content: center;
    gap: 7px;
    height: 36px;
    padding: 0 14px;
    border-radius: var(--radius-xs);
    border: 1px solid var(--border-medium);
    background: var(--bg-input);
    color: var(--text-primary);
    font-size: 12.5px;
    font-weight: 500;
    cursor: pointer;
    transition: background 0.15s ease, border-color 0.15s ease, opacity 0.15s ease;
    white-space: nowrap;
  }

  .btn:hover:not(:disabled) {
    background: var(--bg-hover);
    border-color: var(--border-strong);
  }

  .btn-primary {
    background: #ffffff;
    border-color: #ffffff;
    color: #0a0a0a;
    font-weight: 600;
  }

  .btn-primary:hover:not(:disabled) {
    background: #e4e4e7;
    border-color: #e4e4e7;
  }

  .btn-sm {
    height: 30px;
    padding: 0 11px;
    font-size: 12px;
  }

  .btn:disabled {
    opacity: 0.45;
    cursor: not-allowed;
  }

  /* ===== Cards ===== */
  .card {
    background: var(--bg-card);
    border: 1px solid var(--border-subtle);
    border-radius: var(--radius-md);
    padding: 20px;
    min-width: 0;
  }

  .card-head {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
    flex-wrap: wrap;
    margin-bottom: 14px;
  }

  .card-title {
    display: inline-flex;
    align-items: center;
    gap: 9px;
    font-size: 14px;
    font-weight: 600;
    letter-spacing: -0.01em;
    color: var(--text-primary);
    min-width: 0;
  }

  .card-sub {
    font-size: 12px;
    color: var(--text-muted);
  }

  /* ===== Archive Banner ===== */
  .archive-bar {
    display: none;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
    flex-wrap: wrap;
    padding: 10px 16px;
    border-radius: var(--radius-sm);
    background: var(--bg-surface);
    border: 1px solid var(--border-strong);
    font-size: 12.5px;
    color: var(--text-secondary);
  }

  .archive-bar.visible {
    display: flex;
  }

  .archive-bar strong {
    color: var(--text-primary);
    font-weight: 600;
  }

  /* ===== Hero Status Card ===== */
  .hero-top {
    display: flex;
    align-items: flex-start;
    justify-content: space-between;
    gap: 16px;
    flex-wrap: wrap;
  }

  .hero-status {
    flex: 1 1 360px;
    min-width: 0;
  }

  .hero-headline {
    display: flex;
    align-items: center;
    gap: 10px;
    flex-wrap: wrap;
    margin-bottom: 10px;
  }

  .status-msg {
    font-size: 14.5px;
    font-weight: 600;
    letter-spacing: -0.01em;
    color: var(--text-primary);
    word-break: break-word;
  }

  .hero-actions {
    display: flex;
    align-items: center;
    gap: 8px;
    flex-wrap: wrap;
    flex-shrink: 0;
  }

  .badge {
    display: inline-flex;
    align-items: center;
    gap: 6px;
    height: 24px;
    padding: 0 9px;
    border-radius: var(--radius-xs);
    font-size: 10.5px;
    font-weight: 700;
    letter-spacing: 0.05em;
    text-transform: uppercase;
    border: 1px solid var(--border-medium);
    background: var(--bg-input);
    color: var(--text-secondary);
    white-space: nowrap;
  }

  .badge.OK {
    border-color: var(--border-medium);
    color: var(--text-primary);
  }

  .badge.WARNING {
    border-color: var(--border-strong);
    color: #e4e4e7;
    background: var(--bg-active);
  }

  .badge.ERR {
    background: #ffffff;
    border-color: #ffffff;
    color: #0a0a0a;
  }

  .meta-strip {
    display: flex;
    flex-wrap: wrap;
    gap: 8px 18px;
    font-size: 12px;
    color: var(--text-muted);
  }

  .meta-strip strong {
    color: var(--text-secondary);
    font-weight: 500;
  }

  .warn-box {
    display: none;
    margin-top: 14px;
    padding: 12px 14px;
    border-radius: var(--radius-sm);
    background: var(--bg-surface);
    border: 1px solid var(--border-medium);
  }

  .warn-box.visible {
    display: block;
  }

  .warn-box-title {
    display: flex;
    align-items: center;
    gap: 7px;
    font-size: 11.5px;
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.04em;
    color: var(--text-primary);
    margin-bottom: 6px;
  }

  .warn-list {
    padding-left: 18px;
    font-size: 12.5px;
    color: var(--text-secondary);
    display: flex;
    flex-direction: column;
    gap: 3px;
  }

  .confirm-bar {
    display: none;
    margin-top: 16px;
    padding: 14px 16px;
    border-radius: var(--radius-sm);
    background: var(--bg-surface);
    border: 1px solid var(--border-active);
    align-items: center;
    justify-content: space-between;
    gap: 14px;
    flex-wrap: wrap;
  }

  .confirm-bar.visible {
    display: flex;
  }

  .confirm-copy {
    display: flex;
    align-items: flex-start;
    gap: 10px;
    flex: 1 1 320px;
    min-width: 0;
  }

  .confirm-copy strong {
    display: block;
    font-size: 13px;
    font-weight: 600;
    color: var(--text-primary);
  }

  .confirm-copy span {
    display: block;
    font-size: 12px;
    color: var(--text-secondary);
    margin-top: 2px;
  }

  /* ===== KPI Grid ===== */
  .kpi-grid {
    display: grid;
    grid-template-columns: repeat(4, minmax(0, 1fr));
    gap: 10px;
  }

  .kpi {
    padding: 15px 16px;
    border-radius: var(--radius-sm);
    background: var(--bg-card);
    border: 1px solid var(--border-subtle);
    min-width: 0;
    transition: border-color 0.15s ease;
  }

  .kpi.emphasis {
    border-color: var(--border-medium);
    background: var(--bg-surface);
  }

  .kpi.critical {
    border-color: #71717a;
    background: var(--bg-surface);
  }

  .kpi-label {
    font-size: 10.5px;
    font-weight: 600;
    color: var(--text-muted);
    text-transform: uppercase;
    letter-spacing: 0.05em;
    margin-bottom: 8px;
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }

  .kpi-val {
    font-size: 22px;
    font-weight: 600;
    letter-spacing: -0.02em;
    color: var(--text-primary);
    line-height: 1.15;
  }

  .kpi-sub {
    margin-top: 6px;
    font-size: 11.5px;
    color: var(--text-muted);
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }

  /* ===== Quick Link Strip ===== */
  .notice-strip {
    display: none;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
    flex-wrap: wrap;
    padding: 13px 16px;
    border-radius: var(--radius-sm);
    background: var(--bg-surface);
    border: 1px solid var(--border-subtle);
    font-size: 12.5px;
    color: var(--text-secondary);
  }

  .notice-strip.visible {
    display: flex;
  }

  .notice-strip-left {
    display: inline-flex;
    align-items: center;
    gap: 9px;
  }

  .notice-strip strong {
    color: var(--text-primary);
    font-weight: 600;
  }

  /* ===== Tables ===== */
  .table-wrap {
    width: 100%;
    overflow-x: auto;
    border-radius: var(--radius-sm);
    border: 1px solid var(--border-subtle);
    background: #1b1b1f;
  }

  table {
    width: 100%;
    border-collapse: collapse;
    font-size: 12.5px;
  }

  th, td {
    text-align: left;
    padding: 10px 12px;
    border-bottom: 1px solid #2a2a30;
    vertical-align: middle;
  }

  tbody tr:last-child td {
    border-bottom: none;
  }

  th {
    background: var(--bg-surface);
    color: var(--text-muted);
    font-size: 10.5px;
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.05em;
    white-space: nowrap;
  }

  td {
    color: #e4e4e7;
  }

  th.num-col, td.num-col {
    text-align: right;
  }

  tbody tr.clickable {
    cursor: pointer;
    transition: background 0.12s ease;
  }

  tbody tr.clickable:hover {
    background: var(--bg-hover);
  }

  tbody tr.selected {
    background: var(--bg-active);
  }

  .nowrap {
    white-space: nowrap;
  }

  .sgtin-cell {
    max-width: 220px;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  .msg-cell {
    max-width: 220px;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
    color: var(--text-secondary);
  }

  .empty-state {
    display: flex;
    flex-direction: column;
    align-items: center;
    justify-content: center;
    gap: 8px;
    padding: 36px 20px;
    text-align: center;
    color: var(--text-muted);
    font-size: 13px;
    border-radius: var(--radius-sm);
    border: 1px solid var(--border-subtle);
    background: #1b1b1f;
  }

  /* ===== Filter Bar (Anomalies) ===== */
  .filter-bar {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 10px;
    flex-wrap: wrap;
    margin-bottom: 14px;
  }

  .filter-pills {
    display: flex;
    align-items: center;
    gap: 6px;
    flex-wrap: wrap;
  }

  .filter-btn {
    display: inline-flex;
    align-items: center;
    gap: 6px;
    height: 30px;
    padding: 0 11px;
    border-radius: var(--radius-xs);
    border: 1px solid var(--border-subtle);
    background: var(--bg-input);
    color: var(--text-secondary);
    font-size: 12px;
    font-weight: 500;
    cursor: pointer;
    transition: background 0.15s ease, color 0.15s ease, border-color 0.15s ease;
  }

  .filter-btn:hover {
    color: var(--text-primary);
    border-color: var(--border-medium);
  }

  .filter-btn.active {
    background: #ffffff;
    border-color: #ffffff;
    color: #0a0a0a;
    font-weight: 600;
  }

  .filter-search {
    height: 30px;
    width: 260px;
    max-width: 100%;
    padding: 0 11px;
    border-radius: var(--radius-xs);
    background: var(--bg-input);
    border: 1px solid var(--border-medium);
    color: var(--text-primary);
    font-size: 12px;
    outline: none;
    transition: border-color 0.15s ease;
  }

  .filter-search:focus {
    border-color: var(--border-active);
  }

  /* ===== Config Strip (History / System Tab) ===== */
  .config-grid {
    display: grid;
    grid-template-columns: repeat(4, minmax(0, 1fr));
    gap: 10px;
  }

  .cfg-item {
    padding: 12px 14px;
    border-radius: var(--radius-xs);
    background: var(--bg-input);
    border: 1px solid var(--border-subtle);
    min-width: 0;
  }

  .cfg-label {
    font-size: 10.5px;
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.04em;
    color: var(--text-muted);
    margin-bottom: 5px;
  }

  .cfg-val {
    font-size: 12.5px;
    font-weight: 500;
    color: var(--text-primary);
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  /* ===== Toast ===== */
  .toast {
    position: fixed;
    left: 50%;
    bottom: 22px;
    transform: translate(-50%, 16px);
    opacity: 0;
    pointer-events: none;
    z-index: 50;
    padding: 9px 16px;
    border-radius: var(--radius-full);
    background: #27272c;
    border: 1px solid var(--border-strong);
    color: var(--text-primary);
    font-size: 12.5px;
    font-weight: 500;
    transition: opacity 0.2s ease, transform 0.2s ease;
    max-width: calc(100vw - 32px);
    text-align: center;
  }

  .toast.visible {
    opacity: 1;
    transform: translate(-50%, 0);
  }

  /* ===== Responsive ===== */
  @media (max-width: 860px) {
    .kpi-grid, .config-grid {
      grid-template-columns: repeat(2, minmax(0, 1fr));
    }
    .topbar-inner {
      grid-template-columns: auto 1fr;
    }
    .state-pill {
      display: none;
    }
    .nav-tabs {
      justify-self: end;
    }
  }

  @media (max-width: 560px) {
    .main {
      padding: 18px 14px 48px;
    }
    .brand-name {
      display: none;
    }
    .kpi-grid, .config-grid {
      grid-template-columns: 1fr;
    }
    .filter-search {
      width: 100%;
    }
  }
</style>
</head>
<body>
<header class="topbar">
  <div class="topbar-inner">
    <div class="brand">
      <div class="brand-mark" aria-hidden="true">
        <svg class="ico" viewBox="0 0 24 24" style="width:17px;height:17px">
          <polygon points="12 2.5 20.5 7.5 20.5 16.5 12 21.5 3.5 16.5 3.5 7.5"></polygon>
          <polyline points="3.5 7.5 12 12.5 20.5 7.5"></polyline>
          <line x1="12" y1="12.5" x2="12" y2="21.5"></line>
        </svg>
      </div>
      <span class="brand-name">WB FBS Stocks Sync</span>
    </div>

    <nav class="nav-tabs" aria-label="Разделы">
      <button class="nav-tab active" data-view="overview" onclick="switchView('overview')">
        <svg class="ico" viewBox="0 0 24 24"><rect x="3" y="3" width="7" height="7" rx="1"></rect><rect x="14" y="3" width="7" height="7" rx="1"></rect><rect x="14" y="14" width="7" height="7" rx="1"></rect><rect x="3" y="14" width="7" height="7" rx="1"></rect></svg>
        <span>Обзор</span>
      </button>
      <button class="nav-tab" data-view="issues" onclick="switchView('issues')">
        <svg class="ico" viewBox="0 0 24 24"><circle cx="12" cy="12" r="9"></circle><line x1="12" y1="8" x2="12" y2="12"></line><line x1="12" y1="16" x2="12.01" y2="16"></line></svg>
        <span>Аномалии</span>
        <span class="tab-count num" id="nav-issues-count" style="display:none">0</span>
      </button>
      <button class="nav-tab" data-view="history" onclick="switchView('history')">
        <svg class="ico" viewBox="0 0 24 24"><circle cx="12" cy="12" r="9"></circle><polyline points="12 7 12 12 15.5 14"></polyline></svg>
        <span>История</span>
      </button>
    </nav>

    <div class="state-pill" id="state-pill">
      <span class="state-dot idle" id="state-dot"></span>
      <span id="state-label">Загрузка...</span>
    </div>
  </div>
</header>

<main class="main">
  <!-- ===== View 1: Overview ===== -->
  <section class="view active" id="view-overview">
    <div class="archive-bar" id="archive-bar">
      <div>Просмотр архивного прохода <strong id="archive-run-label">#—</strong></div>
      <button class="btn btn-sm" onclick="returnToLatest()">Вернуться к последнему</button>
    </div>

    <section class="card">
      <div class="hero-top">
        <div class="hero-status">
          <div class="hero-headline">
            <span class="badge" id="status-badge">IDLE</span>
            <span class="status-msg" id="status-msg">Ожидание первого прохода...</span>
          </div>
          <div class="meta-strip" id="run-meta"></div>
        </div>
        <div class="hero-actions">
          <button class="btn btn-primary" id="btn-sync" onclick="triggerSync(false, false)">
            <svg class="ico" viewBox="0 0 24 24"><polygon points="6 4 20 12 6 20 6 4"></polygon></svg>
            <span>Запустить проход</span>
          </button>
          <button class="btn" id="btn-dry" onclick="triggerSync(false, true)">
            <svg class="ico" viewBox="0 0 24 24"><path d="M2 12s3.5-7 10-7 10 7 10 7-3.5 7-10 7-10-7-10-7Z"></path><circle cx="12" cy="12" r="3"></circle></svg>
            <span>Dry-run</span>
          </button>
          <button class="btn" id="btn-refresh" onclick="loadAll(true)">
            <svg class="ico" viewBox="0 0 24 24"><polyline points="23 4 23 10 17 10"></polyline><path d="M20.49 15a9 9 0 1 1-2.12-9.36L23 10"></path></svg>
            <span>Обновить</span>
          </button>
        </div>
      </div>

      <div class="warn-box" id="warn-box">
        <div class="warn-box-title">
          <svg class="ico" viewBox="0 0 24 24"><path d="M10.29 3.86 1.82 18a2 2 0 0 0 1.71 3h16.94a2 2 0 0 0 1.71-3L13.71 3.86a2 2 0 0 0-3.42 0z"></path><line x1="12" y1="9" x2="12" y2="13"></line><line x1="12" y1="17" x2="12.01" y2="17"></line></svg>
          <span>Предупреждения прохода</span>
        </div>
        <ul class="warn-list" id="warn-list"></ul>
      </div>

      <div class="confirm-bar" id="confirm-wrap">
        <div class="confirm-copy">
          <svg class="ico" viewBox="0 0 24 24" style="margin-top:2px"><path d="M12 22s8-4 8-10V5l-8-3-8 3v7c0 6 8 10 8 10z"></path><line x1="12" y1="8" x2="12" y2="12"></line><line x1="12" y1="16" x2="12.01" y2="16"></line></svg>
          <div>
            <strong>Сработал предохранитель обнуления (Circuit Breaker)</strong>
            <span>Массовое снижение остатков до нуля заблокировано. Проверьте CSV и подтвердите отправку на Wildberries.</span>
          </div>
        </div>
        <button class="btn btn-primary" id="btn-confirm" onclick="confirmPending()">Подтвердить и обновить WB</button>
      </div>
    </section>

    <div class="kpi-grid" id="kpi-grid"></div>

    <div class="notice-strip" id="issues-strip">
      <div class="notice-strip-left">
        <svg class="ico" viewBox="0 0 24 24"><circle cx="12" cy="12" r="9"></circle><line x1="12" y1="8" x2="12" y2="12"></line><line x1="12" y1="16" x2="12.01" y2="16"></line></svg>
        <span id="issues-strip-text"></span>
      </div>
      <button class="btn btn-sm" onclick="switchView('issues')">Открыть аномалии</button>
    </div>

    <section class="card" id="wh-card" style="display:none">
      <div class="card-head">
        <div class="card-title">
          <svg class="ico" viewBox="0 0 24 24"><path d="M3 21h18"></path><path d="M5 21V8l7-5 7 5v13"></path><path d="M9 21v-6h6v6"></path></svg>
          <span>Склады Wildberries</span>
        </div>
        <span class="card-sub" id="wh-sub"></span>
      </div>
      <div id="wh-table-wrap"></div>
    </section>

    <section class="card" id="marking-card" style="display:none">
      <div class="card-head">
        <div class="card-title">
          <svg class="ico" viewBox="0 0 24 24"><path d="M3 7V5a2 2 0 0 1 2-2h2"></path><path d="M17 3h2a2 2 0 0 1 2 2v2"></path><path d="M21 17v2a2 2 0 0 1-2 2h-2"></path><path d="M7 21H5a2 2 0 0 1-2-2v-2"></path><line x1="8" y1="7" x2="8" y2="17"></line><line x1="12" y1="7" x2="12" y2="17"></line><line x1="16" y1="7" x2="16" y2="17"></line></svg>
          <span>Маркировка Честный ЗНАК и поставки</span>
        </div>
        <span class="card-sub" id="marking-sub"></span>
      </div>
      <div id="marking-table-wrap"></div>
    </section>
  </section>

  <!-- ===== View 2: Anomalies ===== -->
  <section class="view" id="view-issues">
    <section class="card">
      <div class="card-head">
        <div class="card-title">
          <svg class="ico" viewBox="0 0 24 24"><circle cx="12" cy="12" r="9"></circle><line x1="12" y1="8" x2="12" y2="12"></line><line x1="12" y1="16" x2="12.01" y2="16"></line></svg>
          <span>Непрошедшие позиции и аномалии</span>
        </div>
        <span class="card-sub num" id="issues-run-sub">Проход #—</span>
      </div>

      <div class="filter-bar">
        <div class="filter-pills" id="issue-tabs"></div>
        <input class="filter-search" id="issue-search" type="search" placeholder="Поиск по баркоду или причине..." oninput="renderIssuesView()">
      </div>

      <div id="issues-table-wrap"></div>
    </section>
  </section>

  <!-- ===== View 3: History & Service Config ===== -->
  <section class="view" id="view-history">
    <section class="card">
      <div class="card-head">
        <div class="card-title">
          <svg class="ico" viewBox="0 0 24 24"><circle cx="12" cy="12" r="3"></circle><path d="M19.4 15a1.65 1.65 0 0 0 .33 1.82l.06.06a2 2 0 1 1-2.83 2.83l-.06-.06a1.65 1.65 0 0 0-1.82-.33 1.65 1.65 0 0 0-1 1.51V21a2 2 0 0 1-4 0v-.09A1.65 1.65 0 0 0 9 19.4a1.65 1.65 0 0 0-1.82.33l-.06.06a2 2 0 1 1-2.83-2.83l.06-.06a1.65 1.65 0 0 0 .33-1.82 1.65 1.65 0 0 0-1.51-1H3a2 2 0 0 1 0-4h.09A1.65 1.65 0 0 0 4.6 9a1.65 1.65 0 0 0-.33-1.82l-.06-.06a2 2 0 1 1 2.83-2.83l.06.06a1.65 1.65 0 0 0 1.82.33H9a1.65 1.65 0 0 0 1-1.51V3a2 2 0 0 1 4 0v.09a1.65 1.65 0 0 0 1 1.51 1.65 1.65 0 0 0 1.82-.33l.06-.06a2 2 0 1 1 2.83 2.83l-.06.06a1.65 1.65 0 0 0-.33 1.82V9c.26.604.852.997 1.51 1H21a2 2 0 0 1 0 4h-.09a1.65 1.65 0 0 0-1.51 1z"></path></svg>
          <span>Параметры сервиса</span>
        </div>
        <span class="card-sub">Текущая конфигурация из .env</span>
      </div>
      <div class="config-grid" id="config-grid"></div>
    </section>

    <section class="card">
      <div class="card-head">
        <div class="card-title">
          <svg class="ico" viewBox="0 0 24 24"><circle cx="12" cy="12" r="9"></circle><polyline points="12 7 12 12 15.5 14"></polyline></svg>
          <span>История проходов</span>
        </div>
        <span class="card-sub">Нажмите на строку для просмотра деталей прохода</span>
      </div>
      <div id="history-wrap"></div>
    </section>
  </section>
</main>

<div class="toast" id="toast" role="status" aria-live="polite"></div>

<script>
let currentRun = null;
let latestRunId = null;
let currentConfig = null;
let cachedRuns = [];
let activeView = 'overview';
let activeIssueTab = 'all';
let toastTimer = null;

function esc(s) {
  if (s === null || s === undefined) return '';
  return String(s).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
}

function showToast(text) {
  const el = document.getElementById('toast');
  el.textContent = text;
  el.classList.add('visible');
  if (toastTimer) clearTimeout(toastTimer);
  toastTimer = setTimeout(() => el.classList.remove('visible'), 3200);
}

function switchView(name) {
  if (!['overview', 'issues', 'history'].includes(name)) name = 'overview';
  activeView = name;
  document.querySelectorAll('.nav-tab').forEach(btn => {
    btn.classList.toggle('active', btn.dataset.view === name);
  });
  document.querySelectorAll('.view').forEach(sec => {
    sec.classList.toggle('active', sec.id === 'view-' + name);
  });
  if (location.hash !== '#' + name) {
    history.replaceState(null, '', '#' + name);
  }
}

function badgeClass(status) {
  if (status === 'OK') return 'OK';
  if (status === 'WARNING') return 'WARNING';
  return 'ERR';
}

function statusHuman(status) {
  const map = {
    OK: 'Синхронизировано',
    WARNING: 'Есть предупреждения',
    NEEDS_CONFIRMATION: 'Нужно подтверждение',
    ALERT_STALE_FILE: 'Устаревший CSV',
    ALERT_MISSING_FILE: 'Файл не найден',
    AUTH_ERROR: 'Ошибка токена WB',
    ERROR: 'Ошибка прохода',
  };
  return map[status] || status || 'Ожидание';
}

function fmtAge(sec) {
  if (sec === null || sec === undefined) return '—';
  const s = Math.round(sec);
  if (s < 60) return s + ' сек';
  const m = Math.floor(s / 60);
  if (m < 60) return m + ' мин ' + (s % 60) + ' сек';
  return Math.floor(m / 60) + ' ч ' + (m % 60) + ' мин';
}

function renderTopState(r, isBusy = false) {
  const dot = document.getElementById('state-dot');
  const label = document.getElementById('state-label');
  if (isBusy) {
    dot.className = 'state-dot busy';
    label.textContent = 'Синхронизация...';
    return;
  }
  if (!r) {
    dot.className = 'state-dot idle';
    label.textContent = 'Ожидание';
    return;
  }
  if (r.status === 'OK') {
    dot.className = 'state-dot';
    label.textContent = 'Работает · #' + r.run_id;
  } else if (r.status === 'WARNING') {
    dot.className = 'state-dot warn';
    label.textContent = 'Предупреждения · #' + r.run_id;
  } else {
    dot.className = 'state-dot alert';
    label.textContent = statusHuman(r.status);
  }
}

function renderConfig(config) {
  if (!config) return;
  const items = [
    { label: 'Основной склад', val: config.warehouse_name || '—' },
    { label: 'Файл остатков', val: config.stocks_csv_path || '—' },
    { label: 'Интервал опроса', val: `${config.sync_interval_seconds} сек (лимит ${fmtAge(config.file_stale_max_age_seconds)})` },
    { label: 'Delta Sync', val: config.delta_sync_enabled ? 'Включён' : 'Полная отправка' },
  ];
  document.getElementById('config-grid').innerHTML = items.map(i => `
    <div class="cfg-item" title="${esc(i.val)}">
      <div class="cfg-label">${esc(i.label)}</div>
      <div class="cfg-val">${esc(i.val)}</div>
    </div>
  `).join('');
}

function renderRun(r, config) {
  currentRun = r;
  if (config) {
    currentConfig = config;
    renderConfig(config);
  }
  renderTopState(r, false);

  const archiveBar = document.getElementById('archive-bar');
  const isHistorical = r && latestRunId !== null && r.run_id !== latestRunId;
  archiveBar.classList.toggle('visible', Boolean(isHistorical));
  if (isHistorical) {
    document.getElementById('archive-run-label').textContent = `#${r.run_id} (${r.finished_at_msk || '—'})`;
  }

  const badge = document.getElementById('status-badge');
  const msg = document.getElementById('status-msg');
  const meta = document.getElementById('run-meta');
  const warnBox = document.getElementById('warn-box');
  const warnList = document.getElementById('warn-list');
  const confirmWrap = document.getElementById('confirm-wrap');
  const navIssuesCount = document.getElementById('nav-issues-count');
  const issuesStrip = document.getElementById('issues-strip');

  if (!r) {
    badge.className = 'badge';
    badge.textContent = 'IDLE';
    msg.textContent = 'Проходов ещё не было. Нажмите «Запустить проход».';
    meta.innerHTML = '';
    warnBox.classList.remove('visible');
    confirmWrap.classList.remove('visible');
    navIssuesCount.style.display = 'none';
    issuesStrip.classList.remove('visible');
    document.getElementById('kpi-grid').innerHTML = '';
    document.getElementById('wh-card').style.display = 'none';
    document.getElementById('issues-run-sub').textContent = 'Нет проходов';
    document.getElementById('issue-tabs').innerHTML = '';
    document.getElementById('issues-table-wrap').innerHTML = '<div class="empty-state">Данных пока нет</div>';
    return;
  }

  badge.className = 'badge ' + badgeClass(r.status);
  badge.textContent = r.status;
  msg.textContent = r.message || statusHuman(r.status);
  meta.innerHTML = `
    <span class="num">Проход <strong>#${r.run_id}</strong></span>
    <span class="num">Завершён <strong>${esc(r.finished_at_msk || '—')}</strong></span>
    <span class="num">Длительность <strong>${(r.duration_ms / 1000).toFixed(2)} с</strong></span>
    <span>Склад <strong>${esc(r.warehouse_name)}${r.warehouse_id ? ' · ' + r.warehouse_id : ''}</strong></span>
    <span class="num">Возраст CSV <strong>${fmtAge(r.file_age_seconds)}</strong></span>
  `;

  if (r.warnings && r.warnings.length) {
    warnBox.classList.add('visible');
    warnList.innerHTML = r.warnings.map(w => `<li>${esc(w)}</li>`).join('');
  } else {
    warnBox.classList.remove('visible');
  }

  const needsConfirm = (r.status === 'NEEDS_CONFIRMATION' && Boolean(r.file_hash) && !isHistorical);
  confirmWrap.classList.toggle('visible', needsConfirm);

  const badCount = (r.invalid_rows_count || 0) + (r.conflicting_duplicates_count || 0);
  const kpis = [
    {
      label: 'Строк в CSV',
      val: r.total_csv_rows,
      sub: r.multi_sku_aggregated ? `Multi-SKU суммировано: ${r.multi_sku_aggregated}` : 'Исходная выгрузка',
      cls: '',
    },
    {
      label: 'Обновлено на WB',
      val: r.updated_count,
      sub: `Без изменений: ${r.unchanged_count}`,
      cls: r.updated_count > 0 ? 'emphasis' : '',
    },
    {
      label: 'Вычтено заказов',
      val: r.active_orders_subtracted || 0,
      sub: 'Активные задания FBS',
      cls: '',
    },
    {
      label: 'Маркировка ЧЗ',
      val: r.marking_orders_processed || 0,
      sub: 'Привязано SGTIN',
      cls: '',
    },
    {
      label: 'Битые / конфликты',
      val: badCount,
      sub: 'Валидация CSV',
      cls: badCount > 0 ? 'critical' : '',
    },
    {
      label: 'Нет на WB',
      val: r.not_in_wb_count,
      sub: 'Не найдено в карточках',
      cls: r.not_in_wb_count > 0 ? 'emphasis' : '',
    },
    {
      label: 'Ошибки WB API',
      val: r.wb_api_errors_count,
      sub: 'Сбои HTTP / API',
      cls: r.wb_api_errors_count > 0 ? 'critical' : '',
    },
    {
      label: 'Запросов к API',
      val: r.api_requests_count,
      sub: 'За текущий проход',
      cls: '',
    },
  ];
  document.getElementById('kpi-grid').innerHTML = kpis.map(k => `
    <div class="kpi ${k.cls}">
      <div class="kpi-label">${esc(k.label)}</div>
      <div class="kpi-val num">${k.val}</div>
      <div class="kpi-sub">${esc(k.sub)}</div>
    </div>
  `).join('');

  const issues = r.issues || [];
  if (issues.length > 0) {
    navIssuesCount.textContent = issues.length;
    navIssuesCount.style.display = 'inline-flex';
    issuesStrip.classList.add('visible');
    document.getElementById('issues-strip-text').innerHTML =
      `В проходе <strong>#${r.run_id}</strong> зафиксировано аномалий и пропусков: <strong class="num">${issues.length}</strong>`;
  } else {
    navIssuesCount.style.display = 'none';
    issuesStrip.classList.remove('visible');
  }

  const whCard = document.getElementById('wh-card');
  if (r.warehouse_summaries && r.warehouse_summaries.length) {
    whCard.style.display = 'block';
    document.getElementById('wh-sub').textContent = `Всего складов: ${r.warehouse_summaries.length}`;
    document.getElementById('wh-table-wrap').innerHTML = `
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>Склад</th>
              <th>ID</th>
              <th class="num-col">Совпало</th>
              <th class="num-col">Вычтено</th>
              <th class="num-col">Обновлено</th>
              <th class="num-col">Без изм.</th>
              <th class="num-col">Ошибки</th>
              <th>Поставка ЧЗ</th>
            </tr>
          </thead>
          <tbody>
            ${r.warehouse_summaries.map(w => `
              <tr>
                <td><strong>${esc(w.warehouse_name)}</strong></td>
                <td class="mono">${w.warehouse_id}</td>
                <td class="num num-col">${w.matched_chrts}</td>
                <td class="num num-col">${w.active_orders_subtracted || 0}</td>
                <td class="num num-col">${w.updated_count}</td>
                <td class="num num-col">${w.unchanged_count}</td>
                <td class="num num-col">${w.errors_count}</td>
                <td class="mono">${esc(w.supply_id || '—')}</td>
              </tr>
            `).join('')}
          </tbody>
        </table>
      </div>`;
  } else {
    whCard.style.display = 'none';
  }

  document.getElementById('issues-run-sub').textContent = `Проход #${r.run_id} · всего ${issues.length}`;
  renderIssuesView();
  if (cachedRuns.length) renderHistory(cachedRuns);
}

function renderMarking(assignments) {
  const card = document.getElementById('marking-card');
  if (!assignments || !assignments.length) {
    card.style.display = 'none';
    return;
  }
  card.style.display = 'block';
  document.getElementById('marking-sub').textContent = `Назначений: ${assignments.length}`;
  document.getElementById('marking-table-wrap').innerHTML = `
    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>Задание WB</th>
            <th>Артикул</th>
            <th>Баркод</th>
            <th>Поставка</th>
            <th>Склад ID</th>
            <th>SGTIN</th>
            <th>Статус</th>
          </tr>
        </thead>
        <tbody>
          ${assignments.map(a => {
            const cleanSgtin = String(a.sgtin || '').replace(/\\u001d/g, '␝');
            return `
              <tr>
                <td class="mono">${a.order_id}</td>
                <td class="mono">${esc(a.article)}</td>
                <td class="mono">${esc(a.barcode)}</td>
                <td class="mono">${esc(a.supply_id)}</td>
                <td class="mono">${a.warehouse_id}</td>
                <td class="mono sgtin-cell" title="${esc(cleanSgtin)}">${esc(cleanSgtin)}</td>
                <td><span class="badge ${a.verified ? 'OK' : 'WARNING'}">${a.verified ? 'Проверено' : 'Ожидает'}</span></td>
              </tr>`;
          }).join('')}
        </tbody>
      </table>
    </div>`;
}

function renderIssuesView() {
  const issues = (currentRun && currentRun.issues) ? currentRun.issues : [];
  const groups = {
    all: issues,
    bad: issues.filter(i => ['invalid_row', 'conflicting_duplicate', 'multi_sku_conflict', 'unknown_warehouse'].includes(i.category)),
    marking: issues.filter(i => ['missing_marking_code', 'marking_api_error', 'oversell_clamped'].includes(i.category)),
    not_in_wb: issues.filter(i => i.category === 'not_in_wb'),
    wb_api: issues.filter(i => i.category === 'wb_api_error'),
    info: issues.filter(i => i.category === 'identical_duplicate'),
  };

  const tabs = [
    { id: 'all', label: 'Все', count: groups.all.length },
    { id: 'bad', label: 'Битые и конфликты', count: groups.bad.length },
    { id: 'marking', label: 'Маркировка и оверселл', count: groups.marking.length },
    { id: 'not_in_wb', label: 'Нет на WB', count: groups.not_in_wb.length },
    { id: 'wb_api', label: 'WB API', count: groups.wb_api.length },
    { id: 'info', label: 'Дубли', count: groups.info.length },
  ];

  document.getElementById('issue-tabs').innerHTML = tabs.map(t => `
    <button class="filter-btn ${activeIssueTab === t.id ? 'active' : ''}" onclick="setIssueTab('${t.id}')">
      <span>${esc(t.label)}</span>
      <span class="num" style="opacity:.7">${t.count}</span>
    </button>
  `).join('');

  const q = (document.getElementById('issue-search').value || '').trim().toLowerCase();
  let list = groups[activeIssueTab] || [];
  if (q) {
    list = list.filter(i =>
      `${i.barcode || ''} ${i.warehouse || ''} ${i.reason || ''} ${i.chrt_id || ''} ${i.raw_value || ''}`.toLowerCase().includes(q)
    );
  }

  const wrap = document.getElementById('issues-table-wrap');
  if (!list.length) {
    wrap.innerHTML = `
      <div class="empty-state">
        <svg class="ico" viewBox="0 0 24 24" style="width:20px;height:20px"><polyline points="20 6 9 17 4 12"></polyline></svg>
        <span>${q ? 'По вашему запросу совпадений не найдено.' : 'В этой категории аномалий нет.'}</span>
      </div>`;
    return;
  }

  wrap.innerHTML = `
    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>Стр.</th>
            <th>Склад</th>
            <th>Баркод</th>
            <th>chrtId</th>
            <th>Значение</th>
            <th>Причина</th>
          </tr>
        </thead>
        <tbody>
          ${list.map(i => `
            <tr>
              <td class="mono">${i.line_number ?? '—'}</td>
              <td>${esc(i.warehouse ?? '—')}</td>
              <td class="mono">${esc(i.barcode)}</td>
              <td class="mono">${i.chrt_id ?? '—'}</td>
              <td class="mono">${esc(i.raw_value ?? '—')}</td>
              <td>${esc(i.reason)}</td>
            </tr>
          `).join('')}
        </tbody>
      </table>
    </div>`;
}

function setIssueTab(id) {
  activeIssueTab = id;
  renderIssuesView();
}

function renderHistory(runs) {
  cachedRuns = runs || [];
  const wrap = document.getElementById('history-wrap');
  if (!cachedRuns.length) {
    wrap.innerHTML = '<div class="empty-state">История проходов пуста.</div>';
    return;
  }
  wrap.innerHTML = `
    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>#</th>
            <th>Завершён (МСК)</th>
            <th>Статус</th>
            <th class="num-col">Обновлено</th>
            <th class="num-col">Без изм.</th>
            <th class="num-col">Пропущено</th>
            <th class="num-col">API</th>
            <th class="num-col">Длит.</th>
            <th>Сообщение</th>
          </tr>
        </thead>
        <tbody>
          ${cachedRuns.map(r => {
            const skipped = r.invalid_rows_count + r.conflicting_duplicates_count + r.not_in_wb_count + r.wb_api_errors_count;
            const isSel = currentRun && currentRun.run_id === r.run_id;
            return `
              <tr class="clickable ${isSel ? 'selected' : ''}" onclick="loadRun(${r.run_id})">
                <td class="mono nowrap">#${r.run_id}</td>
                <td class="mono nowrap">${esc((r.finished_at_msk || '—').replace(' MSK', ''))}</td>
                <td class="nowrap"><span class="badge ${badgeClass(r.status)}">${esc(r.status)}</span></td>
                <td class="num num-col nowrap">${r.updated_count}</td>
                <td class="num num-col nowrap">${r.unchanged_count}</td>
                <td class="num num-col nowrap">${skipped}</td>
                <td class="num num-col nowrap">${r.api_requests_count}</td>
                <td class="mono num-col nowrap">${(r.duration_ms / 1000).toFixed(2)} с</td>
                <td class="msg-cell" title="${esc(r.message)}">${esc(r.message)}</td>
              </tr>`;
          }).join('')}
        </tbody>
      </table>
    </div>`;
}

async function loadAll(showFeedback = false) {
  try {
    const [stRes, hRes] = await Promise.all([fetch('/api/status'), fetch('/api/runs?limit=25')]);
    const st = await stRes.json();
    const hist = await hRes.json();
    latestRunId = st.latest_run ? st.latest_run.run_id : null;
    renderRun(st.latest_run, st.config);
    renderMarking(st.marking_assignments || []);
    renderHistory(hist.runs || []);
    if (showFeedback) showToast('Данные обновлены');
  } catch (err) {
    if (showFeedback) showToast('Не удалось обновить состояние');
  }
}

async function loadRun(id) {
  try {
    const [rRes, stRes] = await Promise.all([fetch('/api/runs/' + id), fetch('/api/status')]);
    if (!rRes.ok) {
      showToast('Проход #' + id + ' не найден');
      return;
    }
    const data = await rRes.json();
    const st = await stRes.json();
    latestRunId = st.latest_run ? st.latest_run.run_id : null;
    renderRun(data.run, st.config);
    switchView('overview');
    showToast('Открыт проход #' + id);
  } catch (err) {
    showToast('Ошибка загрузки прохода');
  }
}

function returnToLatest() {
  loadAll(true);
}

async function triggerSync(confirmFlag, dryRunFlag) {
  const btnSync = document.getElementById('btn-sync');
  const btnDry = document.getElementById('btn-dry');
  btnSync.disabled = true;
  btnDry.disabled = true;
  renderTopState(currentRun, true);
  try {
    const qs = `confirm=${confirmFlag ? 'true' : 'false'}&dry_run=${dryRunFlag ? 'true' : 'false'}`;
    const res = await fetch('/api/sync?' + qs, { method: 'POST' });
    if (!res.ok) {
      const err = await res.json().catch(() => ({}));
      showToast('Ошибка: ' + (err.detail || res.statusText));
    } else {
      showToast(dryRunFlag ? 'Dry-run проход завершён' : 'Синхронизация завершена');
    }
    await loadAll(false);
  } catch (err) {
    showToast('Сетевая ошибка при запуске прохода');
  } finally {
    btnSync.disabled = false;
    btnDry.disabled = false;
  }
}

async function confirmPending() {
  const btn = document.getElementById('btn-confirm');
  btn.disabled = true;
  renderTopState(currentRun, true);
  try {
    const res = await fetch('/api/confirm', { method: 'POST' });
    if (!res.ok) {
      const err = await res.json().catch(() => ({}));
      showToast('Ошибка подтверждения: ' + (err.detail || res.statusText));
    } else {
      showToast('Подтверждение принято, остатки отправлены на WB');
    }
    await loadAll(false);
  } catch (err) {
    showToast('Сетевая ошибка при подтверждении');
  } finally {
    btn.disabled = false;
  }
}

if (location.hash) {
  switchView(location.hash.slice(1));
}
loadAll(false);
setInterval(() => {
  if (!currentRun || latestRunId === null || currentRun.run_id === latestRunId) {
    loadAll(false);
  }
}, 15000);
</script>
</body>
</html>
"""


def create_app(
    settings: Settings,
    storage: StateStorage,
    engine: SyncEngine,
    *,
    on_startup: Optional[Callable[[], None]] = None,
    on_shutdown: Optional[Callable[[], None]] = None,
) -> FastAPI:
    """Create FastAPI application for monitoring and operator controls."""

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        if on_startup:
            on_startup()
        try:
            yield
        finally:
            if on_shutdown:
                on_shutdown()

    app = FastAPI(title="WB FBS Stocks Sync", version="1.0.0", lifespan=lifespan)

    def _require_api_key(
        authorization: Optional[str] = Header(default=None),
        x_api_key: Optional[str] = Header(default=None, alias="X-API-Key"),
    ) -> None:
        expected = settings.web_api_key.get_secret_value() if settings.web_api_key else ""
        if not expected:
            return
        provided = ""
        if authorization:
            scheme, _, token = authorization.partition(" ")
            if scheme.lower() == "bearer" and token:
                provided = token.strip()
        if not provided and x_api_key:
            provided = x_api_key.strip()
        if not provided or not hmac.compare_digest(provided, expected):
            raise HTTPException(
                status_code=401,
                detail="Требуется корректный API-ключ (Authorization: Bearer или X-API-Key)",
                headers={"WWW-Authenticate": "Bearer"},
            )

    api_auth = [Depends(_require_api_key)]

    @app.get("/", response_class=HTMLResponse)
    def dashboard() -> str:
        return DASHBOARD_HTML

    @app.get("/health")
    def health() -> dict[str, Any]:
        latest = storage.get_latest_run()
        return {
            "status": "ok",
            "warehouse_name": settings.wb_warehouse_name,
            "latest_run_status": latest.status.value if latest else None,
            "latest_run_id": latest.run_id if latest else None,
        }

    @app.get("/api/status", dependencies=api_auth)
    def api_status() -> dict[str, Any]:
        latest = storage.get_latest_run()
        return {
            "config": {
                "warehouse_name": settings.wb_warehouse_name,
                "warehouse_aliases": settings.warehouse_alias_map(),
                "stocks_csv_path": settings.stocks_csv_path.name,
                "marking_codes_path": settings.marking_codes_path.name if settings.marking_codes_path else None,
                "sync_interval_seconds": settings.sync_interval_seconds,
                "file_stale_max_age_seconds": settings.file_stale_max_age_seconds,
                "delta_sync_enabled": settings.delta_sync_enabled,
            },
            "latest_run": _serialize_report(latest),
            "marking_assignments": storage.list_marking_assignments(),
        }

    @app.get("/api/runs", dependencies=api_auth)
    def api_runs(limit: int = Query(default=20, ge=1, le=200)) -> dict[str, Any]:
        runs = storage.list_runs(limit=limit)
        return {"runs": [_serialize_report(r) for r in runs]}

    @app.get("/api/runs/{run_id}", dependencies=api_auth)
    def api_run_detail(run_id: int) -> dict[str, Any]:
        run = storage.get_run(run_id)
        if run is None:
            raise HTTPException(status_code=404, detail="Проход не найден")
        return {"run": _serialize_report(run)}

    @app.post("/api/sync", dependencies=api_auth)
    def api_sync(
        force_full: bool = Query(default=False),
        confirm: bool = Query(default=False),
        ignore_stale: bool = Query(default=False),
        dry_run: bool = Query(default=False),
    ) -> dict[str, Any]:
        try:
            report = engine.run_once(
                force_full=force_full,
                confirm=confirm,
                ignore_stale=ignore_stale,
                dry_run=dry_run,
            )
        except RuntimeError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        return {"run": _serialize_report(report)}

    @app.post("/api/confirm", dependencies=api_auth)
    def api_confirm() -> dict[str, Any]:
        latest = storage.get_latest_run()
        if latest is None or latest.status != RunStatus.NEEDS_CONFIRMATION or not latest.file_hash:
            raise HTTPException(
                status_code=400,
                detail="Нет ожидающего подтверждения прохода (NEEDS_CONFIRMATION)",
            )
        storage.confirm_file_hash(latest.file_hash, confirmed_by="web_ui")
        try:
            report = engine.run_once(confirm=True)
        except RuntimeError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        return {"run": _serialize_report(report)}

    return app
