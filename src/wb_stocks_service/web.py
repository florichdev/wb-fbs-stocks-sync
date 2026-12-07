"""FastAPI web dashboard and JSON API for monitoring WB stock synchronization."""

from __future__ import annotations

from contextlib import asynccontextmanager
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Optional

from fastapi import FastAPI, HTTPException, Query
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
<title>WB FBS Stocks Sync — Мониторинг</title>
<style>
  :root {
    --bg: #0f172a; --card: #1e293b; --border: #334155; --text: #f1f5f9;
    --muted: #94a3b8; --ok: #10b981; --warn: #f59e0b; --err: #ef4444; --accent: #38bdf8;
  }
  * { box-sizing: border-box; }
  body { margin: 0; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; background: var(--bg); color: var(--text); line-height: 1.45; }
  .wrap { max-width: 1200px; margin: 0 auto; padding: 24px 16px 48px; }
  header { display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center; gap: 12px; margin-bottom: 20px; }
  h1 { margin: 0; font-size: 22px; font-weight: 700; }
  .subtitle { color: var(--muted); font-size: 13px; margin-top: 2px; }
  .actions { display: flex; gap: 8px; flex-wrap: wrap; }
  button { cursor: pointer; border: 1px solid var(--border); background: var(--card); color: var(--text); padding: 8px 14px; border-radius: 8px; font-size: 13px; font-weight: 600; transition: .15s; }
  button:hover { border-color: var(--accent); }
  button.primary { background: #0284c7; border-color: #0284c7; }
  button.primary:hover { background: #0369a1; }
  button.danger { background: #dc2626; border-color: #dc2626; }
  button.danger:hover { background: #b91c1c; }
  button:disabled { opacity: .5; cursor: not-allowed; }
  .banner { padding: 16px 18px; border-radius: 12px; border: 1px solid var(--border); background: var(--card); margin-bottom: 18px; display: flex; justify-content: space-between; align-items: center; gap: 16px; flex-wrap: wrap; }
  .banner.OK { border-left: 5px solid var(--ok); }
  .banner.WARNING { border-left: 5px solid var(--warn); }
  .banner.ALERT_STALE_FILE, .banner.ALERT_MISSING_FILE, .banner.NEEDS_CONFIRMATION, .banner.AUTH_ERROR, .banner.ERROR { border-left: 5px solid var(--err); background: #2a171c; }
  .badge { display: inline-block; padding: 3px 10px; border-radius: 999px; font-size: 12px; font-weight: 700; letter-spacing: .02em; }
  .badge.OK { background: rgba(16,185,129,.18); color: #34d399; }
  .badge.WARNING { background: rgba(245,158,11,.18); color: #fbbf24; }
  .badge.ERR { background: rgba(239,68,68,.2); color: #f87171; }
  .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(150px, 1fr)); gap: 12px; margin-bottom: 20px; }
  .kpi { background: var(--card); border: 1px solid var(--border); border-radius: 10px; padding: 14px; }
  .kpi .label { color: var(--muted); font-size: 12px; margin-bottom: 4px; }
  .kpi .val { font-size: 24px; font-weight: 700; }
  .kpi.ok .val { color: #34d399; }
  .kpi.warn .val { color: #fbbf24; }
  .kpi.err .val { color: #f87171; }
  .card { background: var(--card); border: 1px solid var(--border); border-radius: 12px; padding: 16px; margin-bottom: 18px; }
  .card h2 { margin: 0 0 12px; font-size: 16px; }
  .tabs { display: flex; gap: 6px; flex-wrap: wrap; margin-bottom: 12px; }
  .tab { padding: 6px 12px; border-radius: 8px; background: #0f172a; border: 1px solid var(--border); color: var(--muted); font-size: 13px; cursor: pointer; }
  .tab.active { background: #0284c7; border-color: #0284c7; color: #fff; }
  table { width: 100%; border-collapse: collapse; font-size: 13px; }
  th, td { text-align: left; padding: 8px 10px; border-bottom: 1px solid var(--border); vertical-align: top; }
  th { color: var(--muted); font-weight: 600; font-size: 12px; text-transform: uppercase; }
  .mono { font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; font-size: 12px; }
  .empty { color: var(--muted); font-size: 13px; padding: 12px 0; }
  .meta { display: flex; gap: 18px; flex-wrap: wrap; font-size: 13px; color: var(--muted); margin-top: 6px; }
  .warn-list { margin: 8px 0 0; padding-left: 18px; color: #fbbf24; font-size: 13px; }
</style>
</head>
<body>
<div class="wrap">
  <header>
    <div>
      <h1>WB FBS Stocks Sync</h1>
      <div class="subtitle" id="sub">Загрузка состояния сервиса...</div>
    </div>
    <div class="actions">
      <button class="primary" id="btn-sync" onclick="triggerSync(false)">Запустить проход</button>
      <button id="btn-refresh" onclick="loadAll()">Обновить</button>
    </div>
  </header>

  <div id="banner" class="banner">
    <div>
      <div><span class="badge" id="status-badge">—</span> <strong id="status-msg">Ожидание первого прохода...</strong></div>
      <div class="meta" id="run-meta"></div>
      <ul class="warn-list" id="warn-list" style="display:none"></ul>
    </div>
    <div id="confirm-wrap" style="display:none">
      <button class="danger" id="btn-confirm" onclick="confirmPending()">Подтвердить и обновить WB</button>
    </div>
  </div>

  <div class="grid" id="kpi-grid"></div>

  <div class="card" id="wh-card" style="display:none">
    <h2>Разбивка по складам WB</h2>
    <div id="wh-table-wrap"></div>
  </div>

  <div class="card" id="marking-card" style="display:none">
    <h2>Маркировка Честный ЗНАК и поставки</h2>
    <div id="marking-table-wrap"></div>
  </div>

  <div class="card">
    <h2>Непрошедшие позиции и аномалии последнего прохода</h2>
    <div class="tabs" id="issue-tabs"></div>
    <div id="issues-table-wrap"></div>
  </div>

  <div class="card">
    <h2>История последних проходов</h2>
    <div id="history-wrap"></div>
  </div>
</div>

<script>
let currentRun = null;
let activeTab = 'bad';

function esc(s) {
  if (s === null || s === undefined) return '';
  return String(s).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
}

function badgeClass(status) {
  if (status === 'OK') return 'OK';
  if (status === 'WARNING') return 'WARNING';
  return 'ERR';
}

function fmtAge(sec) {
  if (sec === null || sec === undefined) return '—';
  const s = Math.round(sec);
  if (s < 60) return s + ' сек';
  const m = Math.floor(s / 60);
  if (m < 60) return m + ' мин ' + (s % 60) + ' сек';
  return Math.floor(m / 60) + ' ч ' + (m % 60) + ' мин';
}

function renderRun(r, config) {
  currentRun = r;
  document.getElementById('sub').textContent =
    `Склад: ${config.warehouse_name} | Файл: ${config.stocks_csv_path} | Интервал: ${config.sync_interval_seconds} с`;

  const banner = document.getElementById('banner');
  const badge = document.getElementById('status-badge');
  const msg = document.getElementById('status-msg');
  const meta = document.getElementById('run-meta');
  const warnList = document.getElementById('warn-list');
  const confirmWrap = document.getElementById('confirm-wrap');

  if (!r) {
    banner.className = 'banner';
    badge.className = 'badge';
    badge.textContent = 'IDLE';
    msg.textContent = 'Проходов ещё не было. Нажмите «Запустить проход».';
    meta.innerHTML = '';
    warnList.style.display = 'none';
    confirmWrap.style.display = 'none';
    document.getElementById('kpi-grid').innerHTML = '';
    document.getElementById('issues-table-wrap').innerHTML = '<div class="empty">Нет данных</div>';
    return;
  }

  banner.className = 'banner ' + r.status;
  badge.className = 'badge ' + badgeClass(r.status);
  badge.textContent = r.status;
  msg.textContent = r.message || '';
  meta.innerHTML = `
    <span>Проход #${r.run_id}</span>
    <span>Завершён: <strong>${esc(r.finished_at_msk || '—')}</strong></span>
    <span>Длительность: <strong>${(r.duration_ms / 1000).toFixed(2)} с</strong></span>
    <span>Склад WB: <strong>${esc(r.warehouse_name)} ${r.warehouse_id ? '(ID ' + r.warehouse_id + ')' : ''}</strong></span>
    <span>Возраст файла: <strong>${fmtAge(r.file_age_seconds)}</strong></span>
  `;

  if (r.warnings && r.warnings.length) {
    warnList.style.display = 'block';
    warnList.innerHTML = r.warnings.map(w => `<li>${esc(w)}</li>`).join('');
  } else {
    warnList.style.display = 'none';
  }

  confirmWrap.style.display = (r.status === 'NEEDS_CONFIRMATION' && r.file_hash) ? 'block' : 'none';

  const kpis = [
    { label: 'Строк в CSV', val: r.total_csv_rows, cls: '' },
    { label: 'Обновлено на WB', val: r.updated_count, cls: 'ok' },
    { label: 'Без изменений', val: r.unchanged_count, cls: '' },
    { label: 'Вычтено заказов', val: r.active_orders_subtracted || 0, cls: '' },
    { label: 'Маркировано (ЧЗ)', val: r.marking_orders_processed || 0, cls: 'ok' },
    { label: 'Multi-SKU суммировано', val: r.multi_sku_aggregated, cls: '' },
    { label: 'Битые / конфликты CSV', val: r.invalid_rows_count + r.conflicting_duplicates_count, cls: (r.invalid_rows_count + r.conflicting_duplicates_count) ? 'err' : '' },
    { label: 'Нет на WB', val: r.not_in_wb_count, cls: r.not_in_wb_count ? 'warn' : '' },
    { label: 'Ошибки WB API', val: r.wb_api_errors_count, cls: r.wb_api_errors_count ? 'err' : '' },
    { label: 'Запросов к API', val: r.api_requests_count, cls: '' },
  ];
  document.getElementById('kpi-grid').innerHTML = kpis.map(k =>
    `<div class="kpi ${k.cls}"><div class="label">${esc(k.label)}</div><div class="val">${k.val}</div></div>`
  ).join('');

  const whCard = document.getElementById('wh-card');
  if (r.warehouse_summaries && r.warehouse_summaries.length) {
    whCard.style.display = 'block';
    document.getElementById('wh-table-wrap').innerHTML = `
      <table>
        <thead><tr><th>Склад</th><th>ID</th><th>Совпало</th><th>Вычтено заказов</th><th>Обновлено</th><th>Без изм.</th><th>Ошибки</th><th>Поставка ЧЗ</th></tr></thead>
        <tbody>
          ${r.warehouse_summaries.map(w => `
            <tr>
              <td><strong>${esc(w.warehouse_name)}</strong></td>
              <td class="mono">${w.warehouse_id}</td>
              <td>${w.matched_chrts}</td>
              <td>${w.active_orders_subtracted || 0}</td>
              <td>${w.updated_count}</td>
              <td>${w.unchanged_count}</td>
              <td>${w.errors_count}</td>
              <td class="mono">${esc(w.supply_id || '—')}</td>
            </tr>
          `).join('')}
        </tbody>
      </table>`;
  } else {
    whCard.style.display = 'none';
  }

  renderIssues(r.issues || []);
}

function renderMarking(assignments) {
  const card = document.getElementById('marking-card');
  if (!assignments || !assignments.length) {
    card.style.display = 'none';
    return;
  }
  card.style.display = 'block';
  document.getElementById('marking-table-wrap').innerHTML = `
    <table>
      <thead><tr><th>Задание WB</th><th>Артикул</th><th>Баркод</th><th>Поставка</th><th>Склад ID</th><th>SGTIN</th><th>Проверено</th></tr></thead>
      <tbody>
        ${assignments.map(a => `
          <tr>
            <td class="mono">${a.order_id}</td>
            <td class="mono">${esc(a.article)}</td>
            <td class="mono">${esc(a.barcode)}</td>
            <td class="mono">${esc(a.supply_id)}</td>
            <td class="mono">${a.warehouse_id}</td>
            <td class="mono">${esc(a.sgtin.replace(/\\u001d/g, '␝'))}</td>
            <td>${a.verified ? 'Да' : 'Нет'}</td>
          </tr>
        `).join('')}
      </tbody>
    </table>`;
}

function renderIssues(issues) {
  const groups = {
    bad: issues.filter(i => ['invalid_row', 'conflicting_duplicate', 'multi_sku_conflict', 'unknown_warehouse'].includes(i.category)),
    marking: issues.filter(i => ['missing_marking_code', 'marking_api_error', 'oversell_clamped'].includes(i.category)),
    not_in_wb: issues.filter(i => i.category === 'not_in_wb'),
    wb_api: issues.filter(i => i.category === 'wb_api_error'),
    info: issues.filter(i => i.category === 'identical_duplicate'),
  };

  const tabs = [
    { id: 'bad', label: `Битые строки и конфликты (${groups.bad.length})` },
    { id: 'marking', label: `Маркировка и оверселл (${groups.marking.length})` },
    { id: 'not_in_wb', label: `Нет на WB (${groups.not_in_wb.length})` },
    { id: 'wb_api', label: `Ошибки WB API (${groups.wb_api.length})` },
    { id: 'info', label: `Идентичные дубли (${groups.info.length})` },
  ];
  document.getElementById('issue-tabs').innerHTML = tabs.map(t =>
    `<button class="tab ${activeTab === t.id ? 'active' : ''}" onclick="setTab('${t.id}')">${esc(t.label)}</button>`
  ).join('');

  const list = groups[activeTab] || [];
  const wrap = document.getElementById('issues-table-wrap');
  if (!list.length) {
    wrap.innerHTML = '<div class="empty">В этой категории записей нет.</div>';
    return;
  }
  wrap.innerHTML = `
    <table>
      <thead><tr><th>Стр.</th><th>Склад</th><th>Баркод</th><th>chrtId</th><th>Значение</th><th>Причина</th></tr></thead>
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
    </table>`;
}

function setTab(id) {
  activeTab = id;
  if (currentRun) renderIssues(currentRun.issues || []);
}

function renderHistory(runs) {
  const wrap = document.getElementById('history-wrap');
  if (!runs || !runs.length) {
    wrap.innerHTML = '<div class="empty">История пуста.</div>';
    return;
  }
  wrap.innerHTML = `
    <table>
      <thead><tr><th>#</th><th>Время (МСК)</th><th>Статус</th><th>Обновлено</th><th>Без изм.</th><th>Пропущено</th><th>API</th><th>Длит.</th><th>Сообщение</th></tr></thead>
      <tbody>
        ${runs.map(r => {
          const skipped = r.invalid_rows_count + r.conflicting_duplicates_count + r.not_in_wb_count + r.wb_api_errors_count;
          return `
            <tr style="cursor:pointer" onclick="loadRun(${r.run_id})">
              <td class="mono">${r.run_id}</td>
              <td class="mono">${esc(r.finished_at_msk || '—')}</td>
              <td><span class="badge ${badgeClass(r.status)}">${esc(r.status)}</span></td>
              <td>${r.updated_count}</td>
              <td>${r.unchanged_count}</td>
              <td>${skipped}</td>
              <td>${r.api_requests_count}</td>
              <td class="mono">${(r.duration_ms / 1000).toFixed(2)} с</td>
              <td>${esc(r.message)}</td>
            </tr>`;
        }).join('')}
      </tbody>
    </table>`;
}

async function loadAll() {
  const [stRes, hRes] = await Promise.all([fetch('/api/status'), fetch('/api/runs?limit=20')]);
  const st = await stRes.json();
  const hist = await hRes.json();
  renderRun(st.latest_run, st.config);
  renderMarking(st.marking_assignments || []);
  renderHistory(hist.runs);
}

async function loadRun(id) {
  const [rRes, stRes] = await Promise.all([fetch('/api/runs/' + id), fetch('/api/status')]);
  const data = await rRes.json();
  const st = await stRes.json();
  renderRun(data.run, st.config);
}

async function triggerSync(confirmFlag) {
  const btn = document.getElementById('btn-sync');
  btn.disabled = true;
  try {
    const res = await fetch('/api/sync?confirm=' + (confirmFlag ? 'true' : 'false'), { method: 'POST' });
    if (!res.ok) {
      const err = await res.json();
      alert('Ошибка: ' + (err.detail || res.statusText));
    }
    await loadAll();
  } finally {
    btn.disabled = false;
  }
}

async function confirmPending() {
  const btn = document.getElementById('btn-confirm');
  btn.disabled = true;
  try {
    const res = await fetch('/api/confirm', { method: 'POST' });
    if (!res.ok) {
      const err = await res.json();
      alert('Ошибка подтверждения: ' + (err.detail || res.statusText));
    }
    await loadAll();
  } finally {
    btn.disabled = false;
  }
}

loadAll();
setInterval(loadAll, 15000);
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

    @app.get("/api/status")
    def api_status() -> dict[str, Any]:
        latest = storage.get_latest_run()
        return {
            "config": {
                "warehouse_name": settings.wb_warehouse_name,
                "warehouse_aliases": settings.warehouse_alias_map(),
                "stocks_csv_path": str(settings.stocks_csv_path),
                "marking_codes_path": str(settings.marking_codes_path) if settings.marking_codes_path else None,
                "sync_interval_seconds": settings.sync_interval_seconds,
                "file_stale_max_age_seconds": settings.file_stale_max_age_seconds,
                "delta_sync_enabled": settings.delta_sync_enabled,
            },
            "latest_run": _serialize_report(latest),
            "marking_assignments": storage.list_marking_assignments(),
        }

    @app.get("/api/runs")
    def api_runs(limit: int = Query(default=20, ge=1, le=200)) -> dict[str, Any]:
        runs = storage.list_runs(limit=limit)
        return {"runs": [_serialize_report(r) for r in runs]}

    @app.get("/api/runs/{run_id}")
    def api_run_detail(run_id: int) -> dict[str, Any]:
        run = storage.get_run(run_id)
        if run is None:
            raise HTTPException(status_code=404, detail="Проход не найден")
        return {"run": _serialize_report(run)}

    @app.post("/api/sync")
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

    @app.post("/api/confirm")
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
