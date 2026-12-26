# Wildberries FBS Inventory Sync

[![CI](https://github.com/florichdev/wb-fbs-stocks-sync/actions/workflows/ci.yml/badge.svg)](https://github.com/florichdev/wb-fbs-stocks-sync/actions/workflows/ci.yml)

A Python service that imports warehouse stock from CSV, accounts for active FBS orders and previews changes before updating Wildberries.

![Inventory dashboard](docs/dashboard.png)

## Why inventory needs validation

An item reserved by an active order may still appear in a warehouse export. Sending the raw quantity can make that item available twice. A malformed export can also turn available stock into zeros across many listings.

## Example

Synthetic two-column CSV (barcode and quantity), using the field names from the warehouse format.

```csv
баркод;остаток
4600000000015;12
```

| Warehouse stock | Reserved by active orders | Available | Current marketplace stock | Proposed change |
|---:|---:|---:|---:|---:|
| 12 | 3 | 9 | 11 | -2 |

This is an illustrative calculation for one matched item in one warehouse. See the [sample CSV](examples/stocks_sample.csv) for a multi-warehouse input.

## Update flow

```mermaid
flowchart TD
    CSV[Warehouse CSV] --> Parse[Validate rows and match items]
    Parse --> Calc[Calculate available stock]
    Orders[Active FBS orders] --> Calc
    Calc --> Check{Update mode}
    Check -->|Dry run| Preview[Review changes without writing stock]
    Check -->|Live| Guard{Suspicious mass reset?}
    Guard -->|Yes| Stop[Pause for review]
    Guard -->|No| WB[Wildberries API]
```

If many quantities unexpectedly drop to zero, check the source file, item mapping and warehouse selection before confirming the update. Do not schedule automatic confirmation.

## Quick start

Use Python 3.11 or newer. From the repository root, create and activate a virtual environment, then run the offline tests.

```bash
python -m venv .venv
# Windows PowerShell: .venv\Scripts\Activate.ps1
# Linux or macOS: source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pytest -v
```

## Preview an update

Prepare the local configuration from the supplied example and configure the marketplace connection. A dry run prevents stock writes but can still read from the API.

```bash
python run.py --once --dry-run --csv examples/stocks_sample.csv
```

| Command | Purpose |
|---|---|
| `python run.py --web-only` | Inspect stored history and anomalies in the FastAPI dashboard |
| `python run.py --once --dry-run` | Preview the configured input without writing stock |
| `python run.py` | Start scheduled synchronization and the dashboard at http://127.0.0.1:8000 |
| `python run.py --once --confirm` | Explicitly confirm the circuit breaker for the current input. Can write live stock. |

## Implementation

- CSV parsing handles byte order marks, CP1251 input and duplicate rows.
- The API client retries transient failures and splits rejected batches to isolate problematic items.
- The marking workflow handles SGTIN codes and preserves group separators.
- SQLite stores synchronization history for the FastAPI dashboard.

## Architecture

```mermaid
flowchart LR
    CSV["stocks.csv + marking_codes.txt"] --> Parser["csv_parser.py<br/>(BOM/CP1251, stability check,<br/>anomalies & duplicates)"]
    Parser --> Engine["sync_engine.py<br/>(multi-warehouse, active orders,<br/>multi-SKU, Circuit Breaker)"]
    WB["Wildberries API v2/v3<br/>(Content + Marketplace)"] <--> Client["wb_client.py<br/>(rate-limiter, retries,<br/>409 bisection)"]
    Engine <--> Client
    Engine --> DB[("SQLite state.db<br/>(history, confirmations,<br/>SGTIN registry)")]
    DB --> Web["web.py (FastAPI)<br/>Dashboard & JSON API"]
```

---

<details>
<summary>Инженерные решения на русском</summary>

## Ключевые инженерные решения

1. **Устойчивая выгрузка каталога и multi-SKU (`Content API v2`):**
   - Автоматическая пагинация `POST /content/v2/get/cards/list` с явной сортировкой `sort: {"ascending": true}` (исключает пропуски карточек при дефолтном курсоре) и маппинг `barcode (sku) → chrtId`.
   - Если к одному размеру (`chrtId`) привязано несколько баркодов, остатки корректно суммируются; при битой или конфликтной строке в любом из баркодов обновление всего `chrtId` безопасно пропускается (`multi_sku_conflict`).
2. **Мультисклад и вычет активных FBS-заказов (`Marketplace API v3`):**
   - Поддержка как 2-колоночных (`баркод;остаток`), так и 3-колоночных (`баркод;склад;остаток`) CSV-файлов с маппингом алиасов складов через `.env`.
   - Раздельный расчёт по каждому складу: вычитаются только активные неотгруженные заказы (`supplierStatus in ('new', 'confirm')` и `wbStatus == 'waiting'`); завершённые и отменённые заказы не трогаются. При `остаток - заказы < 0` остаток безопасно зажимается в `0` с предупреждением `oversell_clamped`.
3. **Устойчивый парсер "грязных" CSV (`csv_parser.py`):**
   - Автоопределение кодировки (`UTF-8`, `UTF-8-BOM`, `CP1251`) и разделителя (`;` / `,`).
   - Проверка стабильности размера/`mtime` (`FileBeingWrittenError`) - защита от чтения файла в момент дозаписи из 1С/учётной системы.
   - Изоляция битых строк (отрицательные, нечисловые `н/д`, дробные, пустые), дедупликация идентичных дублей и безопасный пропуск конфликтующих дублей с фиксацией номера строки и причины.
4. **Отказоустойчивый HTTP-клиент и батчинг (`wb_client.py`):**
   - Дельта-синхронизация (отправляются только изменившиеся остатки) батчами до `1000` `chrtId` с контрольной сверкой после `PUT`.
   - Адаптивный rate-limiter по заголовкам `X-Ratelimit-Remaining` / `X-Ratelimit-Reset` / `Retry-After`.
   - Fail-fast при `401/403`, exponential backoff + jitter при `429`/`5xx`/сетевых сбоях.
   - **Рекурсивная бисекция батчей при `400/409`:** изолирует единичные проблемные `chrtId`, чтобы остальные валидные товары в пачке можно было обновить.
5. **Предохранитель (Circuit Breaker) и защита от просроченной выгрузки:**
   - При массовом обнулении (`≥ 30%` позиций и `≥ 50` шт.) или резком обрыве файла (`< 50%` каталога) запись на WB приостанавливается (`NEEDS_CONFIRMATION`) до явного подтверждения человеком через веб-кнопку или CLI (`--confirm`), привязанного к `SHA-256` хэшу файла.
   - При пропаже или устаревании файла (`> 1 ч`) остатки на WB **замораживаются** (без опасной простановки `1`, вызывающей оверселл и штрафы).
6. **Автоматизация маркировки "Честный ЗНАК" (`SGTIN`):**
   - Чтение кодов с сохранением управляющего символа GS (`\x1d`), извлечение `EAN-13` из 14-значного `GTIN`, строгая привязка к совпадающему баркоду, создание поставок по складам, привязка `SGTIN` с контрольной проверкой и защитой от повторного использования кода в SQLite (`UNIQUE(sgtin)`).

</details>

## License

[MIT](LICENSE)
