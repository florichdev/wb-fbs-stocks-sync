# WB FBS Stocks Sync

[![CI](https://github.com/florichdev/wb-fbs-stocks-sync/actions/workflows/ci.yml/badge.svg)](https://github.com/florichdev/wb-fbs-stocks-sync/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?style=flat-square&logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-Dashboard-009688?style=flat-square&logo=fastapi&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-18181B?style=flat-square)

> **English Summary:** Fault-tolerant Python service (`FastAPI` + `httpx` + `Pydantic v2` + `SQLite`) for multi-warehouse Wildberries FBS stock synchronization and Chestny ZNAK (`SGTIN`) marking automation. Handles dirty CSV exports, active FBS order subtraction, batching with rate-limits/retries, 409 batch bisection, zero-stock Circuit Breaker protection, `SecretStr` log redaction, `--dry-run` mode, and a real-time monitoring web dashboard. Covered by **24 unit & integration tests (`pytest`)** with GitHub Actions CI.

Сервис автоматической синхронизации остатков FBS и маркировки «Честный ЗНАК» для **Wildberries API v3** из складских CSV-выгрузок с веб-дашбордом мониторинга, предохранителями от массового обнуления и безопасным логированием.

![WB FBS Stocks Sync Dashboard](docs/dashboard.png)

---

## Ключевые инженерные решения

1. **Устойчивая выгрузка каталога и multi-SKU (`Content API v2`):**
   - Автоматическая пагинация `POST /content/v2/get/cards/list` с явной сортировкой `sort: {"ascending": true}` (исключает пропуски карточек при дефолтном курсоре) и маппинг `barcode (sku) → chrtId`.
   - Если к одному размеру (`chrtId`) привязано несколько баркодов, остатки корректно суммируются; при битой или конфликтной строке в любом из баркодов обновление всего `chrtId` безопасно пропускается (`multi_sku_conflict`).
2. **Мультисклад и вычет активных FBS-заказов (`Marketplace API v3`):**
   - Поддержка как 2-колоночных (`баркод;остаток`), так и 3-колоночных (`баркод;склад;остаток`) CSV-файлов с маппингом алиасов складов через `.env`.
   - Раздельный расчёт по каждому складу: вычитаются только активные неотгруженные заказы (`supplierStatus in ('new', 'confirm')` и `wbStatus == 'waiting'`); завершённые и отменённые заказы не трогаются. При `остаток - заказы < 0` остаток безопасно зажимается в `0` с предупреждением `oversell_clamped`.
3. **Устойчивый парсер «грязных» CSV (`csv_parser.py`):**
   - Автоопределение кодировки (`UTF-8`, `UTF-8-BOM`, `CP1251`) и разделителя (`;` / `,`).
   - Проверка стабильности размера/`mtime` (`FileBeingWrittenError`) — защита от чтения файла в момент дозаписи из 1С/учётной системы.
   - Изоляция битых строк (отрицательные, нечисловые `н/д`, дробные, пустые), дедупликация идентичных дублей и безопасный пропуск конфликтующих дублей с фиксацией номера строки и причины.
4. **Отказоустойчивый HTTP-клиент и батчинг (`wb_client.py`):**
   - Дельта-синхронизация (отправляются только изменившиеся остатки) батчами до `1000` `chrtId` с контрольной сверкой после `PUT`.
   - Адаптивный rate-limiter по заголовкам `X-Ratelimit-Remaining` / `X-Ratelimit-Reset` / `Retry-After`.
   - Fail-fast при `401/403`, exponential backoff + jitter при `429`/`5xx`/сетевых сбоях.
   - **Рекурсивная бисекция батчей при `400/409`:** изолирует единичные проблемные `chrtId`, чтобы остальные валидные товары в пачке гарантированно обновились.
5. **Предохранитель (Circuit Breaker) и защита от просроченной выгрузки:**
   - При массовом обнулении (`≥ 30%` позиций и `≥ 50` шт.) или резком обрыве файла (`< 50%` каталога) запись на WB приостанавливается (`NEEDS_CONFIRMATION`) до явного подтверждения человеком через веб-кнопку или CLI (`--confirm`), привязанного к `SHA-256` хэшу файла.
   - При пропаже или устаревании файла (`> 1 ч`) остатки на WB **замораживаются** (без опасной простановки `1`, вызывающей оверселл и штрафы).
6. **Автоматизация маркировки «Честный ЗНАК» (`SGTIN`):**
   - Чтение кодов с сохранением управляющего символа GS (`\x1d`), извлечение `EAN-13` из 14-значного `GTIN`, строгая привязка к совпадающему баркоду, создание поставок по складам, привязка `SGTIN` с контрольной проверкой и защитой от повторного использования кода в SQLite (`UNIQUE(sgtin)`).
7. **Безопасность и аудит (`logging_setup.py`, `config.py`):**
   - Токен хранится в `pydantic.SecretStr` и полностью маскируется (`***REDACTED***`) в `service.log` и ротируемом `http_audit.jsonl` (заголовки, URL, тела и ошибки).
   - Поддержка безопасного режима `--dry-run` без записи на Wildberries.

---

## Архитектура потока данных

```mermaid
flowchart LR
    CSV["stocks.csv + marking_codes.txt"] --> Parser["csv_parser.py\n(BOM/CP1251, stability check,\nanomalies & duplicates)"]
    Parser --> Engine["sync_engine.py\n(multi-warehouse, active orders,\nmulti-SKU, Circuit Breaker)"]
    WB["Wildberries API v2/v3\n(Content + Marketplace)"] <--> Client["wb_client.py\n(rate-limiter, retries,\n409 bisection)"]
    Engine <--> Client
    Engine --> DB[("SQLite state.db\n(history, confirmations,\nSGTIN registry)")]
    DB --> Web["web.py (FastAPI)\nDashboard & JSON API"]
```

---

## Структура проекта

```text
wb-fbs-stocks-sync/
├── run.py                          # Точка входа (демон + веб-дашборд / CLI)
├── requirements.txt
├── pyproject.toml
├── .env.example                    # Шаблон конфигурации (без секретов)
├── .github/workflows/ci.yml        # GitHub Actions CI (pytest)
├── examples/
│   ├── stocks_sample.csv           # Синтетический 3-колоночный CSV с edge-cases
│   └── marking_codes_sample.txt    # Синтетические GS1-коды маркировки (\x1d)
├── docs/
│   └── dashboard.png               # Скриншот веб-дашборда FastAPI
├── src/wb_stocks_service/
│   ├── config.py                   # Конфигурация (pydantic-settings + SecretStr)
│   ├── models.py                   # Модели проходов, складов, аномалий и каталога
│   ├── logging_setup.py            # Ротируемые логи + маскирование JWT/заголовков
│   ├── csv_parser.py               # Парсер CSV/кодов, stability check и валидация
│   ├── wb_client.py                # Клиент WB API (rate-limit, backoff, 409 bisection)
│   ├── storage.py                  # SQLite-хранилище истории, подтверждений и SGTIN
│   ├── sync_engine.py              # Оркестратор синхронизации + Circuit Breaker
│   ├── web.py                      # FastAPI веб-дашборд + REST API управления
│   └── cli.py                      # CLI (--once, --dry-run, --confirm, --web-only)
└── tests/                          # 24 unit и integration теста (pytest)
```

---

## Быстрый старт

Требования: **Python 3.11+**.

```bash
# 1. Клонировать репозиторий и создать виртуальное окружение
git clone https://github.com/florichdev/wb-fbs-stocks-sync.git
cd wb-fbs-stocks-sync
python -m venv .venv
# Windows: .venv\Scripts\activate  |  Linux/macOS: source .venv/bin/activate

# 2. Установить зависимости
pip install -r requirements.txt

# 3. Запустить все 24 автотеста (работают полностью автономно без WB API)
python -m pytest -v

# 4. Настроить .env из шаблона и проверить в безопасном режиме --dry-run
cp .env.example .env
python run.py --once --dry-run --csv examples/stocks_sample.csv
```

### Основные режимы CLI

| Команда | Описание |
|---|---|
| `python run.py` | Фоновая синхронизация по расписанию + веб-дашборд `http://127.0.0.1:8000` |
| `python run.py --once --dry-run` | Разовый проверочный проход без записи остатков на WB |
| `python run.py --once --confirm` | Разовый проход с явным подтверждением Circuit Breaker для текущего CSV |
| `python run.py --web-only` | Запуск только веб-дашборда для просмотра истории и аномалий из SQLite |
| `python -m pytest -v` | Полный прогон 24 unit и integration тестов |

---

## Стек

`Python 3.12` · `FastAPI` · `httpx` · `Pydantic v2` · `SQLite` · `Pytest` · `GitHub Actions` · `HTML / CSS / JS`

## Лицензия

[MIT](LICENSE) © 2026 Vadim Florich
