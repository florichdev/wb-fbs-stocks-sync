"""Application configuration loaded from environment variables / .env."""

from __future__ import annotations

from pathlib import Path
from typing import Optional

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Service configuration. Never hardcode API URLs or tokens."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    # Wildberries API
    wb_api_token: SecretStr = Field(default=SecretStr(""), description="WB API JWT token")
    wb_content_api_url: str = Field(
        default="https://content-api.wildberries.ru",
        description="Base URL for WB Content API",
    )
    wb_marketplace_api_url: str = Field(
        default="https://marketplace-api.wildberries.ru",
        description="Base URL for WB Marketplace API",
    )
    wb_common_api_url: str = Field(
        default="https://common-api.wildberries.ru",
        description="Base URL for WB Common API",
    )
    wb_warehouse_name: str = Field(
        default="Основной склад",
        description="Default FBS warehouse name (used for 2-column CSV without 'склад' column)",
    )
    wb_warehouse_id: Optional[int] = Field(
        default=None,
        description="Optional explicit warehouse ID (for single-warehouse mode)",
    )
    wb_warehouse_aliases: str = Field(
        default="Основной=Основной склад,Химки=Склад Химки",
        description="Comma-separated CSV warehouse alias -> WB warehouse name pairs",
    )

    # Exchange files & schedule
    stocks_csv_path: Path = Field(default=Path("data/stocks.csv"))
    marking_codes_path: Optional[Path] = Field(default=Path("data/marking_codes.txt"))
    marking_supply_name: str = Field(default="Маркированные товары")
    subtract_active_orders: bool = Field(default=True)
    sync_interval_seconds: int = Field(default=30, ge=5, le=86400)
    file_stale_max_age_seconds: int = Field(default=3600, ge=60)
    file_stale_warn_age_seconds: int = Field(default=1800, ge=30)
    file_stability_check_seconds: float = Field(default=0.5, ge=0.0, le=10.0)

    # Batching, rate limiting & retries
    wb_batch_size: int = Field(default=1000, ge=1, le=1000)
    wb_max_retries: int = Field(default=4, ge=0, le=10)
    wb_retry_base_delay_seconds: float = Field(default=1.0, ge=0.05, le=30.0)
    wb_http_timeout_seconds: float = Field(default=30.0, ge=1.0, le=120.0)
    wb_catalog_cache_ttl_seconds: int = Field(default=1800, ge=0)
    delta_sync_enabled: bool = Field(default=True)

    # Circuit breaker / safety guards
    circuit_breaker_zero_ratio: float = Field(default=0.30, ge=0.01, le=1.0)
    circuit_breaker_min_zero_count: int = Field(default=50, ge=1)
    circuit_breaker_min_valid_ratio: float = Field(default=0.50, ge=0.05, le=1.0)
    unknown_sku_warn_threshold: int = Field(default=50, ge=1)

    # Storage, logging & web UI
    db_path: Path = Field(default=Path("data/state.db"))
    log_dir: Path = Field(default=Path("logs"))
    log_max_bytes: int = Field(default=5 * 1024 * 1024, ge=1024)
    log_backup_count: int = Field(default=5, ge=1, le=50)
    web_host: str = Field(default="127.0.0.1")
    web_port: int = Field(default=8000, ge=1, le=65535)
    web_api_key: Optional[SecretStr] = Field(
        default=None,
        description="Optional Bearer / X-API-Key token protecting /api/* endpoints",
    )

    # Optional alert webhook
    alert_webhook_url: Optional[str] = Field(default=None)

    @field_validator("wb_content_api_url", "wb_marketplace_api_url", "wb_common_api_url")
    @classmethod
    def _strip_trailing_slash(cls, v: str) -> str:
        return v.strip().rstrip("/")

    @field_validator(
        "wb_warehouse_id",
        "alert_webhook_url",
        "marking_codes_path",
        "web_api_key",
        mode="before",
    )
    @classmethod
    def _empty_str_to_none(cls, v):
        if isinstance(v, str) and not v.strip():
            return None
        return v

    def warehouse_alias_map(self) -> dict[str, str]:
        """Parse 'Основной=Основной склад,Химки=Склад Химки' into a lookup dict."""
        mapping: dict[str, str] = {}
        for part in self.wb_warehouse_aliases.split(","):
            part = part.strip()
            if "=" in part:
                alias, full = part.split("=", 1)
                if alias.strip() and full.strip():
                    mapping[alias.strip()] = full.strip()
        return mapping

    def masked_token(self) -> str:
        raw = self.wb_api_token.get_secret_value()
        if not raw:
            return "<EMPTY>"
        if len(raw) <= 10:
            return "***REDACTED***"
        return f"{raw[:4]}...{raw[-4:]} (REDACTED)"

