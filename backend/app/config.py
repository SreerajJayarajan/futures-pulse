from functools import lru_cache
from pathlib import Path
import os
import yaml
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=(".env", "../.env"), env_file_encoding="utf-8", extra="ignore")
    app_name: str = "FuturesPulse Scanner"
    environment: str = "development"
    database_url: str = "sqlite+aiosqlite:///./futurespulse.db"
    binance_rest_url: str = "https://fapi.binance.com"
    binance_ws_url: str = "wss://fstream.binance.com/stream"
    min_quote_volume_usdt: float = 10_000_000
    derivative_refresh_seconds: int = 300
    orderbook_refresh_seconds: int = 30
    orderbook_symbols_per_cycle: int = 25
    orderbook_depth_limit: int = 100
    candle_limit: int = 300
    websocket_symbols_per_connection: int = 200
    request_timeout_seconds: float = 12.0
    max_concurrent_requests: int = 8
    max_requests_per_minute: int = 1200
    log_level: str = "INFO"
    binance_api_key: str | None = None
    telegram_bot_token: str | None = None
    telegram_chat_id: str | None = None
    timeframes: list[str] = Field(default_factory=lambda: ["15m", "1h", "4h", "1d"])

@lru_cache
def get_settings() -> Settings:
    # YAML supplies defaults; environment variables take precedence.
    config_path = Path(__file__).resolve().parents[2] / "config" / "scanner.yaml"
    yaml_values = yaml.safe_load(config_path.read_text()) if config_path.exists() else {}
    market = (yaml_values or {}).get("market", {})
    limits = (yaml_values or {}).get("rate_limits", {})
    defaults = {
        "min_quote_volume_usdt": market.get("min_quote_volume_usdt"),
        "timeframes": market.get("timeframes"),
        "candle_limit": market.get("candle_limit"),
        "derivative_refresh_seconds": market.get("derivative_refresh_seconds"),
        "orderbook_refresh_seconds": market.get("orderbook_refresh_seconds"),
        "orderbook_symbols_per_cycle": market.get("orderbook_symbols_per_cycle"),
        "orderbook_depth_limit": market.get("orderbook_depth_limit"),
        "websocket_symbols_per_connection": market.get("websocket_symbols_per_connection"),
        "max_requests_per_minute": limits.get("max_requests_per_minute"),
        "max_concurrent_requests": limits.get("max_concurrent_requests"),
    }
    env_names = {
        "min_quote_volume_usdt": "MIN_QUOTE_VOLUME_USDT", "timeframes": "TIMEFRAMES",
        "candle_limit": "CANDLE_LIMIT", "derivative_refresh_seconds": "DERIVATIVE_REFRESH_SECONDS",
        "orderbook_refresh_seconds": "ORDERBOOK_REFRESH_SECONDS",
        "orderbook_symbols_per_cycle": "ORDERBOOK_SYMBOLS_PER_CYCLE",
        "orderbook_depth_limit": "ORDERBOOK_DEPTH_LIMIT",
        "websocket_symbols_per_connection": "WEBSOCKET_SYMBOLS_PER_CONNECTION",
        "max_requests_per_minute": "MAX_REQUESTS_PER_MINUTE",
        "max_concurrent_requests": "MAX_CONCURRENT_REQUESTS",
    }
    values = {key: value for key, value in defaults.items()
              if value is not None and not os.getenv(env_names[key])}
    return Settings(**values)
