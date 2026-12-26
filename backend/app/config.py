from functools import lru_cache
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
    return Settings()
