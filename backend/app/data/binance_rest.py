from __future__ import annotations
import asyncio
import logging
from typing import Any
import httpx
from app.config import Settings
from app.data.rate_limiter import AsyncRateLimiter

log = logging.getLogger(__name__)

class BinanceAPIError(RuntimeError):
    pass

class BinanceUSDMClient:
    """Public, read-only USDⓈ-M Futures market-data client. No order methods exist."""
    def __init__(self, settings: Settings, client: httpx.AsyncClient | None = None):
        self.settings = settings
        self._client = client or httpx.AsyncClient(base_url=settings.binance_rest_url,
            timeout=settings.request_timeout_seconds, headers={"User-Agent": "FuturesPulse-Scanner/0.1"})
        self._owns_client = client is None
        self.limiter = AsyncRateLimiter(settings.max_requests_per_minute)
        self._semaphore = asyncio.Semaphore(settings.max_concurrent_requests)

    async def close(self):
        if self._owns_client:
            await self._client.aclose()

    async def _get(self, path: str, params: dict[str, Any] | None = None, *, weight: int = 1):
        async with self._semaphore:
            await self.limiter.acquire(weight)
            try:
                response = await self._client.get(path, params=params)
                self.limiter.observe_headers(response.headers)
                if response.status_code in (418, 429):
                    retry_after = float(response.headers.get("Retry-After", "2"))
                    log.warning("Binance throttled request (%s); pausing %.1fs", response.status_code, retry_after)
                    await asyncio.sleep(min(max(retry_after, 1), 60))
                    response.raise_for_status()
                response.raise_for_status()
                payload = response.json()
                if isinstance(payload, dict) and "code" in payload and payload.get("code", 0) < 0:
                    raise BinanceAPIError(f"Binance error {payload.get('code')}: {payload.get('msg')}")
                return payload
            except (httpx.TimeoutException, httpx.NetworkError):
                log.exception("Transient Binance network error for %s", path)
                raise
            except httpx.HTTPStatusError as exc:
                raise BinanceAPIError(f"HTTP {exc.response.status_code} for {path}: {exc.response.text[:300]}") from exc

    async def exchange_info(self):
        return await self._get("/fapi/v1/exchangeInfo")

    async def ticker_24h(self):
        return await self._get("/fapi/v1/ticker/24hr", weight=40)

    async def klines(self, symbol: str, interval: str, limit: int = 500):
        return await self._get("/fapi/v1/klines", {"symbol": symbol, "interval": interval, "limit": min(limit, 1500)})

    async def premium_index(self):
        return await self._get("/fapi/v1/premiumIndex", weight=10)

    async def open_interest(self, symbol: str):
        return await self._get("/fapi/v1/openInterest", {"symbol": symbol})

    async def open_interest_history(self, symbol: str, period: str = "5m", limit: int = 30):
        return await self._get("/futures/data/openInterestHist", {"symbol": symbol, "period": period, "limit": min(limit, 500)})

    async def global_long_short_ratio(self, symbol: str, period: str = "5m", limit: int = 30):
        return await self._get("/futures/data/globalLongShortAccountRatio", {"symbol": symbol, "period": period, "limit": min(limit, 500)})

    async def taker_long_short_ratio(self, symbol: str, period: str = "5m", limit: int = 30):
        return await self._get("/futures/data/takerlongshortRatio", {"symbol": symbol, "period": period, "limit": min(limit, 500)})

    async def order_book(self, symbol: str, limit: int = 100):
        allowed = limit if limit in (5, 10, 20, 50, 100, 500, 1000) else 100
        weight = 5 if allowed == 100 else (10 if allowed == 500 else (20 if allowed == 1000 else 2))
        return await self._get("/fapi/v1/depth", {"symbol": symbol, "limit": allowed}, weight=weight)
