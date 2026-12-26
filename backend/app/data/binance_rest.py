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
            last_error = None
            for attempt in range(4):
                await self.limiter.acquire(weight)
                try:
                    response = await self._client.get(path, params=params)
                    self.limiter.observe_headers(response.headers)
                    if response.status_code == 429:
                        delay = float(response.headers.get("Retry-After", str(2 ** attempt)))
                        log.warning("Binance rate limit response; retrying in %.1fs", delay)
                        await asyncio.sleep(min(max(delay, 1), 60))
                        last_error = BinanceAPIError("Binance HTTP 429 rate limit")
                        continue
                    if response.status_code == 418:
                        delay = float(response.headers.get("Retry-After", "120"))
                        raise BinanceAPIError(f"Binance IP ban response (418); stop requests and wait at least {delay:.0f}s")
                    if response.status_code >= 500:
                        last_error = BinanceAPIError(f"Binance server error {response.status_code}")
                        await asyncio.sleep(min(2 ** attempt, 15))
                        continue
                    response.raise_for_status()
                    payload = response.json()
                    if isinstance(payload, dict) and "code" in payload and payload.get("code", 0) < 0:
                        raise BinanceAPIError(f"Binance error {payload.get('code')}: {payload.get('msg')}")
                    return payload
                except (httpx.TimeoutException, httpx.NetworkError) as exc:
                    last_error = exc
                    log.warning("Transient Binance network error for %s: %s", path, exc)
                    if attempt < 3:
                        await asyncio.sleep(min(2 ** attempt, 15))
                except httpx.HTTPStatusError as exc:
                    raise BinanceAPIError(f"HTTP {exc.response.status_code} for {path}: {exc.response.text[:300]}") from exc
            raise BinanceAPIError(f"Binance request failed after retries for {path}: {last_error}")

    async def exchange_info(self):
        return await self._get("/fapi/v1/exchangeInfo")

    async def ticker_24h(self):
        return await self._get("/fapi/v1/ticker/24hr", weight=40)

    async def klines(self, symbol: str, interval: str, limit: int = 300):
        safe_limit = min(limit, 1500)
        weight = 1 if safe_limit < 100 else (2 if safe_limit < 500 else (5 if safe_limit <= 1000 else 10))
        return await self._get("/fapi/v1/klines", {"symbol": symbol, "interval": interval, "limit": safe_limit}, weight=weight)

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
