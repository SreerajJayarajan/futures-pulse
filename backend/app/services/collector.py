from __future__ import annotations
import asyncio
import logging
from datetime import datetime, timezone
from sqlalchemy import update
from app.config import Settings
from app.data.binance_rest import BinanceUSDMClient
from app.data.binance_ws import BinanceKlineStream
from app.data.normalizers import eligible_symbols, normalize_kline, orderbook_imbalance
from app.database.models import Candle, MarketSnapshot, Symbol
from app.database.session import SessionLocal

log = logging.getLogger(__name__)

class MarketDataCollector:
    def __init__(self, settings: Settings, client: BinanceUSDMClient):
        self.settings, self.client = settings, client
        self._symbols: list[dict] = []
        self._stop = asyncio.Event()
        self._orderbook_cursor = 0

    @property
    def symbols(self):
        return [item["symbol"] for item in self._symbols]

    async def refresh_universe(self):
        exchange, tickers = await asyncio.gather(self.client.exchange_info(), self.client.ticker_24h())
        self._symbols = eligible_symbols(exchange, tickers, self.settings.min_quote_volume_usdt)
        async with SessionLocal() as session:
            await session.execute(update(Symbol).values(eligible=False))
            for item in self._symbols:
                await session.merge(Symbol(**item, eligible=True, updated_at=datetime.now(timezone.utc)))
            await session.commit()
        log.info("Eligible USDT perpetuals: %d", len(self._symbols))
        return self._symbols

    async def bootstrap_candles(self):
        if not self._symbols:
            return
        semaphore = asyncio.Semaphore(self.settings.max_concurrent_requests)
        async def fetch_one(symbol, timeframe):
            async with semaphore:
                try:
                    rows = await self.client.klines(symbol, timeframe, self.settings.candle_limit)
                    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
                    closed = [normalize_kline(symbol, timeframe, row, now_ms) for row in rows]
                    async with SessionLocal() as session:
                        for candle in closed:
                            if candle["is_closed"]:
                                await session.merge(Candle(**candle))
                        await session.commit()
                except Exception:
                    log.exception("Candle bootstrap failed: %s %s", symbol, timeframe)
        await asyncio.gather(*(fetch_one(s, tf) for s in self.symbols for tf in self.settings.timeframes))

    async def save_kline_event(self, event):
        k = event.get("k", {})
        if not k.get("x"):
            return
        candle = {"symbol": event.get("s"), "interval": k.get("i"), "open_time": int(k.get("t")),
            "close_time": int(k.get("T")), "open": float(k.get("o")), "high": float(k.get("h")),
            "low": float(k.get("l")), "close": float(k.get("c")), "volume": float(k.get("v")),
            "quote_volume": float(k.get("q")), "trades": int(k.get("n")),
            "taker_buy_base_volume": float(k.get("V")), "taker_buy_quote_volume": float(k.get("Q")),
            "is_closed": True}
        async with SessionLocal() as session:
            await session.merge(Candle(**candle))
            await session.commit()

    async def refresh_derivatives(self):
        if not self._symbols:
            return
        try:
            premium_rows = await self.client.premium_index()
            premium = {row["symbol"]: row for row in premium_rows}
        except Exception:
            log.exception("Could not refresh premium index")
            premium = {}
        semaphore = asyncio.Semaphore(self.settings.max_concurrent_requests)
        async def fetch_symbol(symbol):
            async with semaphore:
                results = await asyncio.gather(self.client.open_interest(symbol),
                    self.client.open_interest_history(symbol, "5m", 30),
                    self.client.global_long_short_ratio(symbol, "5m", 30),
                    self.client.taker_long_short_ratio(symbol, "5m", 30), return_exceptions=True)
                oi, oi_hist, ls, taker = results
                p = premium.get(symbol, {})
                def valid(value):
                    return value if not isinstance(value, Exception) else None
                oi, oi_hist, ls, taker = map(valid, (oi, oi_hist, ls, taker))
                snapshot = MarketSnapshot(symbol=symbol,
                    funding_rate=float(p["lastFundingRate"]) if p.get("lastFundingRate") is not None else None,
                    next_funding_time=int(p["nextFundingTime"]) if p.get("nextFundingTime") else None,
                    open_interest=float(oi["openInterest"]) if oi and oi.get("openInterest") else None,
                    open_interest_value=float(oi_hist[-1]["sumOpenInterestValue"]) if oi_hist else None,
                    open_interest_history=oi_hist, global_long_short_ratio=ls, taker_buy_sell_ratio=taker)
                async with SessionLocal() as session:
                    session.add(snapshot)
                    await session.commit()
        await asyncio.gather(*(fetch_symbol(s) for s in self.symbols))

    async def refresh_orderbooks(self):
        symbols = self.symbols
        if not symbols:
            return
        count = min(self.settings.orderbook_symbols_per_cycle, len(symbols))
        start = self._orderbook_cursor % len(symbols)
        chosen = (symbols + symbols)[start:start + count]
        self._orderbook_cursor = (start + count) % len(symbols)
        semaphore = asyncio.Semaphore(self.settings.max_concurrent_requests)
        async def fetch_symbol(symbol):
            async with semaphore:
                try:
                    book = await self.client.order_book(symbol, self.settings.orderbook_depth_limit)
                    async with SessionLocal() as session:
                        session.add(MarketSnapshot(symbol=symbol, orderbook=orderbook_imbalance(book)))
                        await session.commit()
                except Exception:
                    log.exception("Order book refresh failed: %s", symbol)
        await asyncio.gather(*(fetch_symbol(s) for s in chosen))

    async def run(self):
        await self.refresh_universe()
        await self.bootstrap_candles()
        tasks = [asyncio.create_task(self._periodic(self.refresh_universe, 300)),
            asyncio.create_task(self._periodic(self.refresh_derivatives, self.settings.derivative_refresh_seconds)),
            asyncio.create_task(self._periodic(self.refresh_orderbooks, self.settings.orderbook_refresh_seconds)),
            asyncio.create_task(self._consume_klines())]
        try:
            await self._stop.wait()
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _periodic(self, fn, interval):
        while not self._stop.is_set():
            try:
                await fn()
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("Periodic collector task failed: %s", fn.__name__)
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=interval)
            except asyncio.TimeoutError:
                pass

    async def _consume_klines(self):
        active_symbols = []
        stream_task = None
        queue = asyncio.Queue(maxsize=20000)
        async def consume(symbols):
            async for event in BinanceKlineStream(self.settings).events(symbols):
                await queue.put(event)
        try:
            while not self._stop.is_set():
                current_symbols = self.symbols
                if not current_symbols:
                    await asyncio.sleep(5)
                    continue
                if current_symbols != active_symbols:
                    if stream_task:
                        stream_task.cancel()
                        await asyncio.gather(stream_task, return_exceptions=True)
                    active_symbols = current_symbols
                    stream_task = asyncio.create_task(consume(active_symbols))
                    log.info("Kline subscriptions refreshed for %d symbols", len(active_symbols))
                try:
                    event = await asyncio.wait_for(queue.get(), timeout=10)
                    await self.save_kline_event(event)
                except asyncio.TimeoutError:
                    if stream_task and stream_task.done():
                        await stream_task
                        stream_task = None
                        active_symbols = []
        finally:
            if stream_task:
                stream_task.cancel()
                await asyncio.gather(stream_task, return_exceptions=True)
