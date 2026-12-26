from __future__ import annotations
import asyncio
import json
import logging
from collections.abc import AsyncIterator
from urllib.parse import urlencode
import websockets
from websockets.exceptions import ConnectionClosed
from app.config import Settings

log = logging.getLogger(__name__)

def stream_names(symbols: list[str], timeframes: list[str]) -> list[str]:
    return [f"{symbol.lower()}@kline_{tf}" for symbol in symbols for tf in timeframes]

class BinanceKlineStream:
    """Sharded combined kline streams; reconnects with bounded exponential backoff."""
    def __init__(self, settings: Settings):
        self.settings = settings

    async def events(self, symbols: list[str]) -> AsyncIterator[dict]:
        names = stream_names(symbols, self.settings.timeframes)
        shard_size = max(1, self.settings.websocket_symbols_per_connection * len(self.settings.timeframes))
        shards = [names[i:i + shard_size] for i in range(0, len(names), shard_size)]
        queue: asyncio.Queue = asyncio.Queue(maxsize=20000)

        async def consume(streams: list[str]):
            backoff = 1
            while True:
                try:
                    query = urlencode({"streams": "/".join(streams)})
                    async with websockets.connect(f"{self.settings.binance_ws_url}?{query}",
                        ping_interval=20, ping_timeout=20, close_timeout=5, max_queue=2048) as ws:
                        log.info("Connected Binance kline stream (%d streams)", len(streams))
                        backoff = 1
                        async for raw in ws:
                            message = json.loads(raw)
                            data = message.get("data", message)
                            if data.get("e") == "kline":
                                await queue.put(data)
                except asyncio.CancelledError:
                    raise
                except (OSError, ConnectionClosed, asyncio.TimeoutError, ValueError) as exc:
                    log.warning("Kline WebSocket disconnected: %s; retrying in %ss", exc, backoff)
                    await asyncio.sleep(backoff)
                    backoff = min(backoff * 2, 60)

        tasks = [asyncio.create_task(consume(shard)) for shard in shards]
        try:
            while True:
                yield await queue.get()
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
