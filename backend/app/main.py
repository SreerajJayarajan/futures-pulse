import asyncio
import logging
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException
from sqlalchemy import func, select
from app.config import get_settings
from app.data.binance_rest import BinanceUSDMClient
from app.database.models import Base, Candle, MarketSnapshot, Symbol
from app.database.session import engine, SessionLocal
from app.services.collector import MarketDataCollector

settings = get_settings()
logging.basicConfig(level=settings.log_level.upper(), format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger(__name__)
collector = None
collector_task = None

@asynccontextmanager
async def lifespan(app: FastAPI):
    global collector, collector_task
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    client = BinanceUSDMClient(settings)
    collector = MarketDataCollector(settings, client)
    collector_task = asyncio.create_task(collector.run(), name="market-data-collector")
    yield
    if collector_task:
        collector_task.cancel()
        await asyncio.gather(collector_task, return_exceptions=True)
    await client.close()
    await engine.dispose()

app = FastAPI(title=settings.app_name, version="0.1.0", lifespan=lifespan)

@app.get("/health")
async def health():
    return {"status": "ok", "service": settings.app_name,
            "collector_running": bool(collector_task and not collector_task.done())}

@app.get("/api/v1/market/universe")
async def market_universe(limit: int = 500):
    async with SessionLocal() as session:
        rows = (await session.scalars(select(Symbol).where(Symbol.eligible.is_(True))
            .order_by(Symbol.quote_volume_24h.desc()).limit(min(limit, 1000)))).all()
        return [{"symbol": x.symbol, "base_asset": x.base_asset, "quote_volume_24h": x.quote_volume_24h,
            "last_price": x.last_price, "price_change_percent_24h": x.price_change_percent_24h} for x in rows]

@app.get("/api/v1/market/candles/{symbol}")
async def market_candles(symbol: str, interval: str = "15m", limit: int = 500):
    if interval not in settings.timeframes:
        raise HTTPException(400, detail={"error": "Unsupported interval", "allowed": settings.timeframes})
    async with SessionLocal() as session:
        rows = (await session.scalars(select(Candle).where(Candle.symbol == symbol.upper(),
            Candle.interval == interval, Candle.is_closed.is_(True)).order_by(Candle.open_time.desc())
            .limit(min(limit, 1500)))).all()
        return [{"open_time": x.open_time, "close_time": x.close_time, "open": x.open, "high": x.high,
            "low": x.low, "close": x.close, "volume": x.volume, "quote_volume": x.quote_volume,
            "taker_buy_base_volume": x.taker_buy_base_volume} for x in reversed(rows)]

@app.get("/api/v1/market/snapshots/{symbol}")
async def market_snapshots(symbol: str, limit: int = 20):
    async with SessionLocal() as session:
        rows = (await session.scalars(select(MarketSnapshot).where(MarketSnapshot.symbol == symbol.upper())
            .order_by(MarketSnapshot.captured_at.desc()).limit(min(limit, 100)))).all()
        return [{"captured_at": x.captured_at, "funding_rate": x.funding_rate,
            "next_funding_time": x.next_funding_time, "open_interest": x.open_interest,
            "open_interest_value": x.open_interest_value, "open_interest_history": x.open_interest_history,
            "global_long_short_ratio": x.global_long_short_ratio, "taker_buy_sell_ratio": x.taker_buy_sell_ratio,
            "orderbook": x.orderbook} for x in rows]

@app.get("/api/v1/market/stats")
async def market_stats():
    async with SessionLocal() as session:
        symbols = await session.scalar(select(func.count()).select_from(Symbol).where(Symbol.eligible.is_(True)))
        candles = await session.scalar(select(func.count()).select_from(Candle))
        snapshots = await session.scalar(select(func.count()).select_from(MarketSnapshot))
    return {"eligible_symbols": symbols or 0, "stored_candles": candles or 0, "market_snapshots": snapshots or 0,
        "timeframes": settings.timeframes, "min_quote_volume_usdt": settings.min_quote_volume_usdt}
