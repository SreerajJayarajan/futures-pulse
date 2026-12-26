from datetime import datetime, timezone
from sqlalchemy import BigInteger, DateTime, Float, Integer, String, Boolean, JSON, Index
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

def utcnow():
    return datetime.now(timezone.utc)

class Base(DeclarativeBase):
    pass

class Symbol(Base):
    __tablename__ = "symbols"
    symbol: Mapped[str] = mapped_column(String(32), primary_key=True)
    base_asset: Mapped[str] = mapped_column(String(32))
    quote_asset: Mapped[str] = mapped_column(String(16))
    quote_volume_24h: Mapped[float] = mapped_column(Float)
    last_price: Mapped[float] = mapped_column(Float)
    price_change_percent_24h: Mapped[float] = mapped_column(Float)
    eligible: Mapped[bool] = mapped_column(Boolean, default=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)

class Candle(Base):
    __tablename__ = "candles"
    symbol: Mapped[str] = mapped_column(String(32), primary_key=True)
    interval: Mapped[str] = mapped_column(String(8), primary_key=True)
    open_time: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    close_time: Mapped[int] = mapped_column(BigInteger)
    open: Mapped[float] = mapped_column(Float)
    high: Mapped[float] = mapped_column(Float)
    low: Mapped[float] = mapped_column(Float)
    close: Mapped[float] = mapped_column(Float)
    volume: Mapped[float] = mapped_column(Float)
    quote_volume: Mapped[float] = mapped_column(Float)
    trades: Mapped[int] = mapped_column(Integer)
    taker_buy_base_volume: Mapped[float] = mapped_column(Float)
    taker_buy_quote_volume: Mapped[float] = mapped_column(Float)
    is_closed: Mapped[bool] = mapped_column(Boolean, default=True)
    __table_args__ = (Index("ix_candles_symbol_interval_close", "symbol", "interval", "close_time"),)

class MarketSnapshot(Base):
    __tablename__ = "market_snapshots"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    symbol: Mapped[str] = mapped_column(String(32), index=True)
    captured_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, index=True)
    funding_rate: Mapped[float | None] = mapped_column(Float, nullable=True)
    next_funding_time: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    open_interest: Mapped[float | None] = mapped_column(Float, nullable=True)
    open_interest_value: Mapped[float | None] = mapped_column(Float, nullable=True)
    open_interest_history: Mapped[list | None] = mapped_column(JSON, nullable=True)
    global_long_short_ratio: Mapped[list | None] = mapped_column(JSON, nullable=True)
    taker_buy_sell_ratio: Mapped[list | None] = mapped_column(JSON, nullable=True)
    orderbook: Mapped[dict | None] = mapped_column(JSON, nullable=True)

class DataEvent(Base):
    __tablename__ = "data_events"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    event_type: Mapped[str] = mapped_column(String(64), index=True)
    symbol: Mapped[str | None] = mapped_column(String(32), nullable=True, index=True)
    payload: Mapped[dict] = mapped_column(JSON)
    captured_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, index=True)
