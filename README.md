# FuturesPulse Scanner

Read-only Binance USDⓈ-M Futures market scanner. Stage 1 implements market-data ingestion and persistence. It contains no order placement, order modification, or account-trading functionality.

## Stage 1 features

- Discovers trading USDT-margined perpetual contracts and filters by 24-hour quote volume.
- Retrieves closed 15m, 1h, 4h and 1d candles; ignores still-forming candles.
- Streams kline updates over Binance combined WebSocket streams and persists only final candle events.
- Collects funding rate, current open interest, historical open-interest statistics, global long/short account ratio, taker buy/sell ratio, and order-book imbalance snapshots.
- Persists symbols, candles and market snapshots in PostgreSQL (SQLite is supported for local development and tests).
- Exposes read-only REST endpoints for health, universe, candles, snapshots and ingestion statistics.
- Uses public Binance endpoints; no API key is required.

## Local setup (Mac / Linux)

Python 3.11+ is recommended.

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r backend/requirements.txt
cp .env.example .env
```

Start PostgreSQL:

```bash
docker compose up -d postgres
```

Set a strong `POSTGRES_PASSWORD` in your shell or `.env`. The default example password is for local development only. Set `DATABASE_URL` to match it. For a quick local smoke test without PostgreSQL, set:

```dotenv
DATABASE_URL=sqlite+aiosqlite:///./futurespulse.db
```

Run the API and collector from the repository root:

```bash
uvicorn app.main:app --app-dir backend --reload --host 127.0.0.1 --port 8000
```

Open `http://127.0.0.1:8000/docs` or check `http://127.0.0.1:8000/health`.

## API endpoints

- `GET /health`
- `GET /api/v1/market/universe?limit=100`
- `GET /api/v1/market/candles/BTCUSDT?interval=15m&limit=200`
- `GET /api/v1/market/snapshots/BTCUSDT?limit=20`
- `GET /api/v1/market/stats`

## Configuration

Environment variables override defaults in `backend/app/config.py`. The minimum 24-hour quote volume defaults to 10,000,000 USDT. Order books are sampled in rotating batches of 25 eligible symbols every 30 seconds, so the full eligible universe is covered over successive cycles rather than issuing deep-book requests for every symbol simultaneously.

## Data coverage and limitations

- Current open interest is available per symbol; historical open-interest statistics are limited to the latest month and up to 500 records per request.
- Global long/short account ratio and taker buy/sell ratio endpoints expose rolling 30-day history, with up to 500 records per request. The service captures fresh observations for longer-running future analysis.
- The official Futures Data endpoints have their own request-count limits (1,000 requests per 5 minutes for these endpoints); do not treat their zero IP-weight value as unlimited capacity.
- Order-book snapshots are not a historical archive supplied by the exchange. This service stores snapshots only from the time it is running; snapshots are collected in rotating batches.
- Binance WebSocket connections are time-limited and may disconnect; the collector reconnects with exponential backoff and refreshes subscriptions when the eligible universe changes.
- Binance rate limits vary by endpoint and can change. The client paces requests by endpoint weight using a conservative configurable local budget and records `X-MBX-USED-WEIGHT-1M`. This budget is not a claim about Binance's published limit.
- Funding is sourced from the all-symbol premium-index endpoint. Derivatives statistics are refreshed per eligible symbol; incomplete endpoint responses are stored as null rather than fabricated.
- REST candle bootstrap may take time for a large eligible universe. The collector requests a bounded recent history (default 300 bars per timeframe) and persists only candles whose close time has passed.

## Safety boundary

This is an analytics and alerting application. The Stage 1 Binance client exposes public market-data methods only. Do not add order endpoints or enable trading permissions in any API key.
