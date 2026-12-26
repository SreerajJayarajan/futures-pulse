from datetime import datetime, timezone

def eligible_symbols(exchange_info: dict, tickers: list[dict], min_quote_volume: float) -> list[dict]:
    ticker_by_symbol = {t.get("symbol"): t for t in tickers}
    result = []
    for item in exchange_info.get("symbols", []):
        ticker = ticker_by_symbol.get(item.get("symbol"), {})
        if (item.get("status") == "TRADING" and item.get("contractType") == "PERPETUAL"
                and item.get("quoteAsset") == "USDT" and item.get("marginAsset") == "USDT"):
            quote_volume = float(ticker.get("quoteVolume", 0) or 0)
            if quote_volume >= min_quote_volume:
                result.append({"symbol": item["symbol"], "base_asset": item.get("baseAsset"),
                    "quote_asset": item.get("quoteAsset"), "quote_volume_24h": quote_volume,
                    "last_price": float(ticker.get("lastPrice", 0) or 0),
                    "price_change_percent_24h": float(ticker.get("priceChangePercent", 0) or 0)})
    return sorted(result, key=lambda x: x["quote_volume_24h"], reverse=True)

def normalize_kline(symbol: str, interval: str, row: list, now_ms: int | None = None) -> dict:
    now_ms = now_ms or int(datetime.now(timezone.utc).timestamp() * 1000)
    close_time = int(row[6])
    return {"symbol": symbol, "interval": interval, "open_time": int(row[0]), "close_time": close_time,
        "open": float(row[1]), "high": float(row[2]), "low": float(row[3]), "close": float(row[4]),
        "volume": float(row[5]), "quote_volume": float(row[7]), "trades": int(row[8]),
        "taker_buy_base_volume": float(row[9]), "taker_buy_quote_volume": float(row[10]),
        "is_closed": close_time < now_ms}

def orderbook_imbalance(book: dict, levels: int = 20) -> dict:
    bids, asks = book.get("bids", [])[:levels], book.get("asks", [])[:levels]
    bid_qty = sum(float(level[1]) for level in bids)
    ask_qty = sum(float(level[1]) for level in asks)
    total = bid_qty + ask_qty
    return {"bid_quantity": bid_qty, "ask_quantity": ask_qty,
        "imbalance": (bid_qty - ask_qty) / total if total else 0.0,
        "snapshot_time": int(book.get("T") or book.get("E") or 0)}
