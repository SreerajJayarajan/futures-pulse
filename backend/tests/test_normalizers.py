from app.data.normalizers import eligible_symbols, normalize_kline, orderbook_imbalance

def test_eligible_symbols_filters_usdt_perpetuals_and_volume():
    info = {"symbols": [
        {"symbol":"BTCUSDT","status":"TRADING","contractType":"PERPETUAL","quoteAsset":"USDT","marginAsset":"USDT","baseAsset":"BTC"},
        {"symbol":"ETHUSDT","status":"TRADING","contractType":"PERPETUAL","quoteAsset":"USDT","marginAsset":"USDT","baseAsset":"ETH"},
        {"symbol":"BTCUSD_240628","status":"TRADING","contractType":"CURRENT_QUARTER","quoteAsset":"USD","marginAsset":"BTC","baseAsset":"BTC"}]}
    tickers = [{"symbol":"BTCUSDT","quoteVolume":"100000000","lastPrice":"65000","priceChangePercent":"2.5"},
        {"symbol":"ETHUSDT","quoteVolume":"100","lastPrice":"3000","priceChangePercent":"-1"}]
    result = eligible_symbols(info, tickers, 1_000_000)
    assert [x["symbol"] for x in result] == ["BTCUSDT"]

def test_normalize_kline_marks_only_fully_closed_candle():
    row = [0,"1","2","0.5","1.5","10",999,"15",3,"4","6","0"]
    assert normalize_kline("BTCUSDT","15m",row,now_ms=1000)["is_closed"] is True
    assert normalize_kline("BTCUSDT","15m",row,now_ms=999)["is_closed"] is False

def test_orderbook_imbalance():
    result = orderbook_imbalance({"bids":[["100","6"]],"asks":[["101","4"]]}, levels=5)
    assert result["imbalance"] == 0.2

def test_yaml_config_is_loaded():
    from app.config import get_settings
    settings = get_settings()
    assert settings.min_quote_volume_usdt == 10_000_000
    assert settings.candle_limit == 300
    assert settings.timeframes == ["15m", "1h", "4h", "1d"]
