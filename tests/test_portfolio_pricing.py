from datetime import date, datetime
from zoneinfo import ZoneInfo

import pandas as pd
import pytest

import portfolio_pricing as pp

# 合成 currentTradingPeriod：pre[0,1000) / regular[1000,2000) / post[2000,3000)
_CTP = {
    'pre': {'start': 0, 'end': 1000},
    'regular': {'start': 1000, 'end': 2000},
    'post': {'start': 2000, 'end': 3000},
}


def _chart(**meta_over):
    """常規盤價 100、前收 95、pre/regular/post 三根 K 棒 98/100.4/103。"""
    meta = {
        'regularMarketPrice': 100.0,
        'regularMarketTime': 1900,
        'previousClose': 95.0,
        'chartPreviousClose': 94.0,
        'currency': 'USD',
        'currentTradingPeriod': _CTP,
    }
    meta.update(meta_over)
    return {
        'meta': meta,
        'timestamp': [500, 1500, 2500],
        'indicators': {'quote': [{'close': [98.0, 100.4, 103.0]}]},
    }


# ---- _classify_period ------------------------------------------------

@pytest.mark.parametrize('now,expect', [
    (500, 'PRE'), (1500, 'REGULAR'), (2500, 'POST'),
    (3500, 'CLOSED'), (0, 'PRE'), (2000, 'POST'),
])
def test_classify_period(now, expect):
    assert pp._classify_period(now, _CTP) == expect


def test_classify_period_no_ctp():
    assert pp._classify_period(1500, None) is None


# ---- _pick_us_price --------------------------------------------------

def test_pick_regular_uses_regular_market_price():
    """常規盤取 meta.regularMarketPrice（秒級新鮮），不取可能落後 1 分的 K 棒。"""
    q = pp._pick_us_price(_chart(), now_epoch=1500)
    assert q['price'] == pytest.approx(100.0)
    assert q['market_state'] == 'REGULAR'
    assert q['asof'] == 1900
    assert q['prev_close'] == pytest.approx(95.0)


def test_pick_premarket_uses_last_bar():
    """盤前取最後一根 <= now 的非空 K 棒（此時 now=500 只有 pre 棒）。"""
    q = pp._pick_us_price(_chart(), now_epoch=500)
    assert q['price'] == pytest.approx(98.0)
    assert q['market_state'] == 'PRE'
    assert q['asof'] == 500
    assert q['prev_close'] == pytest.approx(95.0)


def test_pick_postmarket_uses_last_bar():
    q = pp._pick_us_price(_chart(), now_epoch=2500)
    assert q['price'] == pytest.approx(103.0)
    assert q['market_state'] == 'POST'
    assert q['asof'] == 2500


def test_pick_closed_uses_regular_market_price():
    q = pp._pick_us_price(_chart(), now_epoch=3500)
    assert q['price'] == pytest.approx(100.0)
    assert q['market_state'] == 'CLOSED'


def test_pick_no_ctp_falls_back_to_regular_price():
    chart = _chart()
    chart['meta'].pop('currentTradingPeriod')
    q = pp._pick_us_price(chart, now_epoch=1500)
    assert q['price'] == pytest.approx(100.0)
    assert q['market_state'] is None


def test_pick_premarket_no_bars_falls_back_to_regular():
    """盤前尚無成交（K 棒全空）-> 退回常規盤價。"""
    chart = _chart()
    chart['indicators']['quote'][0]['close'] = [None, None, None]
    q = pp._pick_us_price(chart, now_epoch=500)
    assert q['price'] == pytest.approx(100.0)
    assert q['market_state'] == 'PRE'


def test_prev_close_fallback_order():
    """previousClose 缺 -> 用 chartPreviousClose（range=1d 兩者皆為昨收）。"""
    chart = _chart()
    chart['meta'].pop('previousClose')
    q = pp._pick_us_price(chart, now_epoch=1500)
    assert q['prev_close'] == pytest.approx(94.0)


# ---- get_us_quotes (integration) -------------------------------------

def test_get_us_quotes_regular(monkeypatch):
    monkeypatch.setattr(pp, '_yahoo_chart_result', lambda _sym: _chart())
    monkeypatch.setattr(pp, '_now_epoch', lambda: 1500)
    q = pp.get_us_quotes(['AAPL'])['AAPL']
    assert q['price'] == pytest.approx(100.0)
    assert q['prev_close'] == pytest.approx(95.0)
    assert q['change_pct'] == pytest.approx((100.0 - 95.0) / 95.0)
    assert q['source'] == 'yahoo'
    assert q['market_state'] == 'REGULAR'


def test_get_us_quotes_postmarket(monkeypatch):
    monkeypatch.setattr(pp, '_yahoo_chart_result', lambda _sym: _chart())
    monkeypatch.setattr(pp, '_now_epoch', lambda: 2500)
    q = pp.get_us_quotes(['AAPL'])['AAPL']
    assert q['price'] == pytest.approx(103.0)
    # 前收仍是昨收 -> 當日漲跌含盤後
    assert q['change_pct'] == pytest.approx((103.0 - 95.0) / 95.0)
    assert q['market_state'] == 'POST'


def test_get_us_quotes_skips_when_no_meta(monkeypatch):
    monkeypatch.setattr(pp, '_yahoo_chart_result', lambda _sym: None)
    monkeypatch.setattr(pp, '_now_epoch', lambda: 1500)
    assert pp.get_us_quotes(['AAPL']) == {}


def _ny_epoch(iso):
    return datetime.fromisoformat(iso).replace(tzinfo=ZoneInfo('America/New_York')).timestamp()


def _bars(dates, closes):
    return pd.DataFrame({'Open': closes, 'High': closes, 'Low': closes, 'Close': closes,
                         'Volume': 100}, index=pd.to_datetime(dates))


@pytest.fixture()
def us_cache(tmp_path, monkeypatch):
    import cache_manager
    import technical_analysis as ta
    import tw_calendar

    monkeypatch.setattr(cache_manager, 'CACHE_DIR', str(tmp_path))
    monkeypatch.setattr(cache_manager.CacheManager, '_is_tw_trading_hours', staticmethod(lambda: False))
    monkeypatch.setattr(tw_calendar, 'expected_tw_data_date', lambda *a: date(2024, 7, 3))
    monkeypatch.setattr(pp, '_now_epoch', lambda: _ny_epoch('2024-07-03 04:00'))
    monkeypatch.setattr(ta, 'yf_history', lambda *a, **kw: pytest.fail('unexpected Yahoo request'))
    return tmp_path / 'AAPL_price.csv'


def test_portfolio_uses_last_us_close_and_reuses_same_history(us_cache, monkeypatch):
    import portfolio_view as pv

    _bars(['2024-06-28', '2024-07-01', '2024-07-02'], [90, 95, 100]).to_csv(us_cache)
    monkeypatch.setattr(pv.st, 'session_state', {})
    monkeypatch.setattr(pp, 'get_price_history', lambda *a: pytest.fail('duplicate daily history load'))
    quotes, _ = pv._load_prices(['AAPL'], live=False, force=False)
    assert quotes['AAPL'] == {'price': 100, 'prev_close': 95, 'change_pct': pytest.approx(5 / 95),
                              'currency': 'USD', 'source': 'eod', 'market_state': 'CLOSED',
                              'name': 'AAPL', 'asof': '2024-07-02'}
    closes = pv._load_history(['AAPL'])['AAPL']
    assert list(closes) == [90, 95, 100]


@pytest.mark.parametrize('disk', ['missing', 'old', 'invalid_ohlcv'])
def test_inadequate_cache_still_loads_price(us_cache, monkeypatch, disk):
    import technical_analysis as ta
    import tw_calendar

    fresh = _bars(['2024-07-01', '2024-07-02'], [90, 95])
    if disk == 'old':
        fresh.iloc[:1].to_csv(us_cache)
        # The common cache marks this a hit even though the US session is missing.
        monkeypatch.setattr(tw_calendar, 'expected_tw_data_date', lambda *a: date(2024, 7, 1))
    elif disk == 'invalid_ohlcv':
        fresh.assign(Volume=[100, float('nan')]).to_csv(us_cache)
    requests = []

    def load(ticker, **kwargs):
        requests.append(ticker)
        return fresh

    monkeypatch.setattr(ta, 'yf_history', load)
    q = pp.get_current_prices(['AAPL'])['AAPL']
    assert requests == ['AAPL']
    assert (q['asof'], q['price'], q['prev_close']) == ('2024-07-02', 95, 90)


def test_halted_symbol_keeps_its_actual_date(us_cache, monkeypatch):
    import technical_analysis as ta

    _bars(['2024-06-27', '2024-06-28'], [85, 90]).to_csv(us_cache)
    monkeypatch.setattr(ta, 'yf_history', lambda *a, **kw: pd.DataFrame())
    q = pp.get_current_prices(['AAPL'])['AAPL']
    assert (q['asof'], q['price']) == ('2024-06-28', 90)


def test_future_cached_bar_does_not_reach_eod_or_history(us_cache):
    _bars(['2024-07-01', '2024-07-02', '2024-07-03'], [91, 95, 105]).to_csv(us_cache)
    before = us_cache.read_bytes()
    history = {}
    q = pp.get_current_prices(['AAPL'], history_out=history)['AAPL']
    assert (q['asof'], q['price'], q['prev_close']) == ('2024-07-02', 95, 91)
    assert list(history['AAPL']) == [91, 95]
    assert us_cache.read_bytes() == before


def test_manual_live_refresh_still_fetches_only_when_requested(us_cache, monkeypatch):
    import portfolio_view as pv

    _bars(['2024-07-01', '2024-07-02'], [90, 95]).to_csv(us_cache)
    prices = iter((101, 102))
    monkeypatch.setattr(pv.st, 'session_state', {})
    monkeypatch.setattr(pp, '_yahoo_chart_result', lambda _: _chart(regularMarketPrice=next(prices)))
    assert pv._load_prices(['AAPL'], live=False, force=False)[0]['AAPL']['price'] == 95
    assert pv._load_prices(['AAPL'], live=True, force=True)[0]['AAPL']['price'] == 101
    assert pv._load_prices(['AAPL'], live=True, force=False)[0]['AAPL']['price'] == 101
    assert pv._load_prices(['AAPL'], live=True, force=True)[0]['AAPL']['price'] == 102


@pytest.mark.parametrize('now,expected', [
    ('2024-07-01 04:00', date(2024, 6, 28)),  # Monday pre-market, daylight saving
    ('2024-07-03 13:20', None),               # NYSE early close: let the provider decide
    ('2024-07-03 16:14', None),
    ('2024-07-03 16:15', date(2024, 7, 3)),
    ('2024-11-30 13:00', date(2024, 11, 29)),  # Saturday, standard time
])
def test_us_close_upper_bound(now, expected):
    assert pp._latest_possible_close('us', _ny_epoch(now)) == expected


@pytest.mark.parametrize('fetched,now,asof,reuse', [
    ('2024-07-02 18:00', '2024-07-03 04:00', '2024-07-02', True),
    ('2024-07-03 09:29', '2024-07-03 09:30', '2024-07-02', False),
    ('2024-07-03 16:14', '2024-07-03 16:15', '2024-07-03', False),
    ('2024-07-03 16:15', '2024-07-03 16:20', '2024-07-02', False),
])
def test_eod_session_reuse(monkeypatch, fetched, now, asof, reuse):
    monkeypatch.setattr(pp, '_now_epoch', lambda: _ny_epoch(now))
    assert pp.can_reuse_eod_prices({'AAPL': {'asof': asof}}, _ny_epoch(fetched)) is reuse


def test_weekend_hours_do_not_extend_non_equity_cache(monkeypatch):
    monkeypatch.setattr(pp, '_now_epoch', lambda: _ny_epoch('2024-06-29 12:00'))
    assert not pp.can_reuse_eod_prices({'BTC-USD': {'asof': '2024-06-28'}},
                                      _ny_epoch('2024-06-28 21:00'))


def test_price_batch_crossing_settlement_reloads_on_next_render(monkeypatch):
    import portfolio_view as pv

    now = _ny_epoch('2024-07-03 16:14:59')
    prices = iter((100, 105))

    class Clock:
        @staticmethod
        def now():
            return datetime.fromtimestamp(now)

    def fetch(tickers, **kwargs):
        nonlocal now
        now = _ny_epoch('2024-07-03 16:15:01')
        return {'AAPL': {'price': next(prices), 'asof': '2024-07-03'}}

    monkeypatch.setattr(pv.st, 'session_state', {})
    monkeypatch.setattr(pv, 'datetime', Clock)
    monkeypatch.setattr(pp, '_now_epoch', lambda: now)
    monkeypatch.setattr(pp, 'get_current_prices', fetch)
    assert pv._load_prices(['AAPL'], live=False, force=False)[0]['AAPL']['price'] == 100
    assert pv._load_prices(['AAPL'], live=False, force=False)[0]['AAPL']['price'] == 105
    assert pv._load_prices(['AAPL'], live=False, force=False)[0]['AAPL']['price'] == 105
