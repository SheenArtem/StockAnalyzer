"""日線只缺最後一日。備援必須對準同一市場的正常盤，不能污染歷史價。"""
from datetime import datetime
from zoneinfo import ZoneInfo

import pandas as pd
import pytest
from streamlit.testing.v1 import AppTest

import portfolio_pricing as pp
import portfolio_store as ps
import portfolio_view as pv


DAYS = pd.bdate_range(end='2026-12-17', periods=7)


def epoch(clock, zone='America/New_York'):
    return datetime.fromisoformat(clock).replace(tzinfo=ZoneInfo(zone)).timestamp()


def chart(ticker, value, **overrides):
    close = epoch('2026-12-17 16:00')
    meta = dict(symbol=ticker, currency='USD', exchangeTimezoneName='America/New_York',
                instrumentType='EQUITY', regularMarketPrice=value, regularMarketTime=close + 1,
                currentTradingPeriod={'regular': {'start': epoch('2026-12-17 09:30'), 'end': close},
                                      'post': {'start': close, 'end': epoch('2026-12-17 20:00')}})
    meta.update(overrides)
    return dict(meta=meta, timestamp=[close + 60], indicators={'quote': [{'close': [300.]}]})


def flat(days=DAYS):
    return pd.Series(100., index=days)


def buy(ticker):
    return dict(ticker=ticker, date=DAYS[0].date().isoformat(), action='buy',
                market='us', shares=1, price=100)


def test_incomplete_daily_bars_use_only_missing_regular_quotes_then_revert(monkeypatch):
    history = {'AAA': flat(), 'BBB': flat(DAYS[:-1]), 'CCC': flat(DAYS[:-1]),
               'DDD': flat(DAYS[:-1]), '^GSPC': flat()}
    originals = {t: s.copy() for t, s in history.items()}
    prices = {'BBB': 110., 'CCC': 120., 'DDD': 130.}
    calls = []

    def fetch(t):
        calls.append(t)
        return chart(t, prices[t], instrumentType='ETF' if t == 'DDD' else 'EQUITY')

    monkeypatch.setattr(pp, '_yahoo_chart_result', fetch)
    monkeypatch.setattr(pp, '_now_epoch', lambda: epoch('2026-12-17 18:00'))
    monkeypatch.setattr(pv, '_load_history', lambda tickers: history)
    # 概覽顯示盤後價，但同一份報價也有正常盤價，績效應複用後者。
    quotes = pp.get_us_quotes(['BBB'])
    assert quotes['BBB']['price'] == 300.
    monkeypatch.setattr(pp, '_now_epoch', lambda: epoch('2026-12-17 21:51'))
    app = AppTest.from_string("from portfolio_view import _render_performance\n"
                              "import streamlit as st\n_render_performance(st.session_state['trades'])")
    app.session_state['trades'] = [buy(t) for t in ('AAA', 'BBB', 'CCC', 'DDD')]
    app.session_state['_pf_price_cache'] = {'prices': quotes}
    app.run()
    assert not app.exception
    assert [m.value for m in app.metric if m.label == '總報酬'] == ['+15.00%']
    assert any(all(word in c.value for word in ['暫估', '2026-12-17', 'BBB', 'CCC', 'DDD'])
               for c in app.caption)
    assert sorted(calls) == ['BBB', 'CCC', 'DDD']
    for t, before in originals.items():
        pd.testing.assert_series_equal(before, history[t])
    history.update({t: flat() for t in prices})
    app.run()
    assert not app.exception and not app.warning
    assert [m.value for m in app.metric if m.label == '總報酬'] == ['+0.00%']
    assert not any('暫估' in c.value for c in app.caption)
    assert len(calls) == 3


@pytest.mark.parametrize('fields', [
    {'symbol': 'OTHER'}, {'currency': 'EUR'}, {'instrumentType': 'CRYPTOCURRENCY'},
    {'exchangeTimezoneName': 'Asia/Tokyo'}, {'regularMarketTime': None},
    {'regularMarketTime': epoch('2026-12-16 16:00')},
    {'regularMarketTime': epoch('2026-12-17 08:45')},
    {'regularMarketTime': epoch('2026-12-17 15:00')},
    {'regularMarketTime': epoch('2026-12-17 19:59')},
    {'regularMarketTime': epoch('2026-12-17 21:30')},
    {'regularMarketTime': epoch('2026-12-17 22:15')},
    {'regularMarketPrice': None}, {'regularMarketPrice': 0}, {'regularMarketPrice': -1},
    {'regularMarketPrice': float('nan')}, {'regularMarketPrice': float('inf')},
    {'currentTradingPeriod': {'regular': 'invalid'}},
])
def test_bad_live_price_does_not_release_partial_returns(monkeypatch, fields):
    monkeypatch.setattr(pp, '_now_epoch', lambda: epoch('2026-12-17 21:50'))
    monkeypatch.setattr(pp, '_yahoo_chart_result', lambda t: chart(t, 110, **fields))
    monkeypatch.setattr(pv.st, 'session_state', {})
    nav, used = pv._performance_nav([buy('AAA'), buy('BBB')],
                                    {'AAA': flat(), 'BBB': flat(DAYS[:-1])}, 'us', flat(), {}, None)
    assert nav.empty and not used
    assert nav.attrs['missing_prices'] == {'BBB': DAYS[-1].date()}


def test_too_old_and_unknown_split_do_not_request_live_data(monkeypatch):
    monkeypatch.setattr(pp, '_now_epoch', lambda: epoch('2026-12-17 22:00'))
    monkeypatch.setattr(ps, 'market_today', lambda market: DAYS[-1].date())
    monkeypatch.setattr(pp, '_yahoo_chart_result', lambda t: pytest.fail('unrelated quote request'))
    trades = [buy('AAA'), buy('BBB')]
    history = {'AAA': flat(), 'BBB': flat(DAYS[:-2])}
    nav, used = pv._performance_nav(trades, history, 'us', flat(), {}, None)
    assert nav.empty and not used and nav.attrs['missing_prices'] == {'BBB': DAYS[-2].date()}
    history['BBB'] = flat(DAYS[:-1])
    changes = {'BBB': {DAYS[-2].date(): 2.}}
    nav, used = pv._performance_nav(trades, history, 'us', flat(), changes, None)
    assert nav.empty and not used and nav.attrs['share_issue']


def test_one_unavailable_quote_blocks_market_and_can_retry(monkeypatch):
    monkeypatch.setattr(pp, '_now_epoch', lambda: epoch('2026-12-18 02:00'))
    monkeypatch.setattr(pv.st, 'session_state', {})
    trades = [buy('AAA'), buy('BBB'), buy('CCC')]
    history = {'AAA': flat(), 'BBB': flat(DAYS[:-1]), 'CCC': flat(DAYS[:-1])}
    calls = []

    def fetch(t):
        calls.append(t)
        if t == 'CCC' and calls.count('CCC') == 1:
            raise pp.requests.Timeout('offline')
        return chart(t, 115)

    monkeypatch.setattr(pp, '_yahoo_chart_result', fetch)
    nav, used = pv._performance_nav(trades, history, 'us', flat(), {}, None)
    assert nav.empty and not used
    assert nav.attrs['unavailable_quotes'] == ['CCC']
    nav, used = pv._performance_nav(trades, history, 'us', flat(), {}, None)
    assert used == ['BBB', 'CCC'] and nav.iloc[-1].nav == pytest.approx(1.10)
    assert calls == ['BBB', 'CCC', 'CCC']


def test_benchmark_confirms_last_session_when_all_held_histories_lag(monkeypatch):
    monkeypatch.setattr(pp, '_now_epoch', lambda: epoch('2026-12-17 22:00'))
    monkeypatch.setattr(pv.st, 'session_state', {})
    monkeypatch.setattr(pp, '_yahoo_chart_result', lambda t: chart(t, 120))
    holdings = ps.derive_holdings([buy('AAA')], as_of=DAYS[-1].date(), changes={})
    nav, used = pv._performance_nav([buy('AAA')], {'AAA': flat(DAYS[:-1])},
                                    'us', flat(), {}, holdings)
    assert used == ['AAA'] and nav.index[-1] == DAYS[-1]
    assert nav.iloc[-1].nav == pytest.approx(1.20)


@pytest.mark.parametrize('source,expected', [('z', 105.), ('pz', 105.), ('mid', None), ('prev_close', None)])
def test_tw_intraday_uses_only_actual_trades(monkeypatch, source, expected):
    monkeypatch.setattr(pp, '_now_epoch', lambda: epoch('2026-12-17 10:00', 'Asia/Taipei'))
    monkeypatch.setattr(pp.mis_twse_client, 'get_quotes', lambda ids: {
        '2330': dict(price=105., price_source=source, time='09:59:20', date='2026-12-17')})
    assert pp.performance_quotes(['2330'], 'tw', DAYS[-1].date(), {}).get('2330') == expected


def test_us_live_price_expires_during_the_session(monkeypatch):
    monkeypatch.setattr(pp, '_now_epoch', lambda: epoch('2026-12-17 10:00'))
    monkeypatch.setattr(pp, '_yahoo_chart_result',
                        lambda t: chart(t, 103., regularMarketTime=epoch('2026-12-17 09:59')))
    quotes = {}
    assert pp.performance_quotes(['AAA'], 'us', DAYS[-1].date(), quotes) == {'AAA': 103.}
    monkeypatch.setattr(pp, '_now_epoch', lambda: epoch('2026-12-17 10:06'))
    assert pp.performance_quotes(['AAA'], 'us', DAYS[-1].date(), quotes) == {}


def test_retry_reloads_only_affected_history_and_prefers_restored_close(monkeypatch):
    now = epoch('2026-12-17 21:55')

    class Clock:
        @staticmethod
        def now():
            return datetime.fromtimestamp(now)

    monkeypatch.setattr(pv, 'datetime', Clock)
    monkeypatch.setattr(pp, '_now_epoch', lambda: now)
    monkeypatch.setattr(pv.st, 'session_state', {'_pf_history': {'AAA': flat(), 'BBB': flat(DAYS[:-1])}})
    monkeypatch.setattr(pp, '_yahoo_chart_result', lambda t: chart(t, 115))
    fetched = []

    def daily(tickers):
        fetched.extend(tickers)
        return {'BBB': flat()}

    monkeypatch.setattr(pp, 'get_price_history', daily)
    for minutes, expected in [(0, ['BBB']), (1, ['BBB']), (5, [])]:
        now += minutes * 60
        history = pv._load_history(['AAA', 'BBB'])
        nav, used = pv._performance_nav([buy('AAA'), buy('BBB')], history, 'us', flat(), {}, None)
        assert used == expected
        assert nav.iloc[-1].nav == pytest.approx(1.075 if expected else 1.)
    assert fetched == ['BBB']


def test_overnight_does_not_advance_history_until_open_and_settlement(monkeypatch):
    calls = []
    monkeypatch.setattr(pv.st, 'session_state', {})
    monkeypatch.setattr(pp, '_now_epoch', lambda: now)

    def daily(tickers):
        calls.append(list(tickers))
        return {'AAA': flat()}

    monkeypatch.setattr(pp, 'get_price_history', daily)
    for instant, count in [('2026-12-17 16:15', 1), ('2026-12-17 21:01', 1),
                           ('2026-12-18 02:22', 1), ('2026-12-18 09:30', 2),
                           ('2026-12-18 16:14', 2), ('2026-12-18 16:15', 3)]:
        now = epoch(instant)
        pv._load_history(['AAA'])
        assert len(calls) == count


def test_first_day_without_bars_and_older_holding_missing_today(monkeypatch):
    monkeypatch.setattr(pp, '_now_epoch', lambda: epoch('2026-12-17 22:00'))
    monkeypatch.setattr(pp, '_yahoo_chart_result', lambda t: chart(t, 120))
    monkeypatch.setattr(pv.st, 'session_state', {})
    trades = [buy('AAA'), buy('BBB'), dict(buy('CCC'), date='2026-12-17')]
    holdings = ps.derive_holdings(trades, as_of=DAYS[-1].date(), changes={})
    history = {'AAA': flat(), 'BBB': flat(DAYS[:-1])}
    nav, used = pv._performance_nav(trades, history, 'us', flat(), {}, holdings)
    assert used == ['BBB', 'CCC']
    assert nav.iloc[-1].nav == pytest.approx(1.10)
    assert nav.iloc[-1].mv == 340


def test_early_close_uses_reported_regular_end(monkeypatch):
    end = epoch('2026-12-17 13:00')
    monkeypatch.setattr(pp, '_now_epoch', lambda: epoch('2026-12-17 19:00'))
    monkeypatch.setattr(pp, '_yahoo_chart_result',
                        lambda t: chart(t, 104., regularMarketTime=end + 1,
                                        currentTradingPeriod={'regular': {'end': end}}))
    assert pp.performance_quotes(['AAA'], 'us', DAYS[-1].date(), {}) == {'AAA': 104.}
