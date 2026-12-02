"""Portfolio returns require usable closing prices for the positions being valued."""
import pandas as pd
import pytest
from streamlit.testing.v1 import AppTest

import portfolio_store as ps
import portfolio_view as pv


DAYS = pd.bdate_range('2026-11-17', periods=7)


def trade(ticker, day=DAYS[0], action='buy', market='us'):
    return dict(ticker=ticker, date=day.date().isoformat(), action=action,
                market=market, shares=1, price=100)


def flat(days=DAYS):
    return pd.Series(100., index=days)


@pytest.mark.parametrize('unavailable', [
    None, pd.Series(dtype=float),
    pd.Series([0., -5., float('nan'), float('inf')], index=DAYS[:4]),
])
def test_missing_history_cannot_drop_a_trade_even_if_already_sold(unavailable):
    trades = [trade('AAA'), trade('BBB'), trade('BBB', DAYS[-1], 'sell')]
    nav = ps.build_nav_series(trades, {'AAA': flat(), 'BBB': unavailable}, 'us')
    assert nav.empty
    assert nav.attrs['missing_prices'] == {'BBB': DAYS[0].date()}


@pytest.mark.parametrize('available, gap', [(DAYS[1:], DAYS[0]), (DAYS[:-1], DAYS[-1])])
def test_open_position_must_have_history_covering_the_valuation_period(available, gap):
    nav = ps.build_nav_series([trade('AAA'), trade('BBB')], {'AAA': flat(), 'BBB': flat(available)}, 'us')
    assert nav.empty
    assert nav.attrs['missing_prices'] == {'BBB': gap.date()}


def test_interior_gap_can_use_previous_close_only_without_a_trade():
    prices = flat().drop(DAYS[2])
    prices.loc[DAYS[3]:] = 125.
    history = {'AAA': flat(), 'BBB': prices}
    trades = [trade('AAA'), trade('BBB')]
    nav = ps.build_nav_series(trades, history, 'us')
    assert nav.loc[DAYS[2], 'mv'] == 200
    assert nav.attrs['carried_price_days'] == 1
    assert nav.iloc[-1]['nav'] == pytest.approx(1.125)
    blocked = ps.build_nav_series(trades + [trade('AAA', DAYS[2])], history, 'us')
    assert blocked.empty
    assert blocked.attrs['missing_prices'] == {'BBB': DAYS[2].date()}


def test_unheld_days_and_trades_beyond_last_close_do_not_need_a_price():
    trades = [trade('AAA'), trade('BBB', DAYS[2]), trade('BBB', DAYS[4], 'sell'),
              trade('LATER', DAYS[-1] + pd.Timedelta(days=1))]
    history = {'AAA': flat(), 'BBB': flat(DAYS[2:4])}
    nav = ps.build_nav_series(trades, history, 'us')
    assert nav.index.equals(DAYS)
    assert nav['mv'].tolist() == [100., 100., 200., 200., 100., 100., 100.]
    assert (nav['nav'] == 1).all()


def test_first_trade_cannot_be_shifted_across_uncovered_history():
    nav = ps.build_nav_series([trade('AAA')], {'AAA': flat(DAYS[2:])}, 'us')
    assert nav.empty
    assert nav.attrs['missing_prices'] == {'AAA': DAYS[0].date()}
    # A date known to fall between observed sessions still maps to the next session.
    saturday = pd.Timestamp('2026-11-21')
    monday = pd.Timestamp('2026-11-23')
    prices = flat(DAYS[DAYS >= monday])
    nav = ps.build_nav_series([trade('AAA', saturday)], {'AAA': prices}, 'us', market_dates=DAYS)
    assert nav.index[0] == monday
    assert nav.iloc[0]['mv'] == 100


def test_ambiguous_closes_and_timezones_use_the_exchange_local_date():
    asia = DAYS.tz_localize('Asia/Taipei')  # midnight UTC would be the previous date
    prices = flat(asia)
    nav = ps.build_nav_series([trade('2330', market='tw')], {'2330': prices}, 'tw', market_dates=asia)
    assert nav.index.equals(DAYS)
    duplicate = pd.concat([prices, pd.Series([200.], index=asia[:1])])
    nav = ps.build_nav_series([trade('2330', market='tw')], {'2330': duplicate}, 'tw')
    assert nav.empty and nav.attrs['missing_prices'] == {'2330': DAYS[0].date()}


def test_performance_warns_per_market_and_recovers_when_a_price_is_restored(monkeypatch):
    history = {'AAA': pd.Series([100.] * 6 + [200.], index=DAYS),
               '2330': pd.Series([100.] * 6 + [110.], index=DAYS)}
    monkeypatch.setattr(pv, '_load_history', lambda tickers: history)
    app = AppTest.from_string("from portfolio_view import _render_performance\n"
                              "import streamlit as st\n_render_performance(st.session_state['trades'])")
    app.session_state['trades'] = [trade('AAA'), trade('BBB'), trade('2330', market='tw')]
    app.run()
    assert not app.exception
    assert [m.value for m in app.metric if m.label == '總報酬'] == ['+10.00%']
    assert any('美股' in w.value and 'BBB' in w.value and '2026-11-17' in w.value for w in app.warning)
    history['BBB'] = flat()
    history['^GSPC'] = flat(DAYS[1:])
    app.run()
    assert not app.exception and not app.warning
    assert [m.value for m in app.metric if m.label == '總報酬'] == ['+10.00%', '+50.00%']
    assert any('S&P 500 缺少' in c.value for c in app.caption)
