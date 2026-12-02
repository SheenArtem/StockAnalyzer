"""Holdings quantities, historical price units, session P&L, and durable ledger updates."""
from datetime import date, timedelta
from multiprocessing import get_context

import pandas as pd
import pytest

import market_scan_view
import portfolio_actions as actions
import portfolio_pricing as pricing
import portfolio_store as store
import portfolio_view as view


def trade(ticker, day, action, shares, price, **fees):
    return dict(ticker=ticker, market=store.detect_market(ticker), date=day,
                action=action, shares=shares, price=price, **fees)


def test_real_0050_split_and_sale_preserve_cost(tmp_path, monkeypatch):
    monkeypatch.setattr(actions, '_PANELS', tmp_path)
    monkeypatch.setattr(store, 'MANUAL_TRADES_DIR', tmp_path / 'ledger')
    store.add_transaction('0050', 'buy', '2025-06-10', 1000, 188.65)
    holdings = store.derive_holdings(store.load_transactions())
    assert holdings['0050']['shares'] == 4000
    assert holdings['0050']['avg_cost'] == pytest.approx(188650 / 4000)
    assert store.value_positions(holdings, {'0050': 97.9})[0]['market_value'] == 391600
    store.add_transaction('0050', 'sell', '2025-07-01', 4000, 50)
    assert store.closed_positions(store.load_transactions())[0]['realized_pnl'] == 200000 - 188650


def test_known_ratio_is_used_once_and_unknown_events_do_not_invent_shares(tmp_path, monkeypatch):
    monkeypatch.setattr(actions, '_PANELS', tmp_path)
    pd.DataFrame({'stock_id': ['0050', '2330', '2330', '2222'],
                  'date': pd.to_datetime(['2025-06-18', '2025-07-01', '2025-07-08', '2025-06-20']),
                  'source': ['par_value_change', 'reference', 'twse_exright', 'capital_reduction'],
                  'factor': [0.249987, .9, .88, 1.5]}).to_parquet(tmp_path / 'corporate_actions_tw.parquet')
    initial = trade('0050', '2025-06-10', 'buy', 1000, 188)
    recorded = trade('0050', '2025-06-18', 'split', 4, 0)
    assert store.derive_holdings([initial, recorded])['0050']['shares'] == 4000
    with pytest.raises(ValueError, match='不符'):
        store.derive_holdings([initial, dict(recorded, shares=3)])
    assert store.derive_holdings([dict(initial, ticker='2330')])['2330']['shares'] == 1000
    with pytest.raises(ValueError, match='給付'):
        store.derive_holdings([dict(initial, ticker='2222')])
    pd.DataFrame({'ticker': ['ABC', 'ABC'], 'date': pd.to_datetime(['2025-06-17', '2025-06-18']),
                  'Splits': [0, .25], 'Dividends': [12, 0]}).to_parquet(tmp_path / 'ohlcv_us.parquet')
    assert store.derive_holdings([dict(initial, ticker='ABC', market='us')])['ABC']['shares'] == 250


def test_nav_uses_as_traded_closes_and_refuses_ambiguous_split_units(monkeypatch):
    import yfinance

    dates = pd.to_datetime(['2025-06-10', '2025-06-18', '2025-06-19'])
    trades = [trade('0050', '2025-06-10', 'buy', 1000, 188)]
    prices = pd.Series([47., 47., 48.], index=dates)
    changes = {'0050': {date(2025, 6, 18): 4.}}
    ambiguous = store.build_nav_series(trades, {'0050': prices}, 'tw', changes=changes)
    assert ambiguous.empty and '0050' in ambiguous.attrs['share_issue']

    class YahooTicker:
        def __init__(self, symbol):
            assert symbol == '0050.TW'

        def history(self, **kwargs):
            assert kwargs['auto_adjust'] is False and kwargs['actions'] is True
            return pd.DataFrame({'Close': prices, 'Stock Splits': [0., 4., 0.], 'Dividends': [0., 0., 3.]})

    monkeypatch.setattr(yfinance, 'Ticker', YahooTicker)
    raw = pricing.split_history('0050', '2025-06-10', changes['0050'])
    assert raw.tolist() == [188., 47., 48.]
    nav = store.build_nav_series(trades, {'0050': raw}, 'tw', changes=changes)
    assert nav.nav.tolist() == pytest.approx([1., 1., 48/47])
    assert nav.mv.tolist() == [188000, 188000, 192000]
    closed_before = trades + [trade('0050', '2025-06-12', 'sell', 1000, 188)]
    assert store.build_nav_series(closed_before, {'0050': prices}, 'tw', changes=changes).empty


def test_ytd_accounts_for_split_since_the_actual_year_end_baseline():
    prices = pd.Series([180., 45., 50.], index=pd.to_datetime(['2024-12-31','2025-06-18','2025-06-19']))
    kwargs = dict(changes={date(2025, 6, 18): 4.}, as_of=date(2025, 6, 19))
    assert store.position_ytd('2024-01-01', 40, 50, prices, 2025, **kwargs) is None
    prices.attrs['portfolio_as_traded'] = True
    assert store.position_ytd('2024-01-01', 40, 50, prices, 2025, **kwargs) == pytest.approx(50/45-1)


def test_daily_pnl_handles_same_day_buy_partial_and_complete_sale():
    yesterday, today = '2026-07-01', '2026-07-02'
    day = date.fromisoformat(today)
    def pnl(txns, prices):
        return store.daily_profit(txns, prices, 'us', {tk: day for tk in prices}, {})
    assert pnl([trade('AAA', today, 'buy', 1, 110)],
               {'AAA': {'price': 110, 'prev_close': 100}}) == 0.
    trades = [trade('AAA', yesterday, 'buy', 3, 100),
              trade('AAA', today, 'sell', 2, 115, fee=2, tax=1),
              trade('BBB', yesterday, 'buy', 1, 50),
              trade('BBB', today, 'sell', 1, 60, fee=1)]
    quotes = {'AAA': {'price': 110, 'prev_close': 100}, 'BBB': {'price': 55, 'prev_close': 50}}
    assert pnl(trades, quotes) == 10 + 30 - 3 + 10 - 1
    assert pnl(trades, {'AAA': quotes['AAA']}) is None


def test_invalid_edits_and_failed_replace_preserve_the_original(tmp_path, monkeypatch):
    monkeypatch.setattr(store, 'MANUAL_TRADES_DIR', tmp_path)
    monkeypatch.setattr(actions, '_PANELS', tmp_path)
    buy = store.add_transaction('AAA', 'buy', '2025-01-02', 3, 7)
    store.add_transaction('AAA', 'sell', '2025-01-03', 3, 9)
    before = store._store_file().read_bytes()
    with pytest.raises(ValueError, match='賣超'):
        store.update_transaction(buy['id'], shares=2)
    with pytest.raises(ValueError, match='賣超'):
        store.delete_transaction(buy['id'])
    with pytest.raises(ValueError, match='日期'):
        store.add_transaction('AAA', 'buy', date.today() + timedelta(days=2), 1, 1)
    with pytest.raises(ValueError, match='有限'):
        store.add_transaction('AAA', 'buy', '2025-01-03', float('nan'), 7)
    def fail_replace(*args):
        raise PermissionError('file is in use')
    monkeypatch.setattr(store.os, 'replace', fail_replace)
    with pytest.raises(PermissionError):
        store.add_transaction('AAA', 'buy', '2025-01-04', 1, 7)
    assert store._store_file().read_bytes() == before
    assert not list(tmp_path.glob('*.tmp'))


def _write_ledger(directory, barrier):
    store.MANUAL_TRADES_DIR = directory
    actions._PANELS = directory
    barrier.wait(timeout=15)
    for _ in range(4):
        store.add_transaction('ABC', 'buy', '2025-01-02', 1, 10)


def test_simultaneous_writers_keep_every_trade(tmp_path, monkeypatch):
    mp = get_context('spawn')
    barrier = mp.Barrier(2)
    children = [mp.Process(target=_write_ledger, args=(tmp_path, barrier)) for _ in range(2)]
    for child in children:
        child.start()
    for child in children:
        child.join(30)
        assert child.exitcode == 0
    monkeypatch.setattr(store, 'MANUAL_TRADES_DIR', tmp_path)
    result = store.load_transactions()
    assert len(result) == len({t['id'] for t in result}) == 8


def test_one_exposed_day_is_not_seventy_observations():
    days = pd.bdate_range('2025-01-02', periods=70)
    trades = [trade('AAA', str(days[0].date()), 'buy', 1, 100),
              trade('AAA', str(days[1].date()), 'sell', 1, 110)]
    nav = store.build_nav_series(trades, {'AAA': pd.Series([100.] + [110.]*69, index=days)}, 'us', changes={})
    stats = view._portfolio_metrics(nav)
    assert stats['n_exposed'] == 1 and stats['n_periods'] == 70
    assert stats['win_rate'] == 1 and stats['sharpe'] is None


def test_turnover_prefers_exchange_amount_and_marks_estimates(tmp_path, monkeypatch):
    quotes = pd.DataFrame({'date': pd.Timestamp('2025-07-01'), 'stock_id': [str(2000+i) for i in range(500)],
                           'Close': 50., 'Volume': 1000, 'trading_value': 50000.})
    quotes.loc[0, ['Close', 'trading_value']] = [110, 55000]
    quotes.loc[1, 'trading_value'] = 80000
    path = tmp_path / 'bars.parquet'
    monkeypatch.setattr(market_scan_view, 'OHLCV_PARQUET', path)
    monkeypatch.setattr(market_scan_view, 'UNIVERSE_PARQUET', tmp_path / 'missing')
    quotes.to_parquet(path)
    meta, table = market_scan_view._compute_weekly_turnover.__wrapped__()
    assert not meta['estimated_amount'] and table['amount'].iloc[0].stock_id == '2001'
    quotes.drop(columns='trading_value').to_parquet(path)
    meta, table = market_scan_view._compute_weekly_turnover.__wrapped__()
    assert meta['estimated_amount'] and table['amount'].iloc[0].stock_id == '2000'
