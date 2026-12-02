import json
import sys
from datetime import date

import numpy as np
import pandas as pd
import pytest

import technical_analysis as ta
from tools import backtest_dl_ohlcv, scan_unsettled_cache_bars as scan
from tools import qm_historical_simulator as qm, value_historical_simulator as value
from tools.quarterly_availability import load_release_dates, read_market_journal, with_available_dates, require_coverage


def bars(values, dates):
    return pd.DataFrame({'Open': values, 'High': values, 'Low': values, 'Close': values,
                         'Volume': 100}, index=pd.DatetimeIndex(dates, name='date'))


def test_indicator_series_with_equal_tail_keep_their_own_history():
    dates = pd.bdate_range('2024-01-01', periods=260)
    first = bars(np.full(260, 100.), dates)
    second = bars(np.r_[np.full(259, 90.), 100.], dates)
    a = ta.calculate_all_indicators(first)
    b = ta.calculate_all_indicators(second)
    assert (a.MA20.iloc[-1], b.MA20.iloc[-1]) == (100., 90.5)
    assert 'MA20' not in first and 'MA20' not in second


def test_taiwan_benchmark_uses_index_history_without_equity_suffix(tmp_path, monkeypatch):
    import cache_manager
    import tw_calendar
    monkeypatch.setattr(cache_manager, 'CACHE_DIR', str(tmp_path))
    monkeypatch.setattr(tw_calendar, 'expected_tw_data_date', lambda cutoff: date(2025, 7, 3))
    raw = pd.DataFrame({'date': ['2025-07-02', '2025-07-03'], 'stock_id': 'TAIEX',
                        'open': [10, 20], 'max': [11, 21], 'min': [9, 19],
                        'close': [10, 20], 'Trading_Volume': 150})
    raw.to_parquet(tmp_path / 'TAIEX_price.parquet')
    monkeypatch.setattr(ta, 'yf_history', lambda *a, **k: pytest.fail('fresh official history available'))
    assert ta.load_and_resample('^TWII')[1].Close.tolist() == [10, 20]
    calls = []
    def history(ticker, **kwargs):
        calls.append(ticker)
        return bars([30.], ['2025-07-03'])
    monkeypatch.setattr(ta, 'yf_history', history)
    assert ta.load_and_resample('^TWOII')[1].Close.iloc[-1] == 30.
    assert calls == ['^TWOII']


def test_fill_recovery_uses_original_close_not_dividend_adjusted_price(monkeypatch):
    from dividend_revenue import DividendAnalyzer
    dates = pd.bdate_range('2026-06-29', periods=24)
    frame = bars([101.5, 98.3] + [99.] * 21 + [101.5], dates)
    frame['Adj Close'] = [98.] + frame.Close.iloc[1:].tolist()
    calls = []
    def raw(ticker, start_date):
        calls.append(ticker)
        return frame
    monkeypatch.setattr(ta, 'fetch_from_finmind', raw)
    da = DividendAnalyzer()
    cache = {}
    da._prefetch_prices_for_fill('2882', [(2026, 3.5, 0., 3.5, '2026-06-30')], cache)
    assert da._compute_fill_days('2882', '2026-06-30', 3.5, cache) == (23, 3.45)
    assert calls == ['2882']


def test_board_resolution_cannot_substitute_for_an_ex_date(monkeypatch):
    import cache_manager
    import dividend_revenue as dr
    row = {'date': '2025-05-20', 'CashEarningsDistribution': 3.5,
           'StockEarningsDistribution': 0.5}
    monkeypatch.setattr(dr, '_get_finmind_loader', lambda: None)
    monkeypatch.setattr(cache_manager, 'USE_MOPS', True)
    monkeypatch.setattr(cache_manager, 'get_cached_fundamentals', lambda *a, **k: pd.DataFrame([row]))
    def offline(*args, **kwargs):
        raise OSError('missing dividend feed')
    monkeypatch.setattr(cache_manager, 'get_finmind_cached', offline)
    monkeypatch.setattr(ta, 'fetch_from_finmind', lambda *a, **kw: pytest.fail('No confirmed ex-date'))
    analyzer = dr.DividendAnalyzer()
    events = analyzer._fetch_dividend_unified('2882', 5)
    assert events.year.tolist() == [2025]
    assert events.ex_date.isna().all() and not events.fill_evaluable.any()
    assert events.cash_dividend.tolist() == [3.5] and events.stock_dividend.tolist() == [.5]
    monkeypatch.setattr(analyzer, 'get_dividend_history', lambda *a, **k: events)
    assert analyzer.get_fill_gap_stats('2882')['recommendation'] == '資料不足，無法評估'


def test_goodinfo_uses_the_fill_column_instead_of_an_unrelated_percentage(monkeypatch):
    import dividend_revenue as dr
    html = ('<table><tr><th>年度</th><th>現金股利</th><th>股票股利</th><th>股東會日期</th>'
            '<th>除息交易日</th><th>填息天數</th><th>殖利率</th></tr>'
            '<tr><td>2025</td><td>3.5</td><td>0</td><td>2025/05/20</td>'
            '<td>2025/06/30</td><td>23 天</td><td>3.45%</td></tr></table>')
    monkeypatch.setattr(dr, '_request_goodinfo', lambda url: html)
    events = dr.DividendAnalyzer()._fetch_dividend_goodinfo('2882', 10)
    assert events.iloc[0][['ex_date', 'fill_days', 'yield_pct']].tolist() == ['2025-06-30', 23., 3.45]


def test_both_simulators_wait_for_the_publication_session(tmp_path, monkeypatch):
    filings = tmp_path / 'filings.csv'
    filings.write_text('stock_id,quarter_end,published_at,source\n'
                       '2330,2025-06-30,2025-07-17T14:00:00+08:00,MOPS-Q2\n'
                       '2330,2025-09-30,2025-10-16T14:00:00+08:00,MOPS-Q3\n', encoding='utf8')
    dates = pd.to_datetime(['2025-10-03', '2025-10-17'])
    market = bars([100., 100.], dates).reset_index().assign(stock_id='2330')
    metrics = market.assign(avg_tv_60d=1e9, rsi_14=51, rvol_20=1, low52w_prox=1,
                            atr_pct=2, weekly_ma20=100, weekly_ma60=100, daily_ma20=100, daily_ma60=100)
    forward = market[['stock_id', 'date']].copy()
    for h in value.HORIZONS:
        forward[f'fwd_{h}d'] = 0.1
        forward[f'fwd_{h}d_min'] = -0.05
        forward[f'fwd_{h}d_max'] = 0.12
    quality = pd.DataFrame({'stock_id': '2330', 'date': pd.to_datetime(['2025-06-30','2025-09-30']),
                            'f_score': [6, 8], 'quality_score': [75, 90], 'z_score': 5,
                            'revenue_score': 60, 'combined_score': 65})
    common = dict(ohlcv=market, indicators=metrics, fwd_returns=forward, quality_scores=quality,
                  start_date='2025-10-01', end_date='2025-10-20', filings_path=filings)
    monkeypatch.setattr(value, 'DATA_DIR', tmp_path / 'backtest')
    old = quality[['stock_id','date']]
    journal, _ = value.run_simulation(**common, eps_ttm=old.assign(eps_ttm=[5., 10.]),
                                      bvps=old.assign(bvps=[20., 25.]))
    assert journal.f_score.tolist() == [6, 8]
    assert journal.pe.tolist() == [20., 10.]
    assert journal.pb.tolist() == [5., 4.]
    monkeypatch.setattr(qm, 'DATA_DIR', tmp_path / 'backtest')
    monkeypatch.setattr(qm, 'compute_trend_score', lambda row: 7)
    qjournal = qm.run_simulation(**common, universe=['2330'], regime_series=pd.Series(dtype=str),
                                 mode='pure_right')
    assert qjournal.f_score.tolist() == [6, 8]


def test_release_metadata_recognises_the_reported_quarter_only(tmp_path):
    entries=[{'stock_id':'2330', 'date':'114/10/16', 'desc':'公布本公司2025年第3季財務報告及2025年第4季業績展望。'}]
    (tmp_path / '2330_114.json').write_text(json.dumps(entries), encoding='utf8')
    assert load_release_dates(tmp_path) == {('2330', pd.Timestamp('2025-09-30')): pd.Timestamp('2025-10-17')}
    frame = pd.DataFrame({'date': pd.Timestamp('2025-09-30'), 'stock_id':['2330','5678']})
    known = with_available_dates(frame, load_release_dates(tmp_path), 'quality')
    with pytest.raises(ValueError, match='below 80%'):
        require_coverage(frame, known, '2025-10-01','2025-10-20', 'quality')
    require_coverage(frame, known, '2025-10-01','2025-10-20', 'quality', allow_partial=True)


def test_market_validation_rejects_old_partial_and_missing_quarters(tmp_path, monkeypatch):
    from tools import v4p_mode_d_backtest
    path = tmp_path / 'journal.parquet'
    frame = pd.DataFrame({'week_end_date': ['2025-10-17'], 'stock_id': ['2330']})
    for marker in [None, 'partial_research']:
        if marker:
            frame['publication_scope'] = marker
        frame.to_parquet(path)
        with pytest.raises(ValueError, match='coverage unverified'):
            read_market_journal(path)
    monkeypatch.setattr(v4p_mode_d_backtest, 'QM_SNAPSHOT', path)
    with pytest.raises(ValueError, match='coverage unverified'):
        v4p_mode_d_backtest.load_qm()
    frame.assign(publication_scope='coverage_checked', pb=4.).to_parquet(path)
    assert len(read_market_journal(path)) == 1
    monkeypatch.setattr(v4p_mode_d_backtest, 'VAL_SNAPSHOT', path)
    assert v4p_mode_d_backtest.load_value()['pb'].tolist() == [4.]
    available = pd.DataFrame({'stock_id': ['2330'], 'date': [pd.Timestamp('2025-06-30')]})
    with pytest.raises(ValueError, match='below 80%'):
        require_coverage(available, available, '2025-07-01', '2025-10-20', 'quality')


def test_both_sides_of_incremental_panel_filter_aliases_and_invalid_bars(tmp_path, monkeypatch):
    path = tmp_path / 'ohlcv_tw.parquet'
    monkeypatch.setattr(backtest_dl_ohlcv, 'OUTPUT_PATH', path)
    existing = bars([11., 20., 15.], ['2025-03-03','2025-03-04','2025-03-05']).reset_index()
    existing['stock_id'] = ['3324','3324O','3324']
    existing.loc[2, 'Close'] = 30
    existing.to_parquet(path)
    incoming = bars([40., 12.], ['2025-03-03','2025-03-06']).reset_index().assign(stock_id='3324')
    incoming.loc[0, 'High'] = 20
    backtest_dl_ohlcv._flush_to_parquet([incoming])
    result = pd.read_parquet(path)
    assert result.stock_id.tolist() == ['3324','3324'] and result.Close.tolist() == [11., 12.]


def test_weekly_simulation_uses_the_official_final_session(tmp_path):
    from tools.tw_panel import weekly_price_sessions
    path = tmp_path / 'TAIEX_price.parquet'
    dates = pd.to_datetime(['2025-10-08', '2025-10-09', '2025-10-16', '2025-10-17'])
    pd.DataFrame({'date': dates, 'stock_id': 'TAIEX', 'close': 100}).to_parquet(path)
    prices = pd.DataFrame({'date': dates[:-1], 'stock_id': '2882'})
    assert list(weekly_price_sessions(prices, path, '2025-10-01', '2025-10-20')) == [pd.Timestamp('2025-10-09')]


def test_official_turnover_survives_yahoo_revisions_and_panel_aggregation(tmp_path, monkeypatch):
    from tools import refresh_universe_prices as refresh, refresh_backtest_panels as panels
    day = pd.Timestamp('2025-10-09')
    quote = pd.DataFrame([{'stock_id': '2330', 'open': 15, 'high': 16, 'low': 14,
                           'close': 15, 'volume': 100, 'trading_value': 1489}])
    first = refresh._merge_official_overlay({}, day, quote)['2330']
    yahoo = bars([15.], [day]).assign(Trading_Value=1500)
    merged = refresh._merge_cached_price_frame(first, yahoo, set())
    assert merged.loc[day, 'trading_value'] == 1489
    merged.to_csv(tmp_path / '2330_price.csv')
    yahoo.assign(Trading_money=1471).to_csv(tmp_path / '2331_price.csv')
    yahoo.to_csv(tmp_path / '2332_price.csv')
    monkeypatch.setattr(panels, 'CACHE_DIR', tmp_path)
    monkeypatch.setattr(panels, 'OHLCV_PATH', tmp_path / 'ohlcv.parquet')
    monkeypatch.setattr(panels, 'drop_unhealthy_recent_market_dates', lambda frame: (frame, []))
    out = panels.aggregate_csv_to_parquet().set_index('stock_id')
    assert out.loc['2330', 'trading_value'] == 1489 and out.loc['2331', 'trading_value'] == 1471
    assert pd.isna(out.loc['2332', 'trading_value'])


def test_old_indicators_and_forward_returns_cannot_reintroduce_rejected_bars(tmp_path, monkeypatch):
    from tools import refresh_backtest_panels as panels
    from tools.tw_panel import price_fingerprint, read_price_derived
    clean = bars([100., 110.], ['2025-10-03', '2025-10-17']).reset_index().assign(stock_id='2330')
    paths = [tmp_path / 'ind.parquet', tmp_path / 'fwd.parquet']
    for path in paths:
        clean.assign(stock_id='3324O').to_parquet(path)
        assert read_price_derived(path, price_fingerprint(clean)) is None
    monkeypatch.setattr(panels, 'IND_PATH', paths[0])
    monkeypatch.setattr(panels, 'FWD_PATH', paths[1])
    monkeypatch.setattr(value, 'precompute_indicators', lambda frame: frame.copy())
    monkeypatch.setattr(value, 'precompute_forward_returns', lambda frame: frame.copy())
    panels.refresh_indicators(clean)
    for path in paths:
        assert read_price_derived(path, price_fingerprint(clean)) is not None
        revised = clean.copy()
        revised.loc[0, 'Low'] = 99.5
        assert read_price_derived(path, price_fingerprint(revised)) is None


def test_new_cache_keys_and_universe_preserve_legacy_files(tmp_path, monkeypatch):
    import cache_manager
    from tools.tw_universe import tw_price_csvs
    monkeypatch.setattr(cache_manager, 'CACHE_DIR', str(tmp_path))
    for sid in ['3324', '3324O', '00981A', '00631O']:
        (tmp_path / f'{sid}_price.csv').touch()
    assert cache_manager.CacheManager()._get_path('3324.TWO', 'price') == str(tmp_path / '3324_price.csv')
    assert {p.name for p in tw_price_csvs(tmp_path)} == {'3324_price.csv','00981A_price.csv','00631O_price.csv'}
    assert (tmp_path / '3324O_price.csv').exists()


@pytest.mark.parametrize('case,expected', [('missing', 1), ('extra', 1), ('outage', 2), ('stale_tail', 0)])
def test_monitor_checks_session_dates_and_verification_exit(case, expected, monkeypatch, tmp_path):
    days = pd.bdate_range('2025-01-02', periods=5)
    frame = bars([100.] * 5, days)
    disk = frame.drop(days[2]) if case == 'missing' else frame.copy()
    if case == 'stale_tail':
        disk = disk.iloc[:-1]
    ref = frame.drop(days[2]) if case == 'extra' else frame
    path = tmp_path / 'AAPL_price.csv'
    disk.to_csv(path)
    monkeypatch.setattr(scan, 'list_us_caches', lambda include_stale: [('AAPL',str(path),disk.index[-1].date())])
    monkeypatch.setattr(scan, 'fetch_real', lambda *args: {} if case == 'outage' else {'AAPL': ref})
    monkeypatch.setattr(sys, 'argv', ['scan', '--fail-on', 'unsettled,split'])
    assert scan.main() == expected


def test_monthly_revenue_monitor_observes_two_consecutive_losses(monkeypatch):
    from dividend_revenue import RevenueTracker
    from position_monitor import _check_revenue_yoy_neg2
    frame = pd.DataFrame({'year_month':['2025-09','2025-08'], 'yoy_pct':[-4,-2]})
    monkeypatch.setattr(RevenueTracker, 'get_monthly_revenue', lambda *args, **kwargs: frame)
    assert _check_revenue_yoy_neg2('2330')['type'] == 'revenue_yoy_neg2'
    frame.loc[1, 'year_month'] = '2025-07'
    assert _check_revenue_yoy_neg2('2330') is None
