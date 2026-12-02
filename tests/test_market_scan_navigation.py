"""Exercise the rankings and the stock selected from them in an offline Streamlit session."""
from pathlib import Path
from shutil import copyfile
from unittest.mock import Mock

import pandas as pd
import streamlit as st
from streamlit.testing.v1 import AppTest

import individual_view
import market_banner
import market_scan_view as scan
import portfolio_store
import weekly_chip_loader as chip
from analysis_engine import TechnicalAnalyzer


def test_selected_board_and_stock_analysis(tmp_path, monkeypatch, local_web_client):
    app_file = tmp_path / 'app.py'
    copyfile(Path(__file__).resolve().parents[1] / 'app.py', app_file)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(portfolio_store, 'MANUAL_TRADES_DIR', tmp_path / 'trades')
    monkeypatch.setattr(market_banner, 'render_market_banner', lambda: None)

    chip_file = tmp_path / 'chip.parquet'
    pd.DataFrame([dict(week_end='2026-11-20', stock_id='1234', stock_name='法人股',
                       dim='total', rank_type='week_buy', rank=1, consec_days=2,
                       weekly_amount_k=100, weekly_shares=1000)]).to_parquet(chip_file)
    monkeypatch.setattr(chip, 'LATEST_PARQUET', chip_file)
    monkeypatch.setattr(chip, '_CACHE', {'df': None, 'mtime': 0})
    read_chip = Mock(wraps=chip.load_latest)
    monkeypatch.setattr(chip, 'load_latest', read_chip)

    # One broad trading day. Different stocks lead by traded value and by volume.
    quotes = pd.DataFrame({'stock_id': [str(i) for i in range(2000, 2500)],
                           'date': pd.Timestamp('2026-11-20'), 'Close': 10., 'Volume': 1000})
    quotes.loc[0, ['Close', 'Volume']] = [1000., 150000]
    quotes.loc[1, 'Volume'] = 300000
    ohlcv = tmp_path / 'prices.parquet'
    quotes.to_parquet(ohlcv)
    monkeypatch.setattr(scan, 'OHLCV_PARQUET', ohlcv)
    monkeypatch.setattr(scan, 'UNIVERSE_PARQUET', tmp_path / 'missing.parquet')
    read_turnover = Mock(wraps=scan._compute_weekly_turnover.__wrapped__)
    monkeypatch.setattr(scan, '_compute_weekly_turnover', read_turnover)

    def price_data(ticker, force_update):
        assert not force_update
        prices = pd.DataFrame({'Close': [50., float(ticker)]}, index=pd.bdate_range('2026-11-19', periods=2))
        return {'Weekly': True, 'Daily': True}, {}, prices, prices, {'name': f'Stock {ticker}'}

    def technical_report(analyzer):
        return {'scenario': {'title': f'Report {analyzer.ticker}', 'color': 'blue',
                             'desc': f"Close {analyzer.df_day['Close'].iloc[-1]:.2f}"}}

    monkeypatch.setattr(individual_view, 'run_analysis', price_data)
    monkeypatch.setattr(individual_view, 'get_chip_data_cached', lambda *args: None)
    monkeypatch.setattr(individual_view, 'get_fundamentals', lambda ticker: None)
    monkeypatch.setattr(TechnicalAnalyzer, 'run_analysis', technical_report)
    show_info = st.info

    def show_offline_report(body, **kwargs):
        show_info(body, **kwargs)
        if body.startswith('### Report '):
            st.stop()  # Stop after rendering the report, before remote providers in the detail tabs.

    monkeypatch.setattr(st, 'info', show_offline_report)
    app = AppTest.from_file(str(app_file)).run()
    assert not app.exception

    def open_scan():
        app.radio(key='mode_radio').set_value('market_scan').run()
        assert not app.exception
        assert app.radio(key='ms_board').value == '📊 法人週榜'

    def check_jump(ticker, select_key, button_key):
        app.selectbox(key=select_key).select(ticker).run()
        app.button(key=button_key).click().run()
        assert not app.exception
        assert app.radio(key='mode_radio').value == 'individual'
        assert app.text_input(key='ticker_input').value == ticker
        assert any(f'{ticker} Stock {ticker}' in heading.value for heading in app.markdown)
        assert app.metric[0].value == f'{ticker}.00'
        assert [info.value for info in app.info] == [f'### Report {ticker}\nClose {ticker}.00']

    open_scan()
    assert read_chip.called
    read_turnover.assert_not_called()
    assert app.dataframe[0].value['ID'].tolist() == ['1234']
    check_jump('1234', 'ms_jump_pick', 'ms_jump_btn')

    open_scan()
    read_chip.reset_mock()
    app.radio(key='ms_board').set_value('📈 當週成交活躍榜').run()
    assert not app.exception
    read_turnover.assert_called_once_with(top_n=30)
    read_chip.assert_not_called()
    assert app.dataframe[0].value['ID'].iloc[0] == '2000'
    assert app.dataframe[1].value['ID'].iloc[0] == '2001'
    check_jump('2001', 'ms_turnover_jump_pick', 'ms_turnover_jump_btn')

    app.radio(key='mode_radio').set_value('portfolio').run()
    assert not app.exception
    assert app.session_state['app_mode'] == 'portfolio'
