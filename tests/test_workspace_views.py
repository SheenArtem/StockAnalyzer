"""UI 改版的互動回歸。持倉、報告及行情均為測試資料。"""
from datetime import date, datetime, timedelta
from unittest.mock import Mock

from streamlit.testing.v1 import AppTest

import ai_report
import macro_dashboard as macro
import portfolio_store as store
import portfolio_view as portfolio


def test_portfolio_pages_isolate_quotes_and_confirm_the_selected_trade(tmp_path, monkeypatch):
    monkeypatch.setattr(store, 'MANUAL_TRADES_DIR', tmp_path / 'trades')
    for ticker in ('2330', '2317', 'AAA'):
        store.add_transaction(ticker, 'buy', date.today() - timedelta(days=1), 2, 50.)
    quotes = {'2330': {'price': 60., 'prev_close': 58.}, '2317': {'price': None},
              'AAA': {'price': 55., 'prev_close': 50.}}
    for q in quotes.values():
        q['asof'] = date.today().isoformat()
    prices = Mock(return_value=(quotes, datetime.now()))
    performance = Mock()
    monkeypatch.setattr(portfolio, '_load_prices', prices)
    monkeypatch.setattr(portfolio, '_render_performance', performance)
    app = AppTest.from_string('from portfolio_view import render_portfolio\nrender_portfolio()').run()
    assert not app.exception
    assert [m.value for m in app.metric if m.label == '總市值'] == ['—', '110.00']
    assert [m.value for m in app.metric if m.label == '當日損益'] == ['—', '+10.00']
    assert app.dataframe[0].value['權重%'].isna().all()
    assert any('2317' in c.value for c in app.caption)

    quotes['2317'] = {'price': 70., 'prev_close': None, 'asof': date.today().isoformat()}
    app.button(key='pf_refresh_quotes').click().run()
    assert prices.call_args.kwargs == {'live': True, 'force': True}
    assert [m.value for m in app.metric if m.label == '總市值'] == ['260.00', '110.00']
    assert [m.value for m in app.metric if m.label == '當日損益'] == ['—', '+10.00']
    prices.reset_mock()
    app.radio(key='pf_section').set_value('績效分析').run()
    performance.assert_called_once()
    app.radio(key='pf_section').set_value('交易紀錄').run()
    trade_id = next(t['id'] for t in store.load_transactions() if t['ticker'] == '2317')
    app.selectbox(key='pf_trade_id').select(trade_id).run()
    app.button(key='pf_delete').click().run()
    assert '2317' in app.markdown[-1].value
    app.button(key='pf_delete_cancel').click().run()
    assert len(store.load_transactions()) == 3
    app.button(key='pf_delete').click().run()
    assert '2317' in app.markdown[-1].value
    app.button(key='pf_delete_confirm').click().run()
    assert not app.exception
    assert {t['ticker'] for t in store.load_transactions()} == {'2330', 'AAA'}
    prices.assert_not_called()
    performance.assert_called_once()


def test_report_library_loads_only_the_chosen_id_and_preserves_drafts(monkeypatch):
    reports = [dict(report_id=k, ticker='AAA', date='2026-11-20', time=t, format='md')
               for k, t in [('early', '09:00:15'), ('late', '09:00:15')]]
    monkeypatch.setattr(ai_report, 'load_report_index', lambda: reports)
    content = Mock(return_value='## 模擬研究報告')
    monkeypatch.setattr(ai_report, 'load_report_content', content)
    app = AppTest.from_string('from ai_reports_view import render_ai_reports\nrender_ai_reports()').run()
    assert not app.exception
    assert app.radio(key='ai_section').value == '報告庫'
    content.assert_not_called()
    app.selectbox(key='report_viewer_sel').select('late').run()
    content.assert_called_once_with('late')
    app.radio(key='ai_section').set_value('建立報告').run()
    app.text_input(key='ai_report_ticker').set_value('AAA').run()
    app.text_area(key='ai_report_user_focus').set_value('本季營收').run()
    app.radio(key='ai_section').set_value('報告庫').run()
    app.radio(key='ai_section').set_value('建立報告').run()
    assert not app.exception
    assert app.text_input(key='ai_report_ticker').value == 'AAA'
    assert app.text_area(key='ai_report_user_focus').value == '本季營收'


def test_macro_card_distinguishes_missing_inputs_from_observed_signals():
    empty_panel = {'group_a': {'flag': 'low', 'foreign_net_oi_pctile': float('nan')},
                   'group_b': {'flag': 'low', 'margin_ratio_z_252d': None}}
    none = macro._compute_compass_verdict({}, empty_panel, {'mcclellan': float('nan')}, {}, {})
    assert (none['level'], none['coverage']) == ('unknown', 0)

    seen = macro._compute_compass_verdict({}, {}, {}, {'hy_oas_rank': 90., 'yield_curve_10y_2y': -0.2},
                                        {'buffett_rank_tw': 95.})
    assert (seen['level'], seen['coverage'], seen['n_high'], seen['n_mid']) == ('yellow', 3, 1, 2)
    neutral = macro._compute_compass_verdict({}, {}, {'mcclellan': 0.}, {}, {})
    assert (neutral['level'], neutral['coverage']) == ('green', 1)
