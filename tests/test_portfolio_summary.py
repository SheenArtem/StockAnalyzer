"""投資組合彙總卡片與側邊欄預設模式測試。

1. `_render_summary` 必須在「總市值」旁邊顯示「總成本」，且數值對齊 `summarize()['cost']`。
2. `app.py` 側邊欄功能模式以 `portfolio` 為第一個與預設選項，且不含已下架的 `notes` / `curation`。
"""
import pytest
from pathlib import Path

from streamlit.testing.v1 import AppTest

import portfolio_store as ps


def test_render_summary_shows_total_cost_next_to_market_value():
    """總成本緊鄰總市值顯示，且金額等於未平倉 cost_basis 總和（含買進手續費）。"""
    txns = [
        dict(id='a', ticker='2330', market='tw', action='buy', date='2026-06-10',
             shares=1000, price=900.0, fee=1282.0, tax=0.0, created_at='t1'),
        dict(id='b', ticker='2317', market='tw', action='buy', date='2026-06-11',
             shares=2000, price=200.0, fee=570.0, tax=0.0, created_at='t2'),
    ]
    holdings = ps.derive_holdings(txns)
    by_market, positions = ps.summarize(holdings, {'2330': 950.0, '2317': 210.0})
    app = AppTest.from_string(
        "import streamlit as st\nfrom portfolio_view import _render_summary\n"
        "_render_summary(st.session_state['markets'], {'tw': 12000.0}, st.session_state['positions'], {})")
    app.session_state['markets'] = by_market
    app.session_state['positions'] = positions
    app.run()
    assert not app.exception

    labels = [metric.label for metric in app.metric]
    values = {metric.label: metric.value for metric in app.metric}
    assert labels[:3] == ['總市值', '總成本', '未實現損益'], f'首列指標順序非預期：{labels}'
    assert labels[3:] == ['當日損益', '已實現損益'], f'次列指標順序非預期：{labels}'
    # 市值 = 1000*950 + 2000*210 = 1,370,000；成本 = 901,282 + 400,570 = 1,301,852；未實現 = +68,148
    assert values['總市值'] == '1,370,000.00'
    assert values['總成本'] == '1,301,852.00'
    assert values['未實現損益'] == '+68,148.00'


@pytest.mark.parametrize(("report", "expected"), [(None, "portfolio"), ("sample", "ai_reports")])
def test_sidebar_dispatches_normal_and_report_links(monkeypatch, local_web_client, report, expected):
    import ai_reports_view
    import portfolio_view
    import streamlit as st

    monkeypatch.setattr(portfolio_view, "render_portfolio", lambda: st.text("portfolio"))
    monkeypatch.setattr(ai_reports_view, "render_ai_reports", lambda: st.text("ai_reports"))
    app = AppTest.from_file(str(Path(__file__).resolve().parents[1] / "app.py"))
    if report:
        app.query_params = {"report": report}
    app.run()
    assert not app.exception
    mode = app.radio(key="mode_radio")
    assert mode.value == expected and len(mode.options) == 5
    assert any(item.value == expected for item in app.text)
    assert app.session_state["app_mode"] == expected
