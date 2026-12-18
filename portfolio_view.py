"""
投資組合 view — 💼 投資組合 tab (2026-07-01)

仿 TradingView 投組：手動輸入逐筆交易（st.dialog 彈窗，日期預填今天）->
推導持股 + 即時損益 + 分市場彙總。純本地檔案（data/manual_trades/transactions.json）。

資料/計算層在 portfolio_store（可測）、報價層在 portfolio_pricing（複用 mis.twse /
Yahoo v8 / load_and_resample）。本檔只負責 Streamlit UI 與 session_state 快取。

配色依台股慣例（memory feedback_report_color_convention）：紅=漲/正、綠=跌/負。
"""
import logging
from datetime import date, datetime, timezone
from html import escape

import numpy as np
import pandas as pd
import streamlit as st

import mis_twse_client
import portfolio_pricing as pp
import portfolio_store as ps
from workspace_ui import distinct_labels, section_nav

logger = logging.getLogger(__name__)

# 紅漲綠跌
_UP = '#ff4b4b'
_DOWN = '#26a69a'
_MARKET_LABEL = {'tw': '台股 (TWD)', 'us': '美股 (USD)'}
# 各市場的自然對標指數（NAV 疊圖比較用）
_BENCHMARK = {'us': ('^GSPC', 'S&P 500'), 'tw': ('^TWII', '加權指數')}


def _color_signed(v):
    """Styler：正紅、負綠、其餘無色。"""
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return ''
    if v > 0:
        return f'color: {_UP}'
    if v < 0:
        return f'color: {_DOWN}'
    return ''


def _is_na(v):
    return v is None or (isinstance(v, float) and pd.isna(v))


def _fmt_money(v):
    """金額：千分位 + 2 位小數（保留分/角，勿四捨五入成整數）。"""
    return '—' if _is_na(v) else f'{v:,.2f}'


def _fmt_money_signed(v):
    return '—' if _is_na(v) else f'{v:+,.2f}'


def _fmt_shares(v):
    """股數：整數不顯示小數；有零股才顯示（最多 4 位）。"""
    if _is_na(v):
        return '—'
    return f'{v:,.0f}' if float(v).is_integer() else f'{v:,.4f}'


def _fmt_price_raw(v):
    """原始成交價：保留輸入精度（最多 4 位、去尾零），勿損失低價股小數。"""
    if _is_na(v):
        return '—'
    return f'{v:,.4f}'.rstrip('0').rstrip('.')


# ====================================================================
#  價格快取（避免每次 rerun 重打 API；live 尤其重要）
# ====================================================================

def _load_prices(tickers, live, force):
    key = (tuple(sorted(set(tickers))), bool(live))
    cache = st.session_state.get('_pf_price_cache')
    if not force and cache and cache.get('key') == key:
        started = cache.get('started')
        if live or (started is not None and pp.can_reuse_eod_prices(cache['prices'], started)):
            return cache['prices'], cache['ts']
    started = datetime.now().timestamp()
    history = {}
    prices = pp.get_current_prices(tickers, live=live, history_out=history) if tickers else {}
    if history:
        _history_cache(history).update(history)
    ts = datetime.now()
    st.session_state['_pf_price_cache'] = {'key': key, 'prices': prices, 'ts': ts, 'started': started}
    return prices, ts


def _history_cache(tickers):
    """開盤、結算或缺價重試時間到時，僅清除受影響代號的舊日線。"""
    cache = st.session_state.setdefault('_pf_history', {})
    retry = cache.get('retry_after', {})
    now = datetime.now().timestamp()
    markets = {t: ps.detect_market(t) for t in tickers}
    sessions = {market: pp.performance_session(market) for market in set(markets.values())}
    for t, market in markets.items():
        session = sessions[market]
        if cache.get(('session', t), session) != session or (t in retry and now >= retry[t]):
            retry.pop(t, None)
            cache.pop(t, None)
            for key in list(cache):
                if isinstance(key, tuple) and key[:2] == ('split_history', t):
                    del cache[key]
        cache['session', t] = session
    return cache


def _load_history(tickers):
    """年初至今報酬與績效共用日線。回傳有歷史收盤價的代號與序列。"""
    want = list(dict.fromkeys(t for t in tickers if t))
    cache = _history_cache(want)
    missing = [t for t in want if t not in cache]
    if missing:
        with st.spinner(f"載入 {len(missing)} 檔歷史價（算 YTD / 淨值曲線）…"):
            fetched = pp.get_price_history(missing)
        for t in missing:
            cache[t] = fetched.get(t)
    return {t: cache[t] for t in want if cache.get(t) is not None}


# 年化前的最少交易日數。短樣本年化是「數學上算得出、意義上是假的」：
# 8 個交易日 1.95% 報酬會被年化成 +83.7%（1.0195^(252/8)-1），而那是頭條數字。
# 60 個交易日 ≈ 3 個月，是願意掛上「年化」兩字的下限。
_MIN_ANNUALIZE_DAYS = 60


def _portfolio_metrics(nav_df):
    """由逐日 TWR 序列計算投資組合績效指標。

    兩個刻意的取捨：

    1. **樣本不足不年化**。低於 `_MIN_ANNUALIZE_DAYS` 時 `cagr` / `sharpe` / `annual_vol`
       一律回 None，讓 UI 顯示「—」而不是一個看起來很厲害的假數字。
    2. **報酬類統計只算「有部位」的日子**。`build_nav_series` 對 prev_mv=0（尚未建倉／
       全數出場）的日子強制 ret=0；把這些 0 併進分母會壓低日勝率、壓低波動度、進而
       虛增 Sharpe。`total_return` / `mdd` 不受影響（乘 1.0 不改變累積，空倉也不會製造
       新的回撤），所以那兩個一律取自**完整**序列，只有波動度／Sharpe／日勝率用
       過濾後的序列。
    """
    try:
        if nav_df is None or nav_df.empty or 'ret' not in nav_df.columns:
            return {}
        returns = pd.to_numeric(nav_df['ret'], errors='coerce').dropna()
        if len(returns) < 6:
            return {}

        # 有部位的日子＝前一日收盤市值 > 0（首日 shift 後為 NaN，自然排除）
        if 'mv' in nav_df.columns:
            prev_mv = pd.to_numeric(nav_df['mv'], errors='coerce').shift(1)
            exposed = returns[prev_mv.reindex(returns.index) > 0]
        else:
            exposed = returns

        # 總報酬與最大回撤取自完整序列 —— 它們就該等於實際淨值走勢。
        equity = (1 + returns).cumprod()
        elapsed_days = len(returns)          # 年化用「經過的交易日」，不是「有部位的天數」
        can_annualize = elapsed_days >= _MIN_ANNUALIZE_DAYS

        risk_sample = len(exposed) >= _MIN_ANNUALIZE_DAYS
        annual_vol = exposed.std() * np.sqrt(252) if risk_sample else None
        sharpe = None
        if can_annualize and annual_vol and annual_vol > 0:
            sharpe = (exposed.mean() * 252) / annual_vol
        drawdown = equity / equity.expanding().max() - 1.0
        return {
            'n_periods': elapsed_days,
            'n_exposed': len(exposed),
            'total_return': equity.iloc[-1] - 1.0,
            'cagr': (equity.iloc[-1] ** (252 / elapsed_days) - 1.0) if can_annualize else None,
            'annual_vol': annual_vol,
            'sharpe': sharpe,
            'mdd': drawdown.min(),
            'win_rate': (exposed > 0).mean() if len(exposed) else None,
            'can_annualize': can_annualize,
            'min_annualize_days': _MIN_ANNUALIZE_DAYS,
        }
    except Exception as e:  # 指標算不出不擋 NAV 曲線
        logger.warning("portfolio_metrics failed: %s", e)
        return {}


# ====================================================================
#  交易輸入彈窗（st.dialog）
# ====================================================================

def _txn_form(edit_txn=None):
    """交易輸入表單（新增 / 編輯共用）。edit_txn=None 為新增。"""
    is_edit = edit_txn is not None
    st.caption("代號：台股純數字（2330）/ 美股英文（AAPL）。日期預設今天。")
    ticker = st.text_input("代號", value=(edit_txn['ticker'] if is_edit else ''),
                           key='pf_dlg_ticker', placeholder="2330 或 AAPL")
    c1, c2 = st.columns(2)
    actions = {'buy': '買進', 'sell': '賣出', 'split': '分割／反分割'}
    action = c1.radio("動作", options=list(actions), horizontal=True,
                      index=list(actions).index(edit_txn['action']) if is_edit else 0,
                      format_func=actions.__getitem__,
                      key='pf_dlg_action')
    _def_date = date.fromisoformat(edit_txn['date']) if is_edit else date.today()
    txn_date = c2.date_input("日期", value=_def_date, key='pf_dlg_date')
    c3, c4 = st.columns(2)
    if action == 'split':
        shares = c3.number_input("每 1 舊股換得的新股數", min_value=0., step=0.1,
                                 value=float(edit_txn['shares']) if is_edit and edit_txn['action'] == 'split' else 1.,
                                 format="%.8f", key='pf_split_ratio',
                                 help="依券商或交易所公告輸入，日期為生效日。只適用沒有現金給付的分割。")
        price = fee = tax = 0.
        auto = False
    else:
        shares, price, auto, fee, tax = _trade_amount_fields(edit_txn, c3, c4)
    note = st.text_input("備註", value=(edit_txn.get('note', '') if is_edit else ''),
                         key='pf_dlg_note', placeholder="（選填）進場理由／公司行為公告來源")
    if st.button("💾 更新" if is_edit else "💾 儲存", type='primary', key='pf_dlg_save'):
        if auto and ps.detect_market(ticker) == 'tw':
            fee, tax = ps.estimate_tw_costs(shares, price, action)
        try:
            if is_edit:
                ps.update_transaction(edit_txn['id'], expected=edit_txn, ticker=ticker, action=action,
                                      date=txn_date.isoformat(), shares=shares, price=price,
                                      fee=fee, tax=tax, note=note)
            else:
                ps.add_transaction(ticker, action, txn_date, shares, price, fee=fee, tax=tax, note=note)
        except (ValueError, KeyError, OSError) as exc:
            st.error(str(exc))
            return
        st.session_state.pop('_pf_price_cache', None)
        st.session_state.pop('_pf_history', None)
        st.rerun()


def _trade_amount_fields(edit_txn, c3, c4):
    is_edit = edit_txn is not None
    shares = c3.number_input("股數", min_value=0.0, step=1000.0,
                             value=float(edit_txn['shares']) if is_edit else 1000.0,
                             key='pf_dlg_shares', help="含零股；台股 1 張 = 1000 股")
    price = c4.number_input("成交價", min_value=0.0, step=0.5,
                            value=float(edit_txn['price']) if is_edit else 0.0,
                            format="%.4f", key='pf_dlg_price')
    auto = st.checkbox("自動估算台股費用（手續費 0.1425% + 賣出證交稅 0.3%）",
                       value=False, key='pf_dlg_auto',
                       help="勾選則忽略下方手動費用、依成交金額估算（美股不適用）")
    c5, c6 = st.columns(2)
    fee = c5.number_input("手續費", min_value=0.0, step=1.0,
                          value=float(edit_txn.get('fee', 0)) if is_edit else 0.0,
                          key='pf_dlg_fee')
    tax = c6.number_input("交易稅", min_value=0.0, step=1.0,
                          value=float(edit_txn.get('tax', 0)) if is_edit else 0.0,
                          key='pf_dlg_tax', help="台股賣出證交稅 0.3%（買進填 0）")
    return shares, price, auto, fee, tax


@st.dialog("➕ 新增交易")
def _add_txn_dialog():
    _txn_form(None)


@st.dialog("✏️ 編輯交易")
def _edit_txn_dialog(txn):
    _txn_form(txn)


# ====================================================================
#  彙總 metrics + 持股表
# ====================================================================

def _render_allocation(positions):
    """依同一市場的持股市值畫出前三大部位，其餘合併。只用完整行情。"""
    if not positions or any(r['market_value'] is None for r in positions):
        return
    ranked = sorted(((r['ticker'], r['market_value']) for r in positions),
                    key=lambda item: item[1], reverse=True)
    total = sum(value for _, value in ranked)
    if total <= 0:
        return
    slices = ranked[:3]
    if len(ranked) > 3:
        slices.append(('其他', sum(value for _, value in ranked[3:])))
    bars, legend = [], []
    for i, (ticker, value) in enumerate(slices):
        weight = value / total
        bars.append(f'<span class="sp-weight-{i}" style="flex:{weight:.8f}"></span>')
        legend.append(f'<span><i aria-hidden="true" class="sp-weight-{i}"></i>'
                      f'{escape(ticker)} {weight:.1%}</span>')
    st.html('<figure class="sp-allocation"><figcaption>持股市值占比</figcaption>'
            f'<div class="sp-allocation-track" aria-hidden="true">{"".join(bars)}</div>'
            f'<div class="sp-allocation-key">{"".join(legend)}</div></figure>')


def _render_summary(by_market, day_pnl_by_market, valued, quotes):
    markets = [m for m in ('tw', 'us') if m in by_market]
    with st.container(key='pf_cards'):
        cards = st.columns(len(markets))
        for card, market in zip(cards, markets):
            s = by_market[market]
            positions = [r for r in valued if r['market'] == market]
            name, currency = ('台股', 'TWD') if market == 'tw' else ('美股', 'USD')
            with card, st.container(key=f'pf_card_{market}'):
                st.html(f'<div class="sp-market-label"><strong>{name}</strong>'
                        f'<span class="sp-currency">{currency}</span>'
                        f'<span class="sp-position-count">{len(positions)} 檔持股</span></div>')
                complete = not s['has_missing_price']
                st.metric('總市值', _fmt_money(s['market_value']) if complete else '—')
                cost, profit = st.columns(2)
                cost.metric('總成本', _fmt_money(s['cost']))
                ret = s['return_pct']
                profit.metric('未實現損益', _fmt_money_signed(s['unrealized_pnl']) if complete else '—',
                              delta=f'{ret:+.2%}' if complete and ret is not None else None,
                              delta_color='inverse')
                day, realized = st.columns(2)
                day.metric('當日損益', _fmt_money_signed(day_pnl_by_market.get(market)))
                realized.metric('已實現損益', _fmt_money_signed(s['realized_pnl']))
                if not complete:
                    missing = '、'.join(r['ticker'] for r in positions if r['market_value'] is None)
                    st.caption(f'缺少現價：{missing}。行情齊全後顯示市值、未實現損益與權重。')
                elif positions and day_pnl_by_market.get(market) is None:
                    st.caption('部分持股缺少前收盤價，無法計算完整當日損益。')
                _render_allocation(positions)
                market_quotes = [quotes.get(r['ticker'], {}) for r in positions]
                dates = sorted({q['asof'] for q in market_quotes if q.get('source') == 'eod' and q.get('asof')})
                if dates:
                    span = dates[0] if dates[0] == dates[-1] else f'{dates[0]} ～ {dates[-1]}'
                    note = '（含尚未定案的日線）' if any(q.get('market_state') == 'UNSETTLED' for q in market_quotes) else ''
                    st.caption(f'日線資料日期 {span}{note}')


def _quote_time(quote):
    asof = quote.get('asof')
    if not asof:
        return '—'
    if isinstance(asof, (int, float)):
        return datetime.fromtimestamp(asof, tz=timezone.utc).strftime('%Y-%m-%d %H:%M UTC')
    return f'{asof} 台北' if quote.get('source') == 'mis.twse' else str(asof)


def _holding_days(entry_date, as_of):
    """建倉日 -> 距 as_of 的持有天數（無法解析回 None）。與已清倉表同一 parser。"""
    if not entry_date:
        return None
    try:
        return (as_of - ps._parse_date(entry_date)).days
    except Exception:
        return None


def _holdings_table(valued, quotes, market, ytd_map):
    rows = []
    today = date.today()
    market_values = [r['market_value'] for r in valued if r['market'] == market]
    total_mv = sum(market_values) if None not in market_values else 0.0
    for r in valued:
        if r['market'] != market:
            continue
        q = quotes.get(r['ticker'], {})
        mv = r['market_value']
        rows.append({
            '代號': r['ticker'],
            '名稱': q.get('name') or '',
            '權重%': (mv / total_mv) if (mv is not None and total_mv > 0) else None,
            'YTD%': ytd_map.get(r['ticker']),         # 今年以來（基準=去年末收盤）
            '總報酬率%': r['return_pct'],               # 相對持有均價的累積報酬
            '當日%': q.get('change_pct'),
            '現價': r['current_price'],
            '均價': r['avg_cost'],
            '持倉天數': _holding_days(r.get('entry_date'), today),
            '市值': mv,
            '未實現損益': r['unrealized_pnl'],
            '股數': r['shares'],
            '行情時間': _quote_time(q),
            '報價來源': q.get('source') or '—',
        })
    if not rows:
        return
    df = pd.DataFrame(rows)
    sty = (df.style
           .format({'持倉天數': '{:.0f}', '股數': _fmt_shares, '均價': '{:,.2f}', '現價': '{:,.2f}',
                    '當日%': '{:+.2%}', '市值': _fmt_money, '未實現損益': _fmt_money_signed,
                    'YTD%': '{:+.2%}', '總報酬率%': '{:+.2%}', '權重%': '{:.1%}'}, na_rep='—')
           .map(_color_signed, subset=['當日%', '未實現損益', 'YTD%', '總報酬率%']))
    st.dataframe(sty, hide_index=True, width='stretch')


def _closed_table(closed_rows):
    df = pd.DataFrame([{
        '代號': c['ticker'],
        '建倉日': c['entry_date'],
        '出場日': c['exit_date'],
        '持有天數': c['holding_days'],
        '報酬率%': c['return_pct'],
        '買均價': c['avg_buy'],
        '賣均價': c['avg_sell'],
        '已實現損益': c['realized_pnl'],
        '股數': c['shares'],
    } for c in sorted(closed_rows, key=lambda x: x['exit_date'], reverse=True)])
    sty = (df.style
           .format({'股數': _fmt_shares, '買均價': '{:,.2f}', '賣均價': '{:,.2f}',
                    '已實現損益': _fmt_money_signed, '報酬率%': '{:+.2%}'}, na_rep='—')
           .map(_color_signed, subset=['已實現損益', '報酬率%']))
    st.dataframe(sty, hide_index=True, width='stretch')


# ====================================================================
#  交易紀錄清單（含刪除）
# ====================================================================

def _render_history(txns):
    st.subheader("交易明細")
    if not txns:
        st.caption("（還沒有交易紀錄，點上方「新增交易」開始）")
        return
    ordered = sorted(txns, key=lambda t: (t.get('date', ''), t.get('created_at', '')),
                     reverse=True)
    disp = pd.DataFrame([{
        '日期': t['date'],
        '代號': t['ticker'],
        '動作': {'buy': '買進', 'sell': '賣出', 'split': '分割比例'}.get(t['action'], t['action']),
        '股數': t['shares'],
        '成交價': t['price'],
        '手續費': t.get('fee', 0),
        '交易稅': t.get('tax', 0),
        '備註': t.get('note', ''),
    } for t in ordered])
    st.dataframe(
        disp.style.format({'股數': _fmt_shares, '成交價': _fmt_price_raw,
                           '手續費': _fmt_money, '交易稅': _fmt_money}),
        hide_index=True, width='stretch')

    # 刪除單筆（明確選取，低風險）
    labels = {t['id']: f"{t['date']}  {t['ticker']}  "
                       f"{dict(buy='買', sell='賣', split='分割').get(t['action'], t['action'])} "
                       f"{t['shares']:g} @ {t['price']:g}"
              for t in ordered}
    labels = distinct_labels(labels)
    c1, c2, c3 = st.columns([3, 1, 1], vertical_alignment="bottom")
    sel = c1.selectbox("選擇交易", options=list(labels), index=None,
                       format_func=lambda i: labels[i],
                       placeholder="選一筆交易編輯 / 刪除…", key='pf_trade_id')
    if c2.button("編輯", icon=":material/edit:", key="pf_edit", disabled=(sel is None), width='stretch'):
        _edit_txn_dialog(next(t for t in ordered if t['id'] == sel))
    if c3.button("刪除", icon=":material/delete:", key='pf_delete', disabled=(sel is None), width='stretch'):
        st.session_state['_pf_pending_delete'] = (next(t for t in ordered if t['id'] == sel), labels[sel])
    pending = st.session_state.get('_pf_pending_delete')
    if pending:
        _delete_txn_dialog(*pending)


def _clear_pending_delete():
    st.session_state.pop('_pf_pending_delete', None)


@st.dialog("刪除交易", on_dismiss=_clear_pending_delete)
def _delete_txn_dialog(transaction, label):
    st.write(label)
    st.caption("刪除後會重新計算持股與損益。")
    cancel, confirm = st.columns(2)
    if cancel.button("取消", key="pf_delete_cancel", width="stretch"):
        _clear_pending_delete()
        st.rerun()
    if confirm.button("確認刪除", key="pf_delete_confirm", type="primary", width="stretch"):
        try:
            ps.delete_transaction(transaction['id'], expected=transaction)
        except (ValueError, OSError) as exc:
            st.error(str(exc))
            return
        _clear_pending_delete()
        st.session_state.pop('_pf_price_cache', None)
        st.session_state.pop('_pf_history', None)
        st.rerun()


# ====================================================================
#  績效 / 淨值曲線（TWR）
# ====================================================================

def _load_split_history(ticker, first, events):
    key = ('split_history', ticker, first, tuple(sorted(events.items())))
    cache = st.session_state.setdefault('_pf_history', {})
    if key not in cache:
        cache[key] = pp.split_history(ticker, first, events)
    return cache[key]


def _performance_nav(txns, history, market, bench, changes, holdings):
    """先依日線驗證整段持倉。僅最新估值日缺價可用同日正常盤報價再估一次。"""
    def calculate(prices):
        return ps.build_nav_series(txns, prices, market, market_dates=bench.index, changes=changes)

    nav = calculate(history)
    missing = nav.attrs.get('missing_prices', {})
    if missing:
        day, _ = pp.performance_session(market)
        if any(d != day for d in missing.values()):
            return nav, []  # 歷史缺口不可用現在的報價跨日回填。
    elif not nav.empty and holdings:
        # 全部持股都落後同一天時，原曲線只會停在前一日，並不會列出 missing_prices。
        later = bench.index[bench.index > nav.index[-1]]
        if len(later) != 1 or later[0].date() != pp.performance_session(market)[0]:
            return nav, []
        day = later[0].date()
    else:
        return nav, []
    # 完全沒日線的新持股會先觸發缺價檢查，同日其他持股的缺口也要一併處理。
    needed = set(missing)
    for pos in ps.open_positions(holdings or {}):
        tk = pos['ticker']
        if pos['market'] != market or pos['entry_date'] > day.isoformat() or tk in needed:
            continue
        if pd.isna(ps.nav_close_prices(history.get(tk)).get(pd.Timestamp(day))):
            needed.add(tk)
    needed = sorted(needed)
    if not needed:
        return nav, []

    cache = st.session_state.setdefault('_pf_history', {})
    retry = cache.setdefault('retry_after', {})
    quotes = cache.setdefault(('quotes', market, day), {})
    overview = st.session_state.get('_pf_price_cache', {}).get('prices', {})
    for tk in needed:
        retry.setdefault(tk, datetime.now().timestamp() + pp.INTRADAY_CACHE_TTL)
        if tk in overview:
            quotes.setdefault(tk, overview[tk])
    prices = pp.performance_quotes(needed, market, day, quotes)
    if len(prices) != len(needed):
        nav.attrs['unavailable_quotes'] = sorted(set(needed) - prices.keys())
        return nav, []

    # 不改動共用的日線、年初至今報酬或分割驗證標記。重走原本所有逐日檢查。
    amended = history.copy()
    for tk, price in prices.items():
        series = ps.nav_close_prices(history.get(tk))
        series.loc[pd.Timestamp(day)] = price
        amended[tk] = series
    estimated = calculate(amended)
    if estimated.empty or estimated.index[-1].date() != day:
        return nav, []
    return estimated, needed


def _render_performance(txns, *, holdings=None, changes=None):
    all_tickers = sorted({t['ticker'] for t in txns if t['action'] != 'split'})
    markets_present = [m for m in ('tw', 'us')
                       if any((t.get('market') or ps.detect_market(t['ticker'])) == m for t in txns)]
    bench_syms = [_BENCHMARK[m][0] for m in markets_present]
    history = _load_history(all_tickers + bench_syms)   # 併抓 benchmark；內含 spinner
    if changes is None:
        changes = ps.transaction_changes(txns)
    for tk in all_tickers:
        first = min(t['date'] for t in txns if t['ticker'] == tk and t['action'] != 'split')
        events = changes.get(tk, {})
        if any(first < day.isoformat() <= date.today().isoformat() for day in events):
            verified = _load_split_history(tk, first, events)
            if verified is not None:
                history[tk] = verified
    year = date.today().year
    for mkt in markets_present:
        bench_sym, bench_name = _BENCHMARK[mkt]
        bench = ps.nav_close_prices(history.get(bench_sym)).dropna()
        nav_df, estimated = _performance_nav(txns, history, mkt, bench, changes, holdings)
        st.markdown(f"##### {_MARKET_LABEL[mkt]}")
        if nav_df.attrs.get('share_issue'):
            st.warning(f"暫停顯示績效：{nav_df.attrs['share_issue']}。")
            continue
        missing = nav_df.attrs.get('missing_prices')
        unavailable = nav_df.attrs.get('unavailable_quotes')
        if unavailable:
            st.caption(f"{'、'.join(unavailable)} 缺少可核對的同日正常盤報價，無法暫估。")
        if missing:
            details = '、'.join(f'{tk}（{missing[tk]}）' for tk in sorted(missing))
            st.warning(f"缺少估值所需的歷史收盤價，暫停顯示{_MARKET_LABEL[mkt]}績效。"
                       f"各檔首個缺價日為 {details}。補齊後可按「更新績效曲線」。")
            continue
        if len(nav_df) < 2:
            st.caption("需至少兩個可估值的交易日才能顯示績效。")
            continue
        start, end = nav_df.index[0], nav_df.index[-1]
        period_notes = [f"績效期間 {start:%Y-%m-%d} 至 {end:%Y-%m-%d}"]
        if estimated:
            source = 'Yahoo 正常盤' if mkt == 'us' else '證交所盤中'
            period_notes.append(f"{end:%Y-%m-%d} 的{'、'.join(estimated)} 缺日線收盤價，"
                                f"本頁績效以 {source}即時報價暫估，未寫入歷史行情")
        pending = sorted({t['ticker'] for t in txns if pd.Timestamp(t['date']) > end
                          and (t.get('market') or ps.detect_market(t['ticker'])) == mkt})
        if pending:
            period_notes.append(f"截止日之後的交易待行情更新後計入（{'、'.join(pending)}）")
        carried = nav_df.attrs.get('carried_price_days', 0)
        if carried:
            period_notes.append(f"其中 {carried} 個估值日有持股沿用前次收盤，該段日報酬為估算值")
        st.caption('。'.join(period_notes))
        base = ps.ytd_baseline(nav_df['nav'], year)
        ytd = (nav_df['nav'].iloc[-1] / base - 1.0) if base else None
        m = _portfolio_metrics(nav_df)
        if m:
            cc = st.columns(6)
            cc[0].metric("總報酬", f"{m['total_return']:+.2%}")
            cc[1].metric("YTD", f"{ytd:+.2%}" if ytd is not None else "—")
            cc[2].metric("年化 CAGR",
                         f"{m['cagr']:+.2%}" if m.get('cagr') is not None else "—")
            cc[3].metric("Sharpe",
                         f"{m['sharpe']:.2f}" if m.get('sharpe') is not None else "—")
            cc[4].metric("最大回撤", f"{m['mdd']:.2%}")
            cc[5].metric("日勝率", f"{m['win_rate']:.1%}" if m['win_rate'] is not None else '—')
            st.caption(f"日勝率計入 {m['n_exposed']} 個有部位的交易日。Sharpe 至少需要 {_MIN_ANNUALIZE_DAYS} 個有部位的交易日。")
            if not m.get('can_annualize'):
                st.caption(
                    f"年化 CAGR / Sharpe 未顯示：僅 {m['n_periods']} 個交易日，"
                    f"不足 {m['min_annualize_days']} 日。短樣本年化會放大到失真"
                    f"（例：8 日 +1.95% 會被年化成 +83.7%）。")
        else:
            _ytd_txt = f" · YTD {ytd:+.2%}" if ytd is not None else ""
            st.caption(f"總報酬 {(nav_df['nav'].iloc[-1] - 1):+.2%}{_ytd_txt}"
                       "（交易日 < 6，年化/Sharpe 從略）")

        # 投組 NAV vs benchmark（皆正規化到起點 1.0）
        chart_df = pd.DataFrame({'投組': nav_df['nav']})
        b_total = None
        if not bench.empty and bench.index[0] <= start and end <= bench.index[-1]:
            b = bench.reindex(nav_df.index, method='ffill')
            chart_df[bench_name] = b / b.iloc[0]
            b_total = float(b.iloc[-1] / b.iloc[0] - 1.0)
        st.line_chart(chart_df, height=240)
        if b_total is not None:
            p_total = float(nav_df['nav'].iloc[-1] - 1.0)
            st.caption(f"同期 {bench_name}：{b_total:+.2%} · 投組超額報酬 (alpha)：{p_total - b_total:+.2%}")
        else:
            st.caption(f"僅顯示投組曲線，{bench_name} 缺少涵蓋此期間的行情。")


# ====================================================================
#  主 render
# ====================================================================

def render_portfolio():
    with st.container(horizontal=True, vertical_alignment='center', key='pf_header'):
        st.title("投資組合", width='content')
        if st.button("新增交易", icon=":material/add:", key='pf_add', type='primary'):
            _add_txn_dialog()

    try:
        txns = ps.load_transactions()
    except ValueError as e:
        st.error(f"交易紀錄檔讀取失敗：{e}")
        return
    if not txns:
        with st.container(border=True):
            st.subheader("建立第一筆持股")
            st.write("按「新增交易」輸入股票代號、股數與成交價，即可開始追蹤持股與損益。")
        return

    section = section_nav("投資組合檢視", ["持倉概覽", "績效分析", "交易紀錄"], key='pf_section')
    if section == '交易紀錄':
        _render_history(txns)
    changes, holdings, usable = {}, {}, []
    for market in ('tw', 'us'):
        market_trades = [t for t in txns if (t.get('market') or ps.detect_market(t['ticker'])) == market]
        try:
            market_changes = ps.transaction_changes(market_trades)
            holdings.update(ps.derive_holdings(market_trades, as_of=ps.market_today(market), changes=market_changes))
        except ValueError as exc:
            st.warning(f"暫停估值{_MARKET_LABEL[market]}：{exc}。可在「交易紀錄」核對及修正。")
            continue
        changes.update(market_changes)
        usable.extend(market_trades)
    if not holdings:
        st.caption("目前沒有可估值的已成交部位。")
        return
    txns = usable
    if section == '交易紀錄':
        closed = ps.closed_positions(txns, changes=changes)
        if closed:
            st.subheader(f"已清倉損益 · {len(closed)} 筆")
            for market in ('tw', 'us'):
                rows = [r for r in closed if r['market'] == market]
                if rows:
                    st.markdown(f"**{_MARKET_LABEL[market]}**")
                    _closed_table(rows)
        return

    if section == '績效分析':
        with st.container(horizontal=True, vertical_alignment='center'):
            st.subheader("時間加權報酬", width='content')
            if st.button("更新績效曲線", icon=":material/refresh:", key='pf_refresh_history'):
                st.session_state.pop('_pf_history', None)
        _render_performance(txns, holdings=holdings, changes=changes)
        return

    open_pos = ps.open_positions(holdings)
    open_tickers = [r['ticker'] for r in open_pos]
    # 最後同日賣出的標的即使已清倉也要取得那一場的前收。舊出場隨最新場次自然失效。
    quote_tickers = set(open_tickers)
    for market in ('tw', 'us'):
        sales = [t for t in txns if t['action'] == 'sell' and
                 (t.get('market') or ps.detect_market(t['ticker'])) == market]
        if sales:
            last_sale = max(t['date'] for t in sales)
            quote_tickers.update(t['ticker'] for t in sales if t['date'] == last_sale)
    with st.container(horizontal=True, vertical_alignment='center', key='pf_overview_bar'):
        st.subheader("市場總覽", width='content')
        if quote_tickers and st.button("更新即時價", icon=":material/refresh:", key='pf_refresh_quotes',
                                      help="台股盤中更新即時報價，美股更新近即時報價。"):
            st.session_state['_pf_live'] = True
            st.session_state['_pf_force_price'] = True

    # ---- 報價（session 快取）----
    live = st.session_state.get('_pf_live', False)
    force = st.session_state.pop('_pf_force_price', False)
    quotes, price_ts = _load_prices(sorted(quote_tickers), live=live, force=force)
    quote_days = {tk: pp.quote_day(q, ps.detect_market(tk)) for tk, q in quotes.items()}
    price_map = {}
    for tk, q in quotes.items():
        # 股票已分割而市價仍在舊單位時，不得用新股數乘舊價格。
        day = quote_days[tk]
        recent_events = [d for d in changes.get(tk, {}) if d <= ps.market_today(ps.detect_market(tk))]
        if recent_events and (day is None or max(recent_events) > day):
            continue
        if q.get('price') is not None:
            price_map[tk] = q['price']

    by_market, valued = ps.summarize(holdings, price_map)
    day_pnl_by_market = {market: ps.daily_profit(txns, quotes, market, quote_days, changes)
                         for market in by_market}

    _render_summary(by_market, day_pnl_by_market, valued, quotes)
    st.caption('股數依已收錄的分割及手動換股紀錄調整。其他純分割請按券商通知登錄。損益未含現金股息或畸零股現金給付。')
    if not open_pos:
        st.info("持股已全數出清。可在「交易紀錄」查看歷次出場的已實現損益。")
        return

    sources = ', '.join(sorted({q['source'] for q in quotes.values() if q.get('source')}))
    mode = '即時報價' if live else '最近日線報價'
    details = [mode, f'來源 {sources or "—"}', f'讀取 {price_ts:%Y-%m-%d %H:%M:%S}']
    if live and not mis_twse_client.is_tw_trading_hours() and any(r['market'] == 'tw' for r in valued):
        details.append("台股非交易時段，顯示最近收盤")
    st.caption(" · ".join(details))

    # ---- YTD%（個人今年報酬：今年建倉從建倉均價起算、跨年持有從今年 1/1 起算）----
    # 只有跨年持股才需個股歷史 -> 全今年建倉的投組主頁不必載歷史（維持秒開）。
    _yr = date.today().year
    ytd_map = {}
    _cross_year = [p['ticker'] for p in open_pos
                   if not p.get('entry_date') or p['entry_date'][:4] < str(_yr)]
    _hist = _load_history(_cross_year) if _cross_year else {}
    for p in open_pos:
        tk = p['ticker']
        history = _hist.get(tk)
        events = changes.get(tk, {})
        if tk in _cross_year and any(date(_yr, 1, 1) <= day <= date.today() for day in events):
            first = min(t['date'] for t in txns if t['ticker'] == tk and t['action'] != 'split')
            history = _load_split_history(tk, first, events)
        ytd_map[tk] = ps.position_ytd(p.get('entry_date'), p['avg_cost'], price_map.get(tk),
                                     history, _yr, changes=events, as_of=quote_days.get(tk))

    st.subheader("持股明細")
    for market in ('tw', 'us'):
        if any(r['market'] == market for r in valued):
            st.markdown(f"**{_MARKET_LABEL[market]}**")
            _holdings_table(valued, quotes, market, ytd_map)
