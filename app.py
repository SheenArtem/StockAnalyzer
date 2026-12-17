import logging
import sys

import streamlit as st
from streamlit.runtime.scriptrunner import get_script_run_ctx

# --- sys.path 防護：必須在任何專案模組 import 之前 ---
# Streamlit 每輪 script run 開始時把「主腳本路徑」insert 到 sys.path[0]、結束時 remove
# (streamlit/runtime/scriptrunner/exec_code.py::modified_sys_path，1.52.2 實測插入的是
# 字串 "app.py")。切換頁面時新舊兩輪會短暫並行 (runner.fastReruns)，舊輪的 remove 讓
# sys.path 整體左移一格，另一條 thread 正在走訪 sys.path 的 import 就會跳過下一個 entry。
# 專案根目錄在 sys.path 只以 '' (cwd) 存在，被跳過就是
# `ModuleNotFoundError: No module named 'weekly_chip_loader'`（2026-11-11 市場掃描實例）。
# 對策：讓同一個字串在 sys.path 尾端常駐一份，Streamlit 判定「已存在」後不再 insert/remove。
_ctx = get_script_run_ctx()
_main_script = getattr(_ctx, "main_script_path", None)
if _main_script and _main_script not in sys.path[1:]:
    sys.path.append(_main_script)

logger = logging.getLogger(__name__)


# 設定頁面配置
st.set_page_config(
    page_title="StockPulse 智能選股分析系統",
    page_icon="📈",
    layout="wide",
    initial_sidebar_state="auto"
)

from web_access import require_workspace_access

require_workspace_access()

from workspace_ui import AI_DRAFT_FIELDS, MACRO_DRAFT_FIELDS, apply_workspace_style, retain_fields

apply_workspace_style()

# 初始化分析快取 session state，避免 KeyError
for _key in ('df_week_cache', 'df_day_cache', 'force_update_cache', 'fund_cache'):
    if _key not in st.session_state:
        st.session_state[_key] = None

# 側邊欄
with st.sidebar:
    st.html('<div class="sp-brand"><span class="sp-brand-mark" aria-hidden="true">'
            '<i></i><i></i><i></i></span><span>StockPulse</span></div>')

    # 初始化 ticker_input session state（其他模式切回個股時要有預設值）
    if 'ticker_input' not in st.session_state:
        st.session_state['ticker_input'] = '2330'

    # Mode toggle: 投資組合（預設）/ 個股分析 / 市場掃描 / AI 報告 / 總經大盤風向
    # brokerage_yt 從 UI 移除（節省 LLM quota）
    # 強勢股報告仍停用 (Opus 6/15 後改 SDK Credit pool)
    # 2026-05-23: 'screener' (自動選股 QM/Value/Mode D) 從 UI 移除 — daily scheduler 已停
    # (commit 56dcc6c)，UI 顯示會 stale。
    # 2026-10-28: 'notes' (知識庫) 與 'curation' (題材策展) 從 UI 移除，'portfolio' 移至最前作為預設。
    # 復原方式：把對應 mode 名加回 _mode_options + idx_map (render handler/label 保留為死代碼)
    _mode_options = ['portfolio', 'individual', 'market_scan', 'ai_reports', 'macro']
    _mode_labels = {
        'portfolio': ':material/account_balance_wallet: 投資組合',
        'individual': ':material/candlestick_chart: 個股分析',
        'market_scan': ':material/travel_explore: 市場掃描',
        'ai_reports': ':material/article: AI 報告',
        'macro': ':material/explore: 總經大盤風向',
    }
    _initial_mode = 'ai_reports' if st.query_params.get('report') else 'portfolio'
    _current_mode = st.session_state.get('app_mode', _initial_mode)
    _mode_idx_map = {'portfolio': 0, 'analysis': 1, 'individual': 1,
                     'market_scan': 2, 'ai_reports': 3, 'macro': 4}
    if st.session_state.get('mode_radio') not in (None, *_mode_options):
        st.session_state.pop('mode_radio', None)
    # 預設對應 portfolio 在順序中的位置 = 0
    _mode_idx = _mode_idx_map.get(_current_mode, 0)
    app_mode = st.radio(
        "工作區",
        options=_mode_options,
        format_func=lambda x: _mode_labels[x],
        index=_mode_idx,
        key='mode_radio',
        horizontal=False,
    )
    st.session_state['app_mode'] = 'analysis' if app_mode == 'individual' else app_mode
    if app_mode != 'individual':
        retain_fields(('ticker_input',))
    if app_mode != 'ai_reports':
        retain_fields(AI_DRAFT_FIELDS)
    if app_mode != 'macro':
        retain_fields(MACRO_DRAFT_FIELDS)

    st.divider()
    st.caption("工具與設定")

    # === 一鍵同步報告到 sa-reports (GitHub Pages) ===
    if st.button("同步報告到 sa-reports", icon=":material/cloud_upload:", key='publish_reports_btn', width='stretch',
                 help="將個股、總經與已收錄的 CTA 報告發佈到公開的 sa-reports 網站。"):
        try:
            import sys as _sys
            from pathlib import Path as _P
            _tools = str(_P(__file__).resolve().parent / "tools")
            if _tools not in _sys.path:
                _sys.path.insert(0, _tools)
            import importlib as _importlib
            import publish_reports as _publisher
            # App 長時間常駐，重新載入才不會用記憶體裡的舊版型蓋掉公開主頁。
            _publish_reports = _importlib.reload(_publisher).publish
            with st.spinner("同步報告中（複製 + 重生 index + push）..."):
                _res = _publish_reports()
            if _res['ok']:
                st.success(_res['message'])
                st.caption(f"🔗 {_res['url']}")
            else:
                st.error(_res['message'])
        except Exception as _e:
            st.error(f"同步失敗：{_e}")

    # === 免責聲明 + 數據來源 + 風險提示（2026-05-06 從主畫面移到 sidebar）===
    with st.expander("投資風險與資料來源", icon=":material/info:"):
        st.markdown("""
**本系統為技術分析輔助工具，所有分析結果僅供參考，不構成任何投資建議。**

#### ⚠️ 投資風險
- 股市投資有風險，過去績效不代表未來表現
- AI 評分模型基於歷史數據訓練，無法預測突發事件
- 籌碼數據存在延遲 (T+1 或更久)，可能不反映即時狀況
- 技術指標在盤整行情中可能產生大量假訊號
- 建議結合基本面分析與自身判斷，審慎決策

#### 📊 數據來源
- **台股股價**: Yahoo Finance / FinMind（每日收盤後）
- **美股股價**: Yahoo Finance（即時，延遲 15 分鐘）
- **台股籌碼**: FinMind 三大法人 / 融資券（每日 21:30 後）
- **美股籌碼**: Yahoo Finance 機構持股 / 空頭（每季 / 每月）
- **基本面**: Yahoo Finance / FinMind（每季 / 每月）
- **SEC 申報**: SEC EDGAR 13F / Form 4（即時）
- **美股情緒**: CNN Fear & Greed Index（每日）
- **美股快照**: Finviz 技術面 / 估值（盤中）

#### 📝 使用條款
- 本系統僅供個人學習研究使用，禁止商業用途
- 用戶應自行承擔投資決策的全部風險
- 系統開發者不對任何投資損失負責
""")

    # === Cache 健康度監控 (Cache 三層 P5, 2026-04-29) ===
    @st.dialog("📊 Cache 健康度")
    def _show_cache_health():
        try:
            from pathlib import Path as _CP
            import json as _CJ
            from datetime import date as _CD

            _repo = _CP(__file__).resolve().parent
            _frozen_dir = _repo / 'data_cache' / 'fundamental_frozen'
            _live_dir = _repo / 'data_cache' / 'fundamental_cache'

            # Layer 0/1 stocks count
            _frozen_files = list(_frozen_dir.glob('*.parquet')) if _frozen_dir.exists() else []
            _live_files = list(_live_dir.glob('*.parquet')) if _live_dir.exists() else []
            _frozen_stocks = len({f.stem.split('_', 1)[1] for f in _frozen_files if '_' in f.stem})
            _live_stocks = len({f.stem.split('_', 1)[1] for f in _live_files if '_' in f.stem})

            st.markdown("**Layer 0/1 fundamental cache**")
            st.caption(f"frozen: {len(_frozen_files)} parquets / {_frozen_stocks} stocks")
            st.caption(f"live: {len(_live_files)} parquets / {_live_stocks} stocks")

            # MOPS daily usage
            _mops_usage_file = _repo / 'data_cache' / 'mops_daily_usage.json'
            if _mops_usage_file.exists():
                try:
                    _mu = _CJ.loads(_mops_usage_file.read_text(encoding='utf-8'))
                    _today = _CD.today().isoformat()
                    if _mu.get('date') == _today:
                        st.markdown("**MOPS 今日用量**")
                        import os as _COS
                        _cap = int(_COS.getenv('MOPS_DAILY_CAP', '500'))
                        _cnt = _mu.get('count', 0)
                        _pct = (_cnt / _cap * 100) if _cap else 0
                        if _pct < 50:
                            st.success(f"{_cnt} / {_cap} req ({_pct:.0f}%)")
                        elif _pct < 80:
                            st.warning(f"{_cnt} / {_cap} req ({_pct:.0f}%)")
                        else:
                            st.error(f"{_cnt} / {_cap} req ({_pct:.0f}%)")
                    else:
                        st.caption(f"MOPS 今日尚未呼叫 (last: {_mu.get('date', '?')})")
                except Exception:
                    pass

            # FinMind hour usage
            try:
                from cache_manager import get_finmind_stats as _gfs
                _fs = _gfs()
                if _fs:
                    st.markdown("**FinMind 當前小時用量**")
                    _fcnt = _fs.get('request_count', 0)
                    _frem = _fs.get('remaining', 0)
                    _frate = _fs.get('rate_per_hour', 0)
                    _ftok = _fs.get('has_token', False)
                    _flim = _fcnt + _frem
                    _fpct = (_fcnt / _flim * 100) if _flim else 0
                    _ttag = "🔑 token" if _ftok else "⚪ anon"
                    if _fpct < 50:
                        st.success(f"{_fcnt}/{_flim} req ({_fpct:.0f}%) {_ttag}")
                    elif _fpct < 80:
                        st.warning(f"{_fcnt}/{_flim} req ({_fpct:.0f}%) {_ttag}")
                    else:
                        st.error(f"{_fcnt}/{_flim} req ({_fpct:.0f}%) {_ttag}")
                    st.caption(f"當前 rate: {_frate} req/hr")
            except Exception:
                pass

            # data_cache total size
            try:
                _cache_root = _repo / 'data_cache'
                if _cache_root.exists():
                    _total_bytes = sum(p.stat().st_size for p in _cache_root.rglob('*') if p.is_file())
                    _gb = _total_bytes / (1024 ** 3)
                    st.caption(f"**data_cache 總大小**: {_gb:.2f} GB")
            except Exception:
                pass

            st.caption("📌 frozen layer 唯讀（promote_to_frozen.py 推升），live 為日常 backfill 寫入點")
        except Exception as _e:
            st.caption(f"cache 健康度載入失敗: {_e}")

    if st.button("快取健康度", key="cache_health_btn", icon=":material/storage:", width="stretch"):
        _show_cache_health()

    st.caption("Version: v2026.12.17.1")

# 自動選股 2026-05-23 從 UI 移除（daily scheduler 已停 QM/Value/Mode D，
# UI 顯示會 stale）
# 復原：把以下三行 elif 取消註解 + app_mode 'screener' 加回 _mode_options + idx_map
# if st.session_state.get('app_mode') == 'screener':
#     from screener_view import render_screener
#     render_screener()

if st.session_state.get('app_mode') == 'ai_reports':
    from ai_reports_view import render_ai_reports
    render_ai_reports()

elif st.session_state.get('app_mode') == 'market_scan':
    from market_scan_view import render_market_scan
    render_market_scan()

# 強勢股報告 2026-05-21 暫時停用（Opus stage 已停 → render 出來只會是過期報告）
# 復原：把以下三行 elif 取消註解 + app_mode 'strong_stocks' 加回 _mode_options
# elif st.session_state.get('app_mode') == 'strong_stocks':
#     from strong_stocks_view import render_strong_stocks
#     render_strong_stocks()

elif st.session_state.get('app_mode') == 'macro':
    from macro_dashboard import render_macro_dashboard
    render_macro_dashboard()

# 知識庫 2026-10-28 從 UI 移除（保留 notes_view.py 與本地 data/notes/*.md）
# 復原：把以下三行 elif 取消註解 + app_mode 'notes' 加回 _mode_options 與 _mode_idx_map
# elif st.session_state.get('app_mode') == 'notes':
#     from notes_view import render_notes
#     render_notes()

# 題材策展 2026-10-28 從 UI 移除（保留 curation_view.py 與 curate_themes_pipeline.py）
# 復原：把以下三行 elif 取消註解 + app_mode 'curation' 加回 _mode_options 與 _mode_idx_map
# elif st.session_state.get('app_mode') == 'curation':
#     from curation_view import render_curation
#     render_curation()

# 投顧追蹤 2026-05-22 從 UI 移除（節省 codex/Sonnet LLM quota）
# 復原：把以下三行 elif 取消註解 + app_mode 'brokerage_yt' 加回 _mode_options
# elif st.session_state.get('app_mode') == 'brokerage_yt':
#     from brokerage_view import render_brokerage_yt
#     render_brokerage_yt()

elif st.session_state.get('app_mode') == 'analysis':
    # 個股分析：輸入表單 + 分析結果都在 individual_view 內
    from individual_view import render_individual
    render_individual()

else:
    # 投資組合（預設 tab，2026-10-28 起移至最前）：本地 data/manual_trades/transactions.json
    # 逐筆交易 CRUD + 即時查價（台股 mis.twse 批次 / 美股 Yahoo v8）+ 分市場損益績效，無 LLM、無大盤 banner
    from portfolio_view import render_portfolio
    render_portfolio()

# 個股模式的大盤背景留在分析結果下方，使用者可先操作股票輸入與圖表。
if st.session_state.get('app_mode') == 'analysis' and st.toggle("顯示大盤背景", key="individual_market_context"):
    try:
        from market_banner import render_market_banner
        render_market_banner()
    except Exception as _banner_err:
        logger.debug("Market banner failed: %s", _banner_err)
