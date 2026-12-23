"""
macro_compass_report.py -- 總經大盤風向 AI 報告產生器

流程：
  1. 收集所有 panel 資料（FRED / breadth / systemic chip / sentiment / valuation）
  2. 組裝統一 context（含當前值 + 30 天歷史 + 百分位 + 警戒線）
  3. 平行呼叫 Claude Opus + Claude Sonnet 第二視角（Gemini 已於 2026-05-20 退役，2026-08-03 拆除殘留路徑）
  4. Claude Sonnet council 統整為單一 HTML 報告
  5. 報告必含「資料缺口建議」段，回頭指引下一輪要補哪些指標
  6. 存 data/macro_reports/YYYY-MM-DD_HHMMSS.html

LLM 規範 (docs/agent/llm-usage.md):
  - 研究員 A: 最新 Opus + effort max (claude_cli.WEB_MODEL / WEB_EFFORT) --allowedTools "WebSearch,WebFetch"
    (timeout 7200s/2h, 2026-06-16 由 600s 放寬)
  - 研究員 B 第二視角: --model sonnet --effort xhigh --allowedTools "WebSearch,WebFetch" (timeout 900s)
  - Council 統整: --model sonnet --allowedTools "WebSearch,WebFetch" (timeout 600s)

執行：
  python tools/macro_compass_report.py [--no-opus] [--no-second] [--no-council]
"""
from __future__ import annotations

import argparse
import html as _htmlmod
import json
import logging
import os
import subprocess
import sys
import threading
from datetime import datetime
from pathlib import Path
from typing import Optional

import pandas as pd

logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')
logger = logging.getLogger(__name__)

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO))

from claude_cli import WEB_EFFORT, WEB_MODEL, run_claude  # noqa: E402
from macro_field_glossary import label, label_with_code  # noqa: E402
from report_library import notify_report_saved  # noqa: E402

DATA = REPO / "data"
OUT_DIR = DATA / "macro_reports"
OUT_DIR.mkdir(parents=True, exist_ok=True)

CLAUDE_OPUS_TIMEOUT = 7200  # 2026-06-16 放寬至 2 小時 (原 600s 太短)
CLAUDE_SONNET_TIMEOUT = 600   # council 統整
CLAUDE_SECOND_TIMEOUT = 900   # 研究員 B 第二視角（承接原 Gemini 槽位的 900s）


# ============================================================
#  資料收集
# ============================================================

def _safe_read_parquet(path: Path) -> Optional[pd.DataFrame]:
    if not path.exists():
        return None
    try:
        return pd.read_parquet(path)
    except Exception as e:
        logger.warning("read failed %s: %s", path, e)
        return None


def _format_series_summary(df: pd.DataFrame, col: str, n_recent: int = 30) -> str:
    """格式化一個 column 的近 30 天 summary。"""
    if df is None or df.empty or col not in df.columns:
        return f"  {col}: N/A"
    s = df[col].dropna()
    if s.empty:
        return f"  {col}: N/A"
    last = s.iloc[-1]
    n = min(n_recent, len(s))
    recent = s.tail(n)
    p_now = (s <= last).mean() * 100  # 全期百分位
    return (f"  {label_with_code(col)}: 當前 {last:.4g} "
            f"(全期百分位 {p_now:.0f}%；"
            f"近{n}天 min={recent.min():.4g} max={recent.max():.4g} "
            f"avg={recent.mean():.4g})")


def collect_context() -> str:
    """組裝給 LLM 的完整 panel context。"""
    lines = [
        "=" * 70,
        f"市場日期：{datetime.now().strftime('%Y-%m-%d %H:%M')}",
        "=" * 70,
        "格式說明：每列為「中文正式名稱 [程式變數名]: 當前值 (全期百分位；近N期區間)」。",
        "全期百分位 = 該指標在全部歷史中的位置 (0%=史上最低，100%=史上最高)。",
        "請以中文名稱判讀語意；[方括號內] 為程式變數名，可用於 trigger 條件引用。",
        "",
    ]

    # FRED macro
    fred = _safe_read_parquet(DATA / "macro" / "fred_panel.parquet")
    lines.append("### A. 國際 macro / 信用 / 流動性 (FRED, 2010-2026)")
    if fred is not None and not fred.empty:
        fred = fred.sort_values('date').reset_index(drop=True)
        lines.append(f"資料日期 last={fred['date'].iloc[-1]}")
        for col in ['hy_oas', 'hy_oas_rank', 'ccc_oas', 'ccc_oas_rank',
                    'yield_curve_10y_2y', 'yield_curve_10y_3m',
                    'dxy_close', 'dxy_chg_4w', 'usdjpy_close', 'usdjpy_chg_4w', 'usdtwd_close',
                    'vix_close', 'chicago_nfci', 'chicago_anfci', 'st_louis_fsi',
                    'us_durable_yoy', 'us_unemployment_rate', 'us_initial_claims',
                    'us_consumer_sentiment', 'sp500_close', 'fed_bs_trillion', 'fed_bs_chg_4w',
                    'net_liquidity_bil', 'net_liquidity_chg_4w', 'rrp_balance', 'tga_balance', 'sofr',
                    'iorb', 'sofr_iorb_spread', 'bank_reserves', 'bank_reserves_chg_4w',
                    'us_real_yield_10y', 'us_real_yield_10y_chg_4w', 'us_breakeven_10y',
                    'ig_oas', 'ig_oas_rank']:
            lines.append(_format_series_summary(fred, col))
    else:
        lines.append("  (尚未建立 - 執行 tools/fetch_fred_macro.py)")
    lines.append("")

    # Valuation (Buffett US/TW) -- 專案 IC 最強單一特徵 (buffett_indicator_us 60d IC -0.371)
    val = _safe_read_parquet(DATA / "macro" / "valuation_panel.parquet")
    lines.append("### B. 估值 (S&P 500 指數／GDP、加權指數位階、台股 PE/PB/殖利率, 2011-2026)")
    if val is not None and not val.empty:
        val = val.sort_values('date').reset_index(drop=True)
        lines.append(f"資料日期 last={val['date'].iloc[-1]}")
        for col in ['buffett_indicator_us', 'buffett_rank_us', 'buffett_indicator_tw',
                    'buffett_rank_tw', 'tw_market_pe', 'tw_market_pb', 'tw_market_yield',
                    'tw_earnings_yield']:
            lines.append(_format_series_summary(val, col))
    else:
        lines.append("  (尚未建立 - 執行 tools/build_valuation_panel.py)")
    lines.append("")

    # B2. 台積電(2330)月營收 — 指數權重 ~30%, 基本面背景 (2026-06-14 補資料缺口 #1)
    # 即時 fetch (RevenueTracker 內建快取)；月頻單股, 非歷史 panel 故無百分位
    lines.append("### B2. 台積電(2330)月營收 (指數權重 ~30%, 基本面背景)")
    try:
        from dividend_revenue import RevenueTracker
        _tsmc = RevenueTracker().get_monthly_revenue('2330', months=24)
        if _tsmc is not None and not _tsmc.empty and 'year_month' in _tsmc.columns:
            _r = _tsmc.dropna(subset=['year_month']).sort_values('year_month').reset_index(drop=True)
            _last = _r.iloc[-1]
            lines.append(f"資料月份 last={_last['year_month']}")
            lines.append(
                f"  單月營收 [tsmc_rev]: {_last['revenue'] / 1e8:.0f} 億元 "
                f"(YoY [tsmc_rev_yoy] {_last['yoy_pct']:+.1f}% / MoM {_last['mom_pct']:+.1f}%)")
            lines.append(
                f"  年初至今累計營收 YoY [tsmc_rev_cum_yoy]: {_last['cumulative_yoy_pct']:+.1f}%")
            _trend = _r.tail(6)
            _t = " / ".join(f"{row['year_month']} {row['yoy_pct']:+.0f}%"
                            for _, row in _trend.iterrows())
            lines.append(f"  近6月單月 YoY 趨勢: {_t}")
        else:
            lines.append("  (台積電營收暫無資料)")
    except Exception as e:
        logger.warning("TSMC revenue fetch failed: %s", e)
        lines.append("  (台積電營收 fetch 失敗)")
    lines.append("")

    # Breadth
    breadth = _safe_read_parquet(DATA / "breadth" / "tw_breadth.parquet")
    lines.append("### C. 台股市場廣度 (1548 檔聚合, 2006-2026)")
    if breadth is not None and not breadth.empty:
        breadth = breadth.sort_values('date').reset_index(drop=True)
        lines.append(f"資料日期 last={breadth['date'].iloc[-1]}")
        for col in ['advances', 'declines', 'adl', 'mcclellan_oscillator',
                    'up_down_vol_ratio', 'breadth_thrust_10d', 'new_high_minus_low',
                    'new_highs_52w', 'new_lows_52w', 'pct_above_50dma', 'pct_above_200dma',
                    'avg_correlation_20d', 'return_dispersion_20d']:
            lines.append(_format_series_summary(breadth, col))
    else:
        lines.append("  (尚未建立 - 執行 tools/build_tw_breadth.py)")
    lines.append("")

    # Systemic chip
    sys_chip = _safe_read_parquet(DATA / "macro" / "systemic_chip.parquet")
    lines.append("### D. 機構撤退訊號 / Systemic Chip (含指數價位 twii_close + 外資台指期 OI, 2016-2026)")
    if sys_chip is not None and not sys_chip.empty:
        sys_chip = sys_chip.sort_values('date').reset_index(drop=True)
        lines.append(f"資料日期 last={sys_chip['date'].iloc[-1]}")
        for col in ['twii_close', 'twii_dist_ma20', 'twii_dist_ma50', 'twii_dist_ma200',
                    'sbl_total', 'foreign_holding_avg', 'foreign_holding_chg_4w',
                    'sbl_change_4w_pct', 'margin_to_index_ratio', 'margin_ratio_z_252d',
                    'short_to_long_ratio', 'margin_to_mktcap_pct', 'margin_mktcap_z_252d',
                    'margin_maintenance_pct',
                    'pcr_oi', 'foreign_net_oi', 'foreign_fut_net_chg_4w',
                    'foreign_investor_net', 'foreign_cum_5d', 'foreign_cum_20d',
                    'trust_buy_streak', 'trust_net', 'trust_5d_zscore', 'option_top1_concentration']:
            lines.append(_format_series_summary(sys_chip, col))
        last = sys_chip.iloc[-1]
        # 指數均線「絕對點位」供報告引用具體 trigger price（乖離率上方 col 已給）
        if all(c in sys_chip.columns for c in ['twii_ma20', 'twii_ma50', 'twii_ma200']):
            lines.append(f"  指數均線點位 (trigger price 參考): MA20={last.get('twii_ma20'):.0f} "
                         f"/ MA50={last.get('twii_ma50'):.0f} / MA200={last.get('twii_ma200'):.0f} "
                         f"(現價 twii_close={last.get('twii_close'):.0f})")
        group_names = {'a': '外資撤退', 'b': '籌碼鬆動', 'c': '投信動能',
                       'd': '期權對沖', 'e': 'ETF流動'}
        flag_parts = []
        for g in ['a', 'b', 'c', 'd', 'e']:
            fl = last.get(f'group_{g}_flag')
            rs = last.get(f'group_{g}_reason', '') or ''
            flag_parts.append(f"{g.upper()}.{group_names[g]}={fl}"
                              + (f" ({rs})" if rs else " (driver 未填/stub)"))
        lines.append("  風險燈號 (low/mid/high): " + " | ".join(flag_parts))
    else:
        lines.append("  (尚未建立 - 執行 tools/build_systemic_chip_panel.py)")
    # 台指期基差 + 台指期(全)夜盤 (live TAIFEX；real-time 快訊號，不存歷史故無百分位)
    try:
        from taifex_data import TAIFEXData
        _tfx = TAIFEXData()
    except Exception as e:
        _tfx = None
        logger.warning("TAIFEXData init failed: %s", e)
    if _tfx is not None:
        try:
            _b = _tfx.get_futures_basis()
            if _b and _b.get('futures_price'):
                lines.append(
                    f"  台指期基差 (正逆價差, 即時): {_b.get('basis'):+.1f} 點 "
                    f"({_b.get('basis_pct'):+.3f}%) — 期 {_b.get('futures_price'):.0f} vs 現貨 "
                    f"{_b.get('spot_price'):.0f}；正價差=偏多/逆價差=避險情緒升")
        except Exception as e:
            logger.warning("futures basis fetch failed: %s", e)
        try:
            # 台指期(全)：夜盤 (盤後時段 15:00~次日05:00)
            # mis.taifex 即時 (2026-06-11)：進行中=最新成交價，收盤後=該時段收盤
            # 漲跌基準 night_base=日盤結算 → 直接是夜盤 gap，預示次一交易日開盤跳空
            _q = _tfx.get_full_session_quote()
            if _q and _q.get('night_close'):
                _state = '盤中' if _q.get('night_live') else '收盤'
                _base = _q.get('night_base') or _q.get('day_settle')
                lines.append(
                    f"  台指期(全) 夜盤{_state} (即時): {_q.get('night_close'):.0f} "
                    f"({_q.get('night_chg') or 0:+.0f} 點 / {_q.get('night_chg_pct') or 0:+.2f}% "
                    f"vs 日盤結算 {_base:.0f})"
                    f" — 夜盤更新 {_q.get('night_date')} {_q.get('night_time') or ''}；"
                    f"夜盤大幅偏離日盤結算=隔夜訊號，預示次一交易日開盤跳空方向")
        except Exception as e:
            logger.warning("full session quote fetch failed: %s", e)
    lines.append("")

    # Banner risk
    try:
        from market_banner import _get_banner_data
        banner = _get_banner_data()
        risk = (banner or {}).get('risk_score', {}) or {}
        if risk.get('composite') is not None:
            lines.append("### E. Banner 綜合風險 (v3 calibration, 2002-2026)")
            lines.append(f"  {label('composite')}={risk.get('composite'):.1f} zone={risk.get('zone')}")
            for sig, info in (risk.get('breakdown') or {}).items():
                rk = info.get('rank')
                rk_s = f"{rk:.1f}" if isinstance(rk, (int, float)) else rk
                lines.append(f"  {label_with_code(sig)}: rank={rk_s} weight={info.get('weight')}")
            lines.append("")
    except Exception as e:
        logger.warning("banner data fetch failed: %s", e)

    # ETF flows / 風險偏好 (tlt_spy_ratio 是最佳短 lead, 60d IC +0.317 lag=3d)
    etf = _safe_read_parquet(DATA / "macro" / "etf_flows.parquet")
    lines.append("### F. ETF 流動 / 風險偏好 (HYG/LQD/TLT/SPY/MOVE/EEM, 2011-2026)")
    if etf is not None and not etf.empty:
        etf = etf.sort_values('date').reset_index(drop=True)
        lines.append(f"資料日期 last={etf['date'].iloc[-1]}")
        for col in ['tlt_spy_ratio', 'tlt_spy_chg_4w', 'hyg_to_lqd_ratio', 'hyg_to_lqd_chg_4w',
                    'hyg_dollar_flow_z_252d', 'move_close', 'move_z_252d',
                    'eem_to_spy_ratio', 'eem_to_spy_chg_4w',
                    'copper_gold_ratio', 'copper_gold_chg_4w', 'cl_close', 'cl_chg_4w']:
            lines.append(_format_series_summary(etf, col))
    else:
        lines.append("  (尚未建立 - 執行 tools/fetch_etf_flows.py)")
    lines.append("")

    # Vol complex (VIX 期限結構 + skew) -- spot VIX 之外的高品質壓力擇時訊號
    volc = _safe_read_parquet(DATA / "sentiment" / "vol_complex_history.parquet")
    lines.append("### G. VIX 期限結構 + skew (vol complex, 2007-2026)")
    if volc is not None and not volc.empty:
        volc = volc.sort_values('date').reset_index(drop=True)
        lines.append(f"資料日期 last={volc['date'].iloc[-1]}")
        for col in ['vix', 'vix3m', 'vix_vix3m_ratio', 'vvix', 'skew', 'ovx']:
            lines.append(_format_series_summary(volc, col))
    else:
        lines.append("  (尚未建立 - 執行 tools/archive_vol_complex.py)")
    lines.append("")

    # Sentiment 既有
    pcr = _safe_read_parquet(DATA / "sentiment" / "pcr_history.parquet")
    if pcr is not None and not pcr.empty:
        pcr = pcr.rename(columns={raw: label for raw, label in
                                  [('pc_ratio_oi', 'pcr_oi'), ('pc_ratio_volume', 'pcr_volume')]
                                  if label not in pcr.columns}).sort_index()
        lines.append("### H. 情緒/期權 (pcr_history)")
        for col in ['pcr_oi', 'pcr_volume']:
            if col in pcr.columns:
                lines.append(_format_series_summary(pcr, col))
        lines.append("")

    # 最後 7 天 trend table (表頭用精簡中文，避免表格過寬)
    trend_hdr = {
        'date': '日期', 'advances': '上漲家數', 'declines': '下跌家數',
        'mcclellan_oscillator': '麥克連', 'new_high_minus_low': '新高減新低',
        'hy_oas': 'HY利差', 'yield_curve_10y_2y': '殖利率10Y-2Y',
        'vix_close': 'VIX', 'dxy_close': '美元指數',
        'twii_close': '加權指數', 'foreign_net_oi': '外資期淨OI(口)',
    }
    lines.append("### I. 近 7 個交易日重點指標 trend")
    if breadth is not None:
        last7 = breadth.tail(7)[['date', 'advances', 'declines', 'mcclellan_oscillator',
                                  'new_high_minus_low']].rename(columns=trend_hdr).to_string(index=False)
        lines.append("廣度:")
        lines.append(last7)
        lines.append("")
    if fred is not None:
        last7 = fred.tail(7)[['date', 'hy_oas', 'yield_curve_10y_2y',
                              'vix_close', 'dxy_close']].rename(columns=trend_hdr).to_string(index=False)
        lines.append("Macro:")
        lines.append(last7)
    if sys_chip is not None and 'twii_close' in sys_chip.columns:
        cols = [c for c in ['date', 'twii_close', 'foreign_net_oi'] if c in sys_chip.columns]
        last7 = sys_chip.tail(7)[cols].rename(columns=trend_hdr).to_string(index=False)
        lines.append("")
        lines.append("指數價位 / 外資台指期淨 OI:")
        lines.append(last7)

    # Leadership / 跨市場領先 (SOX/Nasdaq 位階+相對強弱 + TSM ADR 溢價) -- 窄幅
    # 領漲 regime 下「領頭羊鬆動」的早期裂痕警報 (informational, 1 日 lead)
    lead = _safe_read_parquet(DATA / "macro" / "leadership_panel.parquet")
    lines.append("")
    lines.append("### J. 領頭羊 / 跨市場領先 (SOX/Nasdaq 絕對位階+相對強弱 + TSM ADR 溢價, informational)")
    if lead is not None and not lead.empty:
        lead = lead.sort_values('date').reset_index(drop=True)
        lines.append(f"資料日期 last={lead['date'].iloc[-1]}")
        for col in ['sox_to_twii_ratio', 'sox_rs_chg_4w', 'nasdaq_rs_chg_4w',
                    'tsm_adr_premium_pct',
                    'sox_close', 'sox_chg_1d',
                    'sox_dist_ma20', 'sox_dist_ma50', 'sox_dist_ma200',
                    'nasdaq_close', 'nasdaq_chg_1d',
                    'nasdaq_dist_ma20', 'nasdaq_dist_ma50', 'nasdaq_dist_ma200']:
            lines.append(_format_series_summary(lead, col))
        _ll = lead.iloc[-1]
        # 美指數均線「絕對點位」(乖離率上方 col 已給；點位供引用 trigger level)
        if all(c in lead.columns for c in ('sox_ma50', 'sox_ma200', 'nasdaq_ma50', 'nasdaq_ma200')):
            lines.append(f"  美指數均線點位: SOX MA50={_ll.get('sox_ma50'):.0f} "
                         f"/ MA200={_ll.get('sox_ma200'):.0f} (現價 {_ll.get('sox_close'):.0f})；"
                         f"Nasdaq MA50={_ll.get('nasdaq_ma50'):.0f} "
                         f"/ MA200={_ll.get('nasdaq_ma200'):.0f} (現價 {_ll.get('nasdaq_close'):.0f})")
    else:
        lines.append("  (尚未建立 - 執行 tools/build_leadership_panel.py)")

    # 台灣總經/基本面領先指標 (國發會 LEI, 月頻) -- 補「面板零台灣基本面」缺口；
    # 月頻=改善 1-3 月基本面背景，非 1-4 週戰術預警，請勿當近端領先訊號
    lei = _safe_read_parquet(DATA / "macro" / "tw_lei_panel.parquet")
    lines.append("")
    lines.append("### K. 台灣總經/基本面領先指標 (國發會 LEI, 月頻, 慢速領先 1-3 月)")
    if lei is not None and not lei.empty:
        if lei.index.name == 'date':
            lei = lei.reset_index()
        if 'date' in lei.columns:
            lei = lei.sort_values('date').reset_index(drop=True)
            lines.append(f"資料月份 last={pd.to_datetime(lei['date'].iloc[-1]).date()}")
        for col in ['lei_composite', 'leading_export_order_idx', 'leading_m1b',
                    'leading_semi_equip_import']:
            lines.append(_format_series_summary(lei, col))
        lines.append("  註：月頻慢速領先（改善 1-3 月基本面背景，非 1-4 週戰術預警）；"
                     "外銷訂單為「動向指數」(>50=擴張) 而非訂單金額 YoY")
    else:
        lines.append("  (尚未建立 - 執行 tools/fetch_tw_lei_panel.py)")

    return "\n".join(lines)


# ============================================================
#  Prompt 組裝
# ============================================================

# 方案 B (2026-06-22)：fmt="json" 用的 schema。Claude 出此 JSON -> 本地模板渲染 HTML。
# 欄位與 _render_macro_template / render_macro_html_from_json 必須對齊（改一處要改兩處）。
MACRO_JSON_SCHEMA = """```typescript
{
  schema_version: "macro-1.0",
  meta: {
    generated_at: string,   // "YYYY-MM-DD HH:MM"，用【資料面板】開頭的市場日期
    panel_date: string,     // 面板骨幹截止日（多數 panel 的 last date，如 "2026-06-18"）
    live_date: string,      // 你上網查證當天日期
    risk_level: "危機"|"嚴重"|"警戒"|"留意"|"安全",  // 5 階燈號，明確選一
    risk_score: number|null,  // Banner v3 綜合風險 0-100（面板 E 區塊有則填，無填 null）
    risk_zone: string|null,   // Banner zone（如 "yellow"），無填 null
    has_user_focus: boolean,  // 是否有 [USER_FOCUS]
    user_focus_summary: string|null  // 有 focus 時你對該焦點的回應摘要(60-200字含具體數字)，無填 null
  },
  tone: {                   // 第1段 當前風險定調
    one_liner: string,      // 一句話定調（50字內）
    rationale: string|null, // 為何選這級燈號的補充（40-120字），無填 null
    drivers: [              // 主要驅動訊號 top 3（必 3 筆，依重要性）
      { rank: number,       // 1|2|3
        title: string,      // 短標題（10-20字）
        direction: "bull"|"bear"|"warn"|"neutral",  // bull=偏多 bear=偏空 warn=警示 neutral=中性
        detail: string,     // 數據敘事（含 panel 具體數字+百分位），60-150字
        why: string }       // 為何重要（含領先性分類引用），40-120字
    ]
  },
  scenarios: [              // 第2段 1-4週情境推演，必 3 筆、順序 base/bear/bull、機率加總≈100
    { kind: "base"|"bear"|"bull",
      probability: number,  // 機率 %（純數字 0-100）
      headline: string,     // 情境標題（10-20字）
      narrative: string,    // 會發生什麼（含可定價的指數點位區間），80-200字
      triggers: string }    // 觸發條件（優先押真領先指標），40-150字
  ],
  cross_validation: {       // 第3段 訊號交叉驗證
    confirmations: [ { label: string, text: string } ],          // 互相印證（共振），1-4 條
    conflicts: [ { signal: string, interpretation: string } ],   // 彼此衝突，1-5 列
    false_positives: [ { text: string,                           // 假警報，2-6 條
                         risk_level: "高"|"中高"|"中"|"低"|"反向" } ]  // 反向=台股IC驗證反向(如SKEW)
  },
  playbook: {               // 第4段 操作建議 (informational SOP-14)
    position_range: string, // 部位水位區間（如 "5-7 成"）
    hedging: string,        // 避險工具建議（PUT/反向ETF/現金），40-150字
    entry_levels: [         // 進場/觀察條件，盡量給具體點位，3-6 列
      { scenario: string,   // 如 "追高區"/"第一支撐"/"轉守訊號"
        level: string,      // 加權點位或 indicator level（如 "44,623 (MA20)"、"> 46,465"）
        action: string,     // 動作（如 "破則減至5成"）
        direction: "bull"|"bear"|"neutral" }
    ],
    note: string|null       // 補充觀察點（如夜盤指引失真提醒），無填 null
  },
  freshness: {              // 第5段 資料時效校正與本週前瞻催化（真正價值，務必紮實）
    panel_corrections: [    // 面板舊值→live 校正，無校正則 [] 並設 all_consistent=true
      { item: string,       // 項目（如 "VIX"/"密大消費信心"）
        panel_value: string,// 面板值含日期（如 "17.68〔6/12〕"）；面板無此欄填 "—"
        live_value: string, // live 校正值含日期
        source: string }    // 來源／日期
    ],
    all_consistent: boolean,// 面板與 live 全一致時 true
    catalysts: [            // 未來 1-2 週催化，2-8 列
      { date: string,       // 日期（如 "6/26"/"持續"）
        event: string, expectation: string, impact: string,
        direction: "bull"|"bear"|"warn"|"neutral" }
    ],
    revision: string|null   // 查證是否改變第1段定調/第2段機率的說明，無填 null
  },
  sources: [ { label: string, url: string } ]  // 面板外查證來源，0-12 筆，url 需 http(s) 開頭
}
```"""


def build_prompt(context: str, fmt: str = "html", user_focus: Optional[str] = None) -> str:
    """組裝報告 prompt。

    fmt='html'   ：本地 LLM pipeline 用（要求輸出 HTML body 內嵌 iframe）。
    fmt='md'     ：使用者複製到 claude.ai 用（要求輸出 Markdown，網頁端較好讀）。
    fmt='webpage'：使用者複製到 claude.ai 用（要求輸出單檔自包含 HTML 網頁，
                   可當 Artifact 預覽 + 下載，再貼回報告庫）。
    各版段落內容相同，只有標題語法 + 輸出格式指示不同。
    """
    if fmt == "webpage":
        directive = (
            "請產出一份「總經大盤風向研究報告」，並輸出**一個自包含的完整 HTML 網頁**"
            "（完整 `<!DOCTYPE html>` ... `</html>`，所有樣式用 inline `<style>`，"
            "深色主題、卡片式排版、可直接用瀏覽器開啟、也能在 claude.ai Artifact 預覽）。"
            "內容必須包含以下五段：")
        def H(n, t):
            return f"<h2>{n}. {t}</h2>"
        out_fmt_rule = ("- 用台灣繁體中文\n"
                        "- **只輸出 HTML 本身**，HTML 前後不要加任何說明文字、不要包 markdown code fence\n"
                        "- 深色主題（背景 #0a0f1e、文字 #e2e8f0），標題/卡片清楚分區，行動裝置也可讀")
    elif fmt == "json":
        # 方案 B：Claude 只出 schema JSON，HTML 由本地模板渲染（不要 Claude 生 HTML）
        directive = (
            "請產出一份「總經大盤風向研究報告」，**只輸出一個嚴格符合下方 JSON Schema 的 JSON 物件**。"
            "以下五段是報告必須涵蓋的內容，請把對應內容填入 schema 各欄位"
            "（敘事欄位為純文字，不要寫 HTML 標籤；數字含單位/百分位直接寫進字串，"
            "例 +44.16%、44,623 (MA20)、29.25倍）：")

        def H(n, t):
            return f"### 第 {n} 段：{t}"
        out_fmt_rule = (
            "- 用台灣繁體中文\n"
            "- **只輸出 JSON 本身**：第一個字元必為 { 、最後一個字元必為 } ；"
            "禁止 markdown 程式碼圍欄、禁止 JSON 前後任何說明文字\n"
            "- 敘事欄位純文字（模板會自動套色，勿自行寫 <span> 等 HTML）\n"
            "- 嚴格符合下列 JSON Schema（欄位名與巢狀結構不可更動；缺資料填 null 或 []）：\n\n"
            + MACRO_JSON_SCHEMA)
    elif fmt == "md":
        directive = ("請產出一份「總經大盤風向研究報告」，用 **Markdown** 表達"
                     "（## 主標 / ### 次標 / 段落 / `-` 條列），內容必須包含以下五段：")
        def H(n, t):
            return f"## {n}. {t}"
        out_fmt_rule = "- 用台灣繁體中文，Markdown 格式輸出"
    else:
        directive = ("請產出一份「總經大盤風向研究報告」，內容必須包含以下五段"
                     "（用 HTML <h2>/<h3>/<p>/<ul> 表達，最後輸出整段乾淨的 HTML body 即可，"
                     "不要 <html>/<head>/<body> wrapper）：")
        def H(n, t):
            return f"<h2>{n}. {t}</h2>"
        out_fmt_rule = "- 用台灣繁體中文"

    # 使用者補充關注 / 提問 (2026-06-16)：注入 [USER_FOCUS]，要求報告敘事優先回應（不得編造數字）
    user_focus_block = ""
    user_focus_note = ""
    if user_focus and user_focus.strip():
        uf = user_focus.strip()
        user_focus_block = f"\n\n【使用者補充關注 / 提問 [USER_FOCUS]】\n{uf}"
        user_focus_note = (
            "\n\n⭐ **使用者補充關注 / 提問 [USER_FOCUS]**：請在報告敘事（風險定調 / 情境推演 / "
            "訊號交叉驗證 / 操作建議）中**優先回應**使用者的關注；若需面板外的即時資訊，依【上網查證指示】"
            "上網查證並附來源與日期。⚠️ 這是『關注方向』非事實來源：**不得**據此編造數字、不得違反"
            "『面板權威序列以面板為準』規則；使用者若提供主觀看法（如自訂點位 / 多空預期），須客觀查證後"
            "在報告中評述，不可直接當結論寫入。")

    return f"""你是一位資深總體經濟與量化研究員。以下是台股 + 美股大盤的**結構/歷史資料面板（量化分析骨幹）**。請以此面板為量化底稿，並**依下方【上網查證指示】主動上網**補充面板結構上拿不到的即時值與事件催化（本報告採 hybrid：面板骨幹 + 網路即時/事件層）。

【資料面板】
{context}{user_focus_block}

【面板權威序列清單 — 以下為面板已涵蓋的結構型序列，請以面板數值為準，不要用網路數字覆蓋或重新查證（這些網路抓反而較不可靠）】
上方面板 A-K 已涵蓋：
- 美國 macro/信用/流動性：HY OAS、CCC 級 OAS、IG 投資級公司債 OAS(BAMLC0A0CM)、殖利率曲線(10Y-2Y/10Y-3M)、DXY、USDJPY、USDTWD、VIX、芝加哥 NFCI/ANFCI、聖路易 FSI、失業率/初請/消費信心/耐久財、Fed 資產負債表、RRP/TGA/SOFR + 淨流動性(net_liquidity)、銀行存準餘額(WRESBAL)、IORB + SOFR-IORB 利差、10年實質殖利率(DFII10)、10年通膨預期 breakeven(T10YIE)
- 估值：S&P 500 指數／GDP 代理值與百分位、台股加權指數與百分位、台股大盤 PE/PB/殖利率、盈餘殖利率(1/PE)
- 台股廣度：漲跌家數、ADL、McClellan、上漲量/下跌量比、廣度衝力、52週新高低、站上 50/200 日均線比例、個股平均相關性/報酬離散度(20日)
- 機構/籌碼：借券餘額、融資/指數比 z-score、券資比、PCR-OI/Volume、外資台指期淨 OI、外資持股、外資現貨日買賣超(當日+5/20日累積)、投信買賣超、選擇權集中度
- 風險偏好/波動：HYG/LQD、長債/股票比(TLT/SPY)、MOVE、EEM/SPY、VIX 期限結構(VIX3M)、SKEW、VVIX、OVX、銅金比(HG/GC,成長代理)、原油價格(CL=WTI)
- 加權指數位階：twii_close + 20/50/200 日均線及乖離率（含近 7 日 trend）、台指期基差(即時正逆價差)、台指期(全)夜盤收盤+隔夜 gap(即時)
- 領頭羊/跨市場：費城半導體 SOX + 那斯達克 各自的收盤/1日漲跌/20/50/200日均線乖離率、SOX 與 Nasdaq 對台股相對強弱(4週變化)、TSM ADR 對 2330 隔夜溢價
- 台灣總經/基本面領先指標(月頻)：國發會 LEI 綜合指數、外銷訂單動向指數、M1B、半導體設備進口值、台積電(2330)月營收(單月 YoY + 年初至今累計 YoY，指數權重 ~30%)（註：外銷訂單為「動向指數」非訂單金額 YoY）
→ 以上結構序列**以面板為準**。但面板結構上拿不到下列兩類，**請務必上網查證補上**（hybrid 重點）：
（1）**校正會落後的快速值**（面板取自排程，盤後/即時值會落後）：VIX（面板取自 FRED，晚約 1 個交易日）、美國密大消費信心（月頻，面板可能落後 1-2 個月，查最新終值+初值）、各主要指數**距近 1 個月高點的回檔幅度%**（面板無此欄：TWII / S&P500 / SOX）。查到 live 值與面板不符時**以 live 為準**，並於第 5 段標註（面板舊值→live 新值＋來源＋日期）。
（2）**未來 1-2 週經濟行事曆與突發催化**（面板完全沒有，是最關鍵的前瞻盲點）：美國 CPI/PPI 最新印出值、FOMC 與各國央行（含日本央行）利率決議的**日期與市場預期**、重大地緣事件、權值股（台積電/輝達/博通等）財報或重大利空。
網路引用的數字/事件**務必附來源與日期**；面板已涵蓋的結構序列**不要**上網重抓。

【已評估、無免費源 / 付費 / IC 否決 — 上網時不必再找這些（已決定不補，非缺口）】
- 盈餘上修/下修廣度：TEJ/IBES 付費
- CDX HY/IG 信用違約交換：付費(Markit/Bloomberg)；HY OAS + CCC OAS 已為免費 proxy
- 台股 ERP：TW 10年公債無免費 daily 源(FRED/yfinance/TPEx/FinMind 皆無或付費)，已改呈現盈餘殖利率(1/PE) 供自行對照公債，勿再要求補 ERP
- SKEW 當崩盤擇時 gate：台股 IC 驗證為反向(高 SKEW→反而跌少)，僅 informational，勿建議當預警門檻
- 北向資金 / 韓國半導體相對強弱：已評估，前者資料源跳過、後者效益不足
- VIX 前月期貨 roll (VX1/VX2)：VIX/VIX3M 期限結構已覆蓋且經 IC 驗證(vix_vix3m_ratio 是唯一 marginal-pass 的 vol 訊號)；VX1/VX2 與之高度相關、增量低，且 vol_complex 多數 vol 訊號台股 IC FAIL
- CNH/CNY 即期匯率：已做 IC 驗證 vs TWII = marginal/fail（線性 |IC|=0.04<0.10、sign 跨期間反轉、去除 2018+2022 事件後 IC 崩 62%）；僅極端尾端(RMB 急貶)對台股崩跌有凸性但 fragile；且真 offshore CNH 無免費 daily 源(yfinance CNH=X 壞、FRED DEXCHUS 阻塞，只剩 onshore CNY proxy)。不採用

【指標領先性分類（本系統已做 IC 驗證，請據此區分「預警」與「確認」）】
- 真領先（1-4 週 lead，可作預警）：S&P 500 指數／GDP 代理值(~10d)、長債/股票比 TLT/SPY(~3d)、美耐久財 YoY(~1d)、聖路易 FSI(~12d)、融資比 z-score(~13d)、外資持股 4 週變化(~16d)
- 同步（lag≈0，只能「確認」當下狀態，不可當「即將發生」的領先訊號）：VIX、殖利率曲線、漲跌家數、McClellan、ADL、廣度衝力、PCR
- 慢速領先（30-60d）：HY OAS、台股加權指數位階、Fed 資產負債表
- 未經 IC 驗證（informational，僅供研判背景，勿當成已驗證的領先訊號）：SOX/Nasdaq 位階與對台股相對強弱、TSM ADR 溢價、台指期(全)夜盤隔夜 gap、外資現貨流量、SKEW/VVIX/OVX、機構撤退 A-E 燈號（註：SKEW 在台股經 IC 驗證為反向，高 SKEW 不等於跌深）
→ 情境推演的觸發條件請優先押在「真領先」指標；同步指標只用來描述當下，不要寫成預測未來的領先警訊。

【任務】
{directive}{user_focus_note}

{H(1, "當前風險定調")}
- 5 階燈號：危機/嚴重/警戒/留意/安全 -- 給出明確選一
- 一句話定調 (50 字內)
- 主要驅動訊號 top 3 (依重要性排序，每條附「為何重要」)

{H(2, "1-4 週情境推演")}
- Scenario A (基本情境，機率 % 估計)：什麼會發生 + 觸發條件
- Scenario B (悲觀情境)：同上
- Scenario C (樂觀情境)：同上

{H(3, "訊號交叉驗證")}
- 哪些訊號互相印證？(例：HY OAS 高 + 廣度轉弱 + SBL 增 = 多重共振)
- 哪些訊號彼此衝突？怎麼解讀？
- 每個訊號的 false positive 風險 (歷史上幾次假警報？)

{H(4, "操作建議 (informational only, SOP-14)")}
- 部位水位建議區間（如 5-7 成）
- 避險工具建議（PUT / 反向 ETF / 提高現金）
- 進場/觀察條件：面板已含加權指數價位 twii_close（含近 7 日 trend），請盡量給「具體指數點位區間」（例如跌破/站上某點位）；確實無資料可定價處（如均線）再以 indicator level 表達
- 強調這是 informational tier，非自動 portfolio rebalance gate

{H(5, "資料時效校正與本週前瞻催化（上網查證結果）")}
- **面板時效校正**：列出上網後校正過的面板數值 — 哪個面板值已過時、live 最新值、來源與日期（例：VIX 面板 19.44〔6/11〕→ live 17.68〔6/12〕；密大消費信心面板 49.8〔4月〕→ 最新終值/初值）。沒有需要校正的也明說「面板與 live 一致」。
- **本週前瞻催化（未來 1-2 週）**：日期 ＋ 事件 ＋ 市場預期 ＋ 對台股可能影響（例：6/17 FOMC、最新 CPI 印出、各國央行決議、地緣、權值股財報/利空）。
- 若以上查證**改變了第 1 段風險定調或第 2 段情境機率**，明確說明如何調整。

【輸出規範】
{out_fmt_rule}
- 數字精準到小數點 2 位
- 文字嚴謹但不過度套話，避免空話
- 必須引用 panel 的具體數字（不能說「市場可能波動」這種空話）
- 第 5 段是真正的價值，不要敷衍
"""


def export_prompt(fmt: str = "md") -> Path:
    """只組 prompt 不呼叫任何 LLM，寫檔供使用者複製到 claude.ai 自行產生報告。
    （2026-05-30：避免本地 Opus CLI 消耗 Agent SDK Credit。）"""
    context = collect_context()
    prompt = build_prompt(context, fmt="md")  # claude.ai 端用 markdown 輸出較好讀
    if fmt == "json":
        out_path = OUT_DIR / "latest_prompt.json"
        out_path.write_text(json.dumps(
            {"generated_at": datetime.now().isoformat(timespec="seconds"),
             "panel_context": context,
             "report_prompt": prompt},
            ensure_ascii=False, indent=2), encoding="utf-8")
    else:
        out_path = OUT_DIR / "latest_prompt.md"
        out_path.write_text(prompt, encoding="utf-8")
    logger.info("Prompt exported (%s, %d chars) -> %s", fmt, len(prompt), out_path)
    return out_path


# ============================================================
#  CLI 呼叫
# ============================================================

def call_claude_opus(prompt: str) -> tuple[bool, str]:
    """呼叫 Claude Opus CLI（最新 Opus + effort max，見 claude_cli.WEB_MODEL / WEB_EFFORT）。"""
    logger.info("Calling Claude Opus (timeout=%ds)...", CLAUDE_OPUS_TIMEOUT)
    try:
        result = run_claude(
            prompt, model=WEB_MODEL, effort=WEB_EFFORT,
            # 2026-06-22: "*" 會讓 Opus 把「輸出 HTML 網頁」當 agentic 任務、自己用 Write
            # 寫檔到 data/macro_reports/，stdout 只回摘要 -> 驗證找不到 <html> 而失敗。
            # 限縮為 WebSearch,WebFetch (= council 同款, 符合 docs/agent/llm-usage.md LLM 規範表)：
            # 保留上網查證、移除寫檔能力，強制把完整 HTML 印到 stdout。
            allowed_tools="WebSearch,WebFetch",
            timeout=CLAUDE_OPUS_TIMEOUT,
        )
        if result.returncode != 0:
            return False, f"Claude exit {result.returncode}: {result.stderr.strip()}"
        return True, result.stdout.strip()
    except subprocess.TimeoutExpired:
        return False, f"Claude timeout {CLAUDE_OPUS_TIMEOUT}s"
    except FileNotFoundError as e:
        logger.error("Claude CLI not found: %s", e)
        return False, f"找不到 Claude CLI：{e}"


# ============================================================
#  JSON -> HTML 渲染 (方案 B, 2026-06-22)
#  Claude 出 schema JSON -> 本地純 HTML 模板 (零 CDN, 對齊個股「分工」但更穩)
#  設計藍本: data/macro_reports/2026-06-22_113600.html (逐字抄 CSS + 五段結構)
# ============================================================

# 藍本 <style> 逐字搬入 (深色主題 / 紅漲綠跌台股慣例 / 5 階 scale bar)
MACRO_CSS = """  :root{
    --bg:#0a0f1e; --card:#131a2e; --card2:#0f1626; --line:#26304a;
    --txt:#e2e8f0; --muted:#94a3b8; --dim:#64748b;
    --up:#f87171; --upbg:rgba(248,113,113,.12);      /* 台股慣例：紅=漲/多/正 */
    --down:#34d399; --downbg:rgba(52,211,153,.12);    /* 綠=跌/空/負 */
    --warn:#f59e0b; --warnbg:rgba(245,158,11,.13);
    --blue:#60a5fa; --purple:#a78bfa;
  }
  *{box-sizing:border-box}
  body{margin:0;background:var(--bg);color:var(--txt);
    font-family:"Segoe UI","PingFang TC","Microsoft JhengHei",system-ui,sans-serif;
    line-height:1.7;font-size:15px;-webkit-font-smoothing:antialiased}
  .wrap{max-width:980px;margin:0 auto;padding:28px 18px 80px}
  header.top{border-bottom:1px solid var(--line);padding-bottom:18px;margin-bottom:8px}
  h1{font-size:24px;margin:0 0 6px;letter-spacing:.5px}
  .sub{color:var(--muted);font-size:13.5px}
  .focus{background:linear-gradient(90deg,var(--warnbg),transparent);
    border-left:3px solid var(--warn);padding:10px 14px;margin:16px 0;border-radius:0 8px 8px 0;font-size:14px}
  .focus b{color:var(--warn)}
  h2{font-size:19px;margin:38px 0 14px;padding-left:12px;border-left:4px solid var(--blue);letter-spacing:.5px}
  h3{font-size:15.5px;margin:18px 0 8px;color:#cbd5e1}
  .card{background:var(--card);border:1px solid var(--line);border-radius:12px;padding:16px 18px;margin:12px 0}
  .grid{display:grid;gap:12px}
  @media(min-width:680px){.grid.c3{grid-template-columns:1fr 1fr 1fr}.grid.c2{grid-template-columns:1fr 1fr}}
  .badge{display:inline-block;padding:3px 11px;border-radius:999px;font-size:12.5px;font-weight:600;letter-spacing:.5px}
  .b-warn{background:var(--warnbg);color:var(--warn);border:1px solid rgba(245,158,11,.4)}
  .b-up{background:var(--upbg);color:var(--up);border:1px solid rgba(248,113,113,.35)}
  .b-down{background:var(--downbg);color:var(--down);border:1px solid rgba(52,211,153,.35)}
  .b-neu{background:rgba(96,165,250,.12);color:var(--blue);border:1px solid rgba(96,165,250,.35)}
  .tone{display:flex;align-items:center;gap:16px;flex-wrap:wrap}
  .tone .big{font-size:30px;font-weight:700;color:var(--warn);letter-spacing:3px}
  .scale{display:flex;gap:4px;margin:10px 0 4px}
  .scale span{flex:1;text-align:center;font-size:11.5px;padding:5px 2px;border-radius:6px;color:var(--dim);background:var(--card2);border:1px solid var(--line)}
  .scale span.on{color:#fff;background:var(--warn);border-color:var(--warn);font-weight:700}
  ul{margin:6px 0;padding-left:20px}li{margin:5px 0}
  .num{font-variant-numeric:tabular-nums;font-weight:600}
  .up{color:var(--up)}.down{color:var(--down)}.warn{color:var(--warn)}.blue{color:var(--blue)}.purple{color:var(--purple)}.muted{color:var(--muted)}
  .pct{color:var(--dim);font-size:12px}
  table{width:100%;border-collapse:collapse;font-size:13px;margin:8px 0}
  th,td{text-align:left;padding:7px 9px;border-bottom:1px solid var(--line)}
  th{color:var(--muted);font-weight:600;font-size:12px}
  td.r,th.r{text-align:right;font-variant-numeric:tabular-nums}
  .sc{border-radius:12px;padding:14px 16px;border:1px solid var(--line)}
  .scA{background:linear-gradient(180deg,rgba(96,165,250,.08),var(--card))}
  .scB{background:linear-gradient(180deg,rgba(52,211,153,.07),var(--card))}
  .scC{background:linear-gradient(180deg,rgba(248,113,113,.07),var(--card))}
  .sc .hd{display:flex;justify-content:space-between;align-items:center;margin-bottom:8px}
  .sc .p{font-size:22px;font-weight:700}
  .tag{font-size:11.5px;color:var(--dim);text-transform:uppercase;letter-spacing:1px}
  .kv{font-size:13px;color:var(--muted)}.kv b{color:var(--txt)}
  .cite{color:var(--dim);font-size:11.5px}
  a{color:var(--blue);text-decoration:none}a:hover{text-decoration:underline}
  .corr td:first-child{color:var(--muted)}
  .foot{margin-top:40px;padding-top:16px;border-top:1px solid var(--line);color:var(--dim);font-size:12px}
  .lvl{font-size:12px;color:var(--dim)}"""

# direction 語意 (台股慣例): bull=紅/多/正, bear=綠/空/負, warn=橙, neutral=藍
_DIR_TXT = {"bull": "up", "bear": "down", "warn": "warn", "neutral": "blue"}
_DIR_BADGE = {"bull": "b-up", "bear": "b-down", "warn": "b-warn", "neutral": "b-neu"}
_RISK_SCALE = ["安全", "留意", "警戒", "嚴重", "危機"]
# scenario kind -> (CSS class, 標題標籤, 機率色)
_SCENARIO_META = [("base", "scA", "A · 基本", "blue"),
                  ("bear", "scB", "B · 悲觀", "down"),
                  ("bull", "scC", "C · 樂觀", "up")]


def _esc(v) -> str:
    """HTML escape；None -> 空字串。所有 LLM/使用者敘事字串進 HTML 前都過這關。"""
    return _htmlmod.escape(str(v)) if v is not None else ""


def _txt_cls(direction) -> str:
    return _DIR_TXT.get(direction, "blue")


def _badge_cls(direction) -> str:
    return _DIR_BADGE.get(direction, "b-neu")


def _extract_json_from_output(text):
    """從 Claude 輸出提取 JSON（剝 markdown fence + 撈第一個 { 到最後 }）。
    與 ai_report._extract_json_from_output 同邏輯，複製進來避免跨模組重 import / 循環依賴。"""
    text = (text or "").strip()
    if text.startswith('```'):
        nl = text.find('\n')
        if nl > 0:
            text = text[nl + 1:]
        text = text.rstrip()
        if text.endswith('```'):
            text = text[:-3].rstrip()
    if not text.startswith('{'):
        i = text.find('{')
        if i >= 0:
            text = text[i:]
    if not text.endswith('}'):
        j = text.rfind('}')
        if j >= 0:
            text = text[:j + 1]
    return text


def _render_header(data) -> str:
    meta = data.get("meta", {}) or {}
    parts = ['<header class="top">']
    parts.append(f'<h1>總經大盤風向研究報告 '
                 f'<span class="badge b-warn">{_esc(meta.get("risk_level"))}</span></h1>')
    sub = []
    if meta.get("generated_at"):
        sub.append(f'市場日期 {_esc(meta["generated_at"])}')
    if meta.get("panel_date"):
        sub.append(f'面板骨幹截至 {_esc(meta["panel_date"])}')
    if meta.get("live_date"):
        sub.append(f'疊加 {_esc(meta["live_date"])} 即時上網查證層')
    sub.append("informational only / SOP-14")
    parts.append('<div class="sub">' + ' &nbsp;·&nbsp; '.join(sub) + '</div>')
    if meta.get("has_user_focus") and meta.get("user_focus_summary"):
        parts.append(f'<div class="focus"><b>使用者關注 [USER_FOCUS]</b><br>'
                     f'{_esc(meta["user_focus_summary"])}</div>')
    parts.append('</header>')
    return "\n".join(parts)


def _render_tone(data) -> str:
    meta = data.get("meta", {}) or {}
    tone = data.get("tone", {}) or {}
    level = meta.get("risk_level", "")
    scale = "".join((f'<span class="on">{lv}</span>' if lv == level
                     else f'<span>{lv}</span>') for lv in _RISK_SCALE)
    banner = ""
    if meta.get("risk_score") is not None:
        zone = meta.get("risk_zone")
        zone_html = f' / zone <b class="warn">{_esc(zone)}</b>' if zone else ""
        banner = (f'<div class="lvl">Banner v3 綜合風險 '
                  f'<span class="num warn">{_esc(meta["risk_score"])}</span>{zone_html}</div>')
    parts = ['<h2>1. 當前風險定調</h2>', '<div class="card">',
             f'<div class="tone"><span class="big">{_esc(level)}</span>'
             f'<div><div class="scale">{scale}</div>{banner}</div></div>']
    if tone.get("one_liner"):
        parts.append(f'<p style="margin:14px 0 4px"><b>一句話定調：</b>{_esc(tone["one_liner"])}</p>')
    if tone.get("rationale"):
        parts.append(f'<p class="muted" style="font-size:13px;margin:6px 0 0">'
                     f'{_esc(tone["rationale"])}</p>')
    parts.append('</div>')
    drivers = tone.get("drivers") or []
    if drivers:
        parts.append('<h3>主要驅動訊號 Top 3（依重要性）</h3>')
        parts.append('<div class="grid c3">')
        for d in drivers:
            parts.append('<div class="card">'
                         f'<span class="badge {_badge_cls(d.get("direction"))}">{_esc(d.get("title"))}</span>'
                         f'<p class="kv" style="margin:10px 0 4px">{_esc(d.get("detail"))}</p>'
                         f'<p class="cite"><b>為何重要：</b>{_esc(d.get("why"))}</p></div>')
        parts.append('</div>')
    return "\n".join(parts)


def _render_scenarios(data) -> str:
    by_kind = {s.get("kind"): s for s in (data.get("scenarios") or []) if isinstance(s, dict)}
    parts = ['<h2>2. 1–4 週情境推演</h2>', '<div class="grid c3">']
    for kind, cls, label, pcls in _SCENARIO_META:
        s = by_kind.get(kind)
        if not s:
            continue
        prob = s.get("probability")
        prob_txt = f'{prob}%' if prob is not None else ""
        parts.append(f'<div class="sc {cls}">'
                     f'<div class="hd"><span class="tag">Scenario {label}</span>'
                     f'<span class="p {pcls}">{_esc(prob_txt)}</span></div>'
                     f'<b>{_esc(s.get("headline"))}</b>'
                     f'<p class="kv">{_esc(s.get("narrative"))}</p>'
                     f'<p class="cite"><b>觸發：</b>{_esc(s.get("triggers"))}</p></div>')
    parts.append('</div>')
    return "\n".join(parts)


def _render_cross(data) -> str:
    cv = data.get("cross_validation", {}) or {}
    parts = ['<h2>3. 訊號交叉驗證</h2>']
    conf = cv.get("confirmations") or []
    if conf:
        lis = "".join(f'<li><b>{_esc(c.get("label"))}：</b>{_esc(c.get("text"))}</li>' for c in conf)
        parts.append(f'<div class="card"><h3 style="margin-top:0">互相印證（共振）</h3><ul>{lis}</ul></div>')
    conflicts = cv.get("conflicts") or []
    if conflicts:
        rows = "".join(f'<tr><td>{_esc(c.get("signal"))}</td>'
                       f'<td>{_esc(c.get("interpretation"))}</td></tr>' for c in conflicts)
        parts.append('<div class="card"><h3 style="margin-top:0">彼此衝突（如何解讀）</h3>'
                     f'<table class="corr"><tr><th>衝突訊號</th><th>解讀</th></tr>{rows}</table></div>')
    fp = cv.get("false_positives") or []
    if fp:
        lis = "".join(f'<li>{_esc(f.get("text"))} '
                      f'<span class="muted">[假陽性風險：{_esc(f.get("risk_level"))}]</span></li>' for f in fp)
        parts.append('<div class="card"><h3 style="margin-top:0">False Positive 風險（歷史假警報）</h3>'
                     f'<ul>{lis}</ul></div>')
    return "\n".join(parts)


def _render_playbook(data) -> str:
    pb = data.get("playbook", {}) or {}
    parts = ['<h2>4. 操作建議 '
             '<span class="badge b-neu">informational only · 非自動 rebalance gate</span></h2>',
             '<div class="grid c2">']
    left = ['<div class="card">']
    if pb.get("position_range"):
        left.append(f'<h3 style="margin-top:0">部位水位</h3>'
                    f'<p>建議 <b class="warn num">{_esc(pb["position_range"])}</b> 股票部位。</p>')
    if pb.get("hedging"):
        left.append(f'<h3>避險工具</h3><p>{_esc(pb["hedging"])}</p>')
    left.append('</div>')
    parts.append("".join(left))
    levels = pb.get("entry_levels") or []
    right = ['<div class="card"><h3 style="margin-top:0">進場 / 觀察條件（具體點位）</h3>']
    if levels:
        rows = "".join(f'<tr><td>{_esc(l.get("scenario"))}</td>'
                       f'<td class="r {_txt_cls(l.get("direction"))}">{_esc(l.get("level"))}</td>'
                       f'<td>{_esc(l.get("action"))}</td></tr>' for l in levels)
        right.append(f'<table><tr><th>情境</th><th class="r">加權點位 / 指標</th><th>動作</th></tr>{rows}</table>')
    right.append('</div>')
    parts.append("".join(right))
    parts.append('</div>')
    if pb.get("note"):
        parts.append(f'<p class="cite">{_esc(pb["note"])}</p>')
    parts.append('<p class="muted" style="font-size:12.5px">⚠️ 以上為 informational tier'
                 '（SOP-14 研判背景），<b>非自動投組 rebalance 觸發</b>；實際下單點位以個股分析 tab 為準。</p>')
    return "\n".join(parts)


def _render_freshness(data) -> str:
    fr = data.get("freshness", {}) or {}
    parts = ['<h2>5. 資料時效校正與本週前瞻催化 '
             '<span class="badge b-up">上網查證</span></h2>']
    pc = fr.get("panel_corrections") or []
    if pc:
        rows = "".join(f'<tr><td>{_esc(c.get("item"))}</td><td>{_esc(c.get("panel_value"))}</td>'
                       f'<td class="warn">{_esc(c.get("live_value"))}</td>'
                       f'<td class="cite">{_esc(c.get("source"))}</td></tr>' for c in pc)
        parts.append('<div class="card"><h3 style="margin-top:0">A. 面板時效校正（面板舊值 → live 新值）</h3>'
                     '<table><tr><th>項目</th><th>面板值</th><th>Live 校正</th><th>來源／日期</th></tr>'
                     f'{rows}</table></div>')
    elif fr.get("all_consistent"):
        parts.append('<div class="card"><h3 style="margin-top:0">A. 面板時效校正</h3>'
                     '<p class="muted">面板與 live 一致，無需校正。</p></div>')
    cat = fr.get("catalysts") or []
    if cat:
        rows = "".join(f'<tr><td class="num {_txt_cls(c.get("direction"))}">{_esc(c.get("date"))}</td>'
                       f'<td>{_esc(c.get("event"))}</td><td>{_esc(c.get("expectation"))}</td>'
                       f'<td>{_esc(c.get("impact"))}</td></tr>' for c in cat)
        parts.append('<div class="card"><h3 style="margin-top:0">B. 本週前瞻催化（未來 1–2 週）</h3>'
                     '<table><tr><th>日期</th><th>事件</th><th>結果／預期</th><th>對台股影響</th></tr>'
                     f'{rows}</table></div>')
    if fr.get("revision"):
        parts.append('<div class="card" style="border-color:rgba(245,158,11,.4)">'
                     '<h3 style="margin-top:0" class="warn">C. 查證是否改變第 1、2 段？</h3>'
                     f'<p>{_esc(fr["revision"])}</p></div>')
    return "\n".join(parts)


def _render_footer(data) -> str:
    meta = data.get("meta", {}) or {}
    valid = [s for s in (data.get("sources") or [])
             if isinstance(s, dict) and str(s.get("url", "")).startswith("http")]
    src_html = ""
    if valid:
        links = " · ".join(f'<a href="{_esc(s["url"])}">{_esc(s.get("label") or s["url"])}</a>'
                           for s in valid)
        src_html = f'資料來源（面板外查證）：{links}<br>'
    return ('<div class="foot">'
            f'{src_html}'
            '面板 A–K 結構序列以面板數值為準；網路層僅補時效校正與前瞻催化。'
            f'本報告為 informational tier（SOP-14），非自動投組 rebalance 訊號。'
            f'產生於 {_esc(meta.get("generated_at", ""))}。</div>')


def _render_macro_template(data) -> str:
    """把 schema dict 渲染成完整自包含 HTML 頁（零 CDN、純 inline CSS）。"""
    meta = data.get("meta", {}) or {}
    title = f'總經大盤風向研究報告 — {meta.get("generated_at") or meta.get("live_date") or ""}'
    body = "\n".join([_render_header(data), _render_tone(data), _render_scenarios(data),
                      _render_cross(data), _render_playbook(data), _render_freshness(data),
                      _render_footer(data)])
    return ('<!DOCTYPE html>\n<html lang="zh-Hant">\n<head>\n<meta charset="UTF-8">\n'
            '<meta name="viewport" content="width=device-width, initial-scale=1.0">\n'
            f'<title>{_esc(title)}</title>\n<style>\n{MACRO_CSS}\n</style>\n</head>\n'
            f'<body>\n<div class="wrap">\n{body}\n</div>\n</body>\n</html>')


def render_macro_html_from_json(raw_or_data):
    """把 Claude 回傳的 JSON 渲染成 macro 報告 HTML (純 HTML, 零 CDN)。

    仿個股 ai_report.render_html_from_claude_output 的分工。
    入參: str (Claude 原始輸出, 會剝 fence) 或 dict (已解析, 測試/重渲染用)。
    回傳: (ok: bool, html_or_err: str, data: dict|None)。
    """
    if isinstance(raw_or_data, dict):
        data = raw_or_data
    else:
        raw = (raw_or_data or "").strip()
        if not raw:
            return False, "輸入內容為空", None
        json_text = _extract_json_from_output(raw)
        try:
            data = json.loads(json_text)
        except json.JSONDecodeError as e:
            logger.error("macro JSON parse failed: %s", e)
            return False, f"Claude 回傳的 JSON 格式錯誤: {e}\n\n前 1000 字:\n{json_text[:1000]}", None
    # 五段必要區塊 fail-loud
    required = ['meta', 'tone', 'scenarios', 'cross_validation', 'playbook', 'freshness']
    missing = [k for k in required if k not in data]
    if missing:
        return False, f"JSON 缺少必要區塊: {missing}", data
    # 最低結構防呆 (避免模板 KeyError/TypeError)
    if not isinstance(data.get('scenarios'), list) or not data['scenarios']:
        return False, "scenarios 必須為非空陣列", data
    if not (data.get('meta') or {}).get('risk_level'):
        return False, "meta.risk_level 缺失", data
    if not isinstance((data.get('tone') or {}).get('drivers'), list):
        return False, "tone.drivers 必須為陣列", data
    try:
        html = _render_macro_template(data)
    except Exception as e:
        logger.error("macro template render failed: %s", e, exc_info=True)
        return False, f"模板渲染失敗: {e}", data
    return True, html, data


def generate_report_html_local(progress_cb=None, user_focus: Optional[str] = None) -> tuple[bool, str, Optional[dict]]:
    """全自動本地生成：collect_context + build_prompt(webpage) + Claude Opus → (ok, html_or_err).

    供 macro_dashboard UI「自動產生報告」按鈕用。

    方案 B (2026-06-22)：Claude 只出 schema JSON，HTML 由本地模板 render_macro_html_from_json
    渲染 -- 取代舊「要 Claude 直接生整頁 HTML」(會誘發 agentic 寫檔且每次樣式不穩)。
    手動 claude.ai 路 (build_prompt fmt="webpage") 不受影響，維持輸出 HTML 給 Artifact 預覽。
    user_focus: 使用者補充關注 / 提問，注入 [USER_FOCUS]，要求報告敘事優先回應。
    LLM 規範 (docs/agent/llm-usage.md Macro Compass)：最新 Opus + effort max + WebSearch/WebFetch，timeout 7200s/2h。
    """
    def _p(m):
        if progress_cb:
            progress_cb(m)
    _p("組裝資料面板中（約數秒）...")
    context = collect_context()
    prompt = build_prompt(context, fmt="json", user_focus=user_focus)
    _p("Claude Opus 生成報告 JSON 中（最長 2 小時 timeout，通常數分鐘）...")
    ok, out = call_claude_opus(prompt)
    if not ok:
        return False, out, None
    _p("本地模板渲染 HTML 中...")
    return render_macro_html_from_json(out)


def call_claude_sonnet_second(prompt: str) -> tuple[bool, str]:
    """研究員 B 第二視角：Claude Sonnet 獨立跑同一份 prompt。

    Gemini 已於 2026-05-20 全面退役（CLI 停止支援），2026-08-03 拆除殘留路徑；
    第二視角改由 Sonnet 承接 —— 與研究員 A (Opus) 同 prompt、不同模型，供 council 交叉比對。
    """
    logger.info("Calling Claude Sonnet second view (timeout=%ds)...", CLAUDE_SECOND_TIMEOUT)
    try:
        result = run_claude(prompt, model="sonnet",
                            effort="xhigh",  # 必須 CLI 帶 (settings.json effortLevel 不影響 -p)
                            allowed_tools="WebSearch,WebFetch",
                            timeout=CLAUDE_SECOND_TIMEOUT)
        if result.returncode != 0:
            return False, f"Sonnet(B) exit {result.returncode}: {result.stderr.strip()[:500]}"
        return True, result.stdout.strip()
    except subprocess.TimeoutExpired:
        return False, f"Sonnet(B) timeout {CLAUDE_SECOND_TIMEOUT}s"
    except FileNotFoundError as e:
        return False, f"找不到 Claude CLI：{e}"


def call_claude_sonnet_council(opus_out: str, second_out: str, context: str) -> tuple[bool, str]:
    """Council 統整：給 Sonnet 看兩位研究員的結果 → 統整出最終 HTML 報告。"""
    council_prompt = f"""你是研究 council 的主席。下面兩位研究員針對同一份 panel 各自產出了報告，請你統整出最終版。

【原始 panel 摘要】
{context[:3000]}

【研究員 A: Claude Opus】
{opus_out}

【研究員 B: Claude Sonnet 第二視角】
{second_out}

【你的任務】
1. 整合兩位研究員結論，明確指出「共識點」與「分歧點 + 你的判讀」
2. 以 5 段結構輸出最終 HTML：1. 風險定調 / 2. 情境推演 / 3. 訊號交叉驗證 / 4. 操作建議 / 5. **資料缺口與下一步**
3. 最終 HTML body 只用 <h2>/<h3>/<p>/<ul>/<table>/<strong>/<em>，不要 <html>/<head>/<body> wrapper
4. 在最開頭加一個 <div class="meta"> 寫「兩位研究員共識度 X/10」
5. 第 5 段必須具體列出 5-10 個建議補充的指標與資料源

開始輸出 HTML body：
"""
    logger.info("Calling Claude Sonnet council (timeout=%ds)...", CLAUDE_SONNET_TIMEOUT)
    try:
        result = run_claude(council_prompt, model="sonnet",
                            effort="xhigh",  # 2026-05-21: 必須 CLI 帶
                            allowed_tools="WebSearch,WebFetch",
                            timeout=CLAUDE_SONNET_TIMEOUT)
        if result.returncode != 0:
            return False, f"Sonnet exit {result.returncode}: {result.stderr.strip()}"
        return True, result.stdout.strip()
    except subprocess.TimeoutExpired:
        return False, f"Sonnet timeout {CLAUDE_SONNET_TIMEOUT}s"


# ============================================================
#  HTML 包裝
# ============================================================

HTML_TEMPLATE = """<!DOCTYPE html>
<html lang="zh-TW">
<head>
<meta charset="UTF-8">
<title>總經大盤風向 — {date}</title>
<style>
  body {{ font-family: 'Segoe UI', 'Microsoft JhengHei', sans-serif; max-width: 980px;
         margin: 30px auto; padding: 20px; line-height: 1.7; color: #222;
         background: #fafbfc; }}
  h1 {{ border-bottom: 3px solid #2c3e50; padding-bottom: 12px; color: #2c3e50; }}
  h2 {{ color: #2980b9; border-left: 5px solid #2980b9; padding-left: 12px;
        margin-top: 32px; }}
  h3 {{ color: #34495e; margin-top: 20px; }}
  .meta {{ background: #ecf0f1; padding: 12px 16px; border-radius: 6px;
           font-size: 0.95em; margin-bottom: 24px; }}
  .header-meta {{ font-size: 0.85em; color: #7f8c8d; margin-bottom: 24px; }}
  table {{ border-collapse: collapse; margin: 12px 0; }}
  table th, table td {{ border: 1px solid #bdc3c7; padding: 6px 10px; }}
  ul {{ padding-left: 22px; }}
  strong {{ color: #c0392b; }}
  em {{ color: #16a085; font-style: normal; font-weight: 600; }}
  .agent-block {{ border: 1px dashed #95a5a6; padding: 16px; margin-top: 30px;
                  border-radius: 6px; background: #fff; }}
  .footer {{ margin-top: 50px; padding-top: 16px; border-top: 1px solid #ddd;
             color: #7f8c8d; font-size: 0.85em; }}
</style>
</head>
<body>
<h1>🧭 總經大盤風向 AI 研究報告</h1>
<div class="header-meta">產出時間：{datetime} | 報告 ID：{rid} | informational tier (SOP-14)</div>

{council_html}

<details>
  <summary><strong>原始 LLM 回答 (兩位研究員獨立產出)</strong></summary>
  <div class="agent-block">
    <h3>📘 Claude Opus</h3>
    <div>{claude_html}</div>
  </div>
  <div class="agent-block">
    <h3>📗 Claude Sonnet（第二視角）</h3>
    <div>{second_html}</div>
  </div>
</details>

<div class="footer">
  資料來源：FRED / TWSE / FinMind / TDCC / TAIFEX / 主計處<br>
  注意：此報告為 informational tier (SOP-14)，僅供研究參考，<strong>不是自動 portfolio rebalance gate</strong>，<br>
  也不構成投資建議。任何下單決策請佐以個股分析、風險容忍度與獨立判斷。
</div>
</body>
</html>"""


def _to_html_safe(text: str) -> str:
    """簡易 markdown -> HTML 轉換 (基本 fallback)；如果 LLM 已輸 HTML 就保留。"""
    if "<h2" in text or "<p>" in text:
        return text
    # markdown 簡轉
    import html
    text = html.escape(text)
    lines = text.split("\n")
    out = []
    in_list = False
    for ln in lines:
        ln_strip = ln.strip()
        if ln_strip.startswith("## "):
            if in_list:
                out.append("</ul>")
                in_list = False
            out.append(f"<h2>{ln_strip[3:]}</h2>")
        elif ln_strip.startswith("### "):
            if in_list:
                out.append("</ul>")
                in_list = False
            out.append(f"<h3>{ln_strip[4:]}</h3>")
        elif ln_strip.startswith("- "):
            if not in_list:
                out.append("<ul>")
                in_list = True
            out.append(f"<li>{ln_strip[2:]}</li>")
        elif ln_strip == "":
            if in_list:
                out.append("</ul>")
                in_list = False
            out.append("")
        else:
            if in_list:
                out.append("</ul>")
                in_list = False
            out.append(f"<p>{ln_strip}</p>" if ln_strip else "")
    if in_list:
        out.append("</ul>")
    return "\n".join(out)


# ============================================================
#  主流程
# ============================================================

def run(use_opus: bool = True, use_second: bool = True, council: bool = True) -> Path:
    context = collect_context()
    prompt = build_prompt(context)
    logger.info("Prompt assembled: %d chars", len(prompt))

    opus_ok, opus_out = (False, "(disabled)")
    second_ok, second_out = (False, "(disabled)")

    # 平行呼叫
    threads = []
    results = {}

    if use_opus:
        def _run_opus():
            results['opus'] = call_claude_opus(prompt)
        t = threading.Thread(target=_run_opus)
        t.start()
        threads.append(t)

    if use_second:
        def _run_second():
            results['second'] = call_claude_sonnet_second(prompt)
        t = threading.Thread(target=_run_second)
        t.start()
        threads.append(t)

    for t in threads:
        t.join()

    if 'opus' in results:
        opus_ok, opus_out = results['opus']
        logger.info("Opus result: ok=%s len=%d", opus_ok, len(opus_out))
    if 'second' in results:
        second_ok, second_out = results['second']
        logger.info("Sonnet(B) result: ok=%s len=%d", second_ok, len(second_out))

    # Council
    if council and opus_ok and second_ok:
        council_ok, council_out = call_claude_sonnet_council(opus_out, second_out, context)
    else:
        # Fallback：哪位成功就用哪位當 council
        council_ok = opus_ok or second_ok
        council_out = opus_out if opus_ok else second_out
        logger.warning("Skipping council (opus_ok=%s second_ok=%s)", opus_ok, second_ok)

    # HTML 組裝
    rid = datetime.now().strftime('%Y-%m-%d_%H%M%S')
    html_body = HTML_TEMPLATE.format(
        date=datetime.now().strftime('%Y-%m-%d'),
        datetime=datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        rid=rid,
        council_html=_to_html_safe(council_out) if council_ok else
            f'<div style="color:red"><b>Council 失敗：</b>{council_out}</div>',
        claude_html=_to_html_safe(opus_out) if opus_ok else
            f'<div style="color:gray">Opus 不可用：{opus_out}</div>',
        second_html=_to_html_safe(second_out) if second_ok else
            f'<div style="color:gray">Sonnet 第二視角不可用：{second_out}</div>',
    )

    out_path = OUT_DIR / f"{rid}.html"
    out_path.write_text(html_body, encoding='utf-8')
    logger.info("Saved -> %s", out_path)

    # 同時寫一份 latest.html
    latest = OUT_DIR / "latest.html"
    latest.write_text(html_body, encoding='utf-8')

    # metadata
    meta = {
        'rid': rid,
        'datetime': datetime.now().isoformat(),
        'opus_ok': opus_ok,
        'second_ok': second_ok,
        'council_ok': council_ok,
        'context_chars': len(context),
        'prompt_chars': len(prompt),
        'opus_chars': len(opus_out) if opus_ok else 0,
        'second_chars': len(second_out) if second_ok else 0,
    }
    (OUT_DIR / f"{rid}.meta.json").write_text(json.dumps(meta, indent=2), encoding='utf-8')

    # A successful fallback can still embed a failed analyst's diagnostic in the page.
    if (council_ok and council_out.strip()
            and (not use_opus or (opus_ok and opus_out.strip()))
            and (not use_second or (second_ok and second_out.strip()))):
        notify_report_saved('macro', out_path, html_body)
    else:
        logger.warning('總經報告含失敗或空白結果，未自動同步 SA REPORT（%s）', out_path.name)

    return out_path


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--no-opus', action='store_true', help='跳過研究員 A (Opus)')
    parser.add_argument('--no-second', action='store_true', help='跳過研究員 B (Sonnet 第二視角)')
    parser.add_argument('--no-council', action='store_true')
    parser.add_argument('--export-prompt', action='store_true',
                        help='只匯出 prompt 供複製到 claude.ai，不呼叫本地 LLM')
    parser.add_argument('--format', choices=['md', 'json'], default='md',
                        help='--export-prompt 格式 (預設 md)')
    args = parser.parse_args()

    if args.export_prompt:
        out = export_prompt(fmt=args.format)
        sys.stdout.write(f"\n[OK] Prompt exported: {out}\n")
        sys.stdout.flush()
        return

    out = run(
        use_opus=not args.no_opus,
        use_second=not args.no_second,
        council=not args.no_council,
    )
    sys.stdout.write(f"\n[OK] Report saved: {out}\n")
    sys.stdout.flush()


if __name__ == '__main__':
    main()
