"""
archive_risk_score.py — Banner Risk Score 日頻 archiver

從既有 PCR/FGI parquet 讀子訊號 + 計算 m1b/rv10/rv30 → 算當日 risk_score
寫進 data/sentiment/risk_score_history.parquet (dedupe by date)

Why archiver not live compute:
- 6 個子訊號 (FGI/PCR_vol/PCR_oi/M1B/rv10/rv30) 全部日頻收盤後算
- 盤中重算只是用昨日值再壓一次 → 浪費 8.9s cold load
- archiver 跑 1 次 / banner 純讀 (<50ms)；跟 atm_put/mtx/opt_inst 既有 sentiment archiver pattern 一致

Schedule: 接在 run_taifex_signals_afterclose.bat 第 5 stage（PCR/FGI append 之後）
依賴：append_today_pcr_fgi.py 必須先跑（PCR/FGI parquet 寫好）

執行: python tools/archive_risk_score.py
"""
from __future__ import annotations

import logging
import sys
from pathlib import Path

import numpy as np
import pandas as pd

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO))

logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')
logger = logging.getLogger(__name__)

OUT = REPO / "data" / "sentiment" / "risk_score_history.parquet"
PCR = REPO / "data" / "sentiment" / "pcr_history.parquet"
FGI = REPO / "data" / "sentiment" / "fgi_history.parquet"


TAIEX = REPO / "data_cache" / "TAIEX_price.parquet"
M1B = REPO / "data" / "sentiment" / "m1b_ratio_history.parquet"


def _daily_signals() -> pd.DataFrame:
    """Use only readings available for the same TAIEX session; rolling RV uses prior closes."""
    fgi = pd.read_parquet(FGI, columns=["score"]).rename(columns={"score": "fgi_score"})
    pcr = pd.read_parquet(PCR, columns=["pc_ratio_volume", "pc_ratio_oi"]).rename(
        columns={"pc_ratio_volume": "pcr_volume", "pc_ratio_oi": "pcr_oi"})
    taiex = pd.read_parquet(TAIEX, columns=["date", "close"]).set_index("date")
    for data in (taiex, pcr, fgi):
        data.index = pd.to_datetime(data.index).normalize()
        if data.index.has_duplicates:
            raise ValueError("Duplicate source sessions in risk-score inputs")
    close = taiex["close"].sort_index()
    returns = np.log(close.where(close > 0)).diff()
    volatility = pd.DataFrame({f"rv{n}": returns.rolling(n).std() * np.sqrt(252) for n in (10, 30)})
    signals = fgi.join(pcr, how="inner").join(volatility, how="inner").dropna().sort_index()
    # M1B may be published later. It can only contribute after it was observable.
    if M1B.exists() and not signals.empty:
        archive = pd.read_parquet(M1B)
        if "data_date" not in archive:
            return signals  # Capture-only rows cannot date the M1B measurement.
        capture = pd.to_datetime(archive.get("captured_at", archive["date"])).dt.normalize()
        source = pd.to_datetime(archive["data_date"], errors="coerce").dt.normalize()
        dated = source.notna() & capture.notna()
        available = pd.concat([capture[dated], source[dated]], axis=1).max(axis=1)
        readings = pd.DataFrame({"available": available, "source": source[dated], "captured": capture[dated],
                                 "ratio": archive.loc[dated, "ratio_pct"]}).dropna()
        readings = readings.sort_values(["available", "source", "captured"], kind="stable")
        # An old release received later cannot supersede a more recent market observation.
        readings = readings.loc[readings["source"].eq(readings["source"].cummax())]
        if not readings.empty:
            available_readings = readings.drop_duplicates("available", keep="last").set_index("available")
            matched = available_readings.reindex(signals.index, method="ffill")
            fresh = (signals.index - matched["source"]).le(pd.Timedelta(days=12))
            signals["m1b_ratio"] = matched["ratio"].where(fresh)
    return signals


def _flatten_for_parquet(result: dict, market_date: pd.Timestamp) -> dict:
    """把 compute_risk_score 結果攤平給 parquet 存。

    breakdown / zone_stats 是 nested dict，attach JSON-stringified 給 backtest 用。
    """
    import json
    out = {
        'data_date': market_date.date().isoformat(),
        'composite': result.get('composite'),
        'zone': result.get('zone'),
        'zone_color': result.get('zone_color'),
        'total_weight_used': result.get('total_weight_used'),
        'baseline_10pct': result.get('baseline_10pct'),
    }
    # zone_stats 攤平
    zs = result.get('zone_stats') or {}
    for k in ['co10', 'co5', 'mdd_median', 'ann_days']:
        out[f'zone_{k}'] = zs.get(k)
    # breakdown 各子訊號 rank/value
    bd = result.get('breakdown') or {}
    for sig in ['m1b_ratio', 'rv10', 'rv30', 'pcr_volume', 'pcr_oi', 'fgi_score']:
        s = bd.get(sig) or {}
        out[f'{sig}_value'] = s.get('value')
        out[f'{sig}_rank'] = s.get('rank')
    # 完整 breakdown 序列化保存（debug / 重算用）
    out['breakdown_json'] = json.dumps(bd, default=str)
    return out


def main():
    import banner_risk_score as brs
    from tools.sentiment_history import save_observations

    signals = _daily_signals()
    if signals.empty:
        logger.error("No common dated FGI/PCR/TAIEX observations")
        return 1
    latest = signals.index[-1]
    if (pd.Timestamp.now(tz="Asia/Taipei").tz_localize(None).normalize() - latest).days > 12:
        logger.error("Common source session is stale: %s", latest.date())
        return 1
    start = latest - pd.Timedelta(days=7)
    if OUT.exists():
        old = pd.read_parquet(OUT)
        if "data_date" in old:
            known = pd.to_datetime(old["data_date"], errors="coerce").max()
            if pd.notna(known):
                if latest < known:
                    logger.error("Source regressed from %s to %s", known.date(), latest.date())
                    return 1
                start = known
    history = brs.get_panel_history()
    rows = []
    for market_date, values in signals.loc[start:].iterrows():
        result = brs.compute_risk_score(values.dropna().to_dict(), panel_history=history, as_of=market_date)
        if result.get("composite") is None:
            logger.error("Insufficient risk-score inputs for %s", market_date.date())
            return 1
        rows.append(_flatten_for_parquet(result, market_date))
    save_observations(OUT, rows)
    logger.info("Archived %d sessions through %s", len(rows), latest.date())
    return 0


if __name__ == '__main__':
    sys.exit(main())
