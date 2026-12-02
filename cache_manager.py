
import os
import re
import logging
import threading
from collections import deque
import pandas as pd
import datetime
import time
from pathlib import Path
from datetime import date, timedelta
from typing import Optional

logger = logging.getLogger(__name__)

CACHE_DIR = "data_cache"

# Module-level lock for cache write operations
_cache_lock = threading.Lock()

# Per-(cache_key, stock_id) fetch lock (鐵則 #6: 防 scanner + backfill 並行重抓)
# Process-internal only (跨 process 用 file lock 但實際 race 機率低，留 backlog)
_fetch_locks: dict[str, threading.Lock] = {}
_fetch_locks_master = threading.Lock()


def _get_fetch_lock(cache_key: str, stock_id: str) -> threading.Lock:
    """取 (cache_key, stock_id) 的 fetch lock。同一 (key, sid) 同時只能一個 fetch."""
    k = f"{cache_key}::{stock_id}"
    with _fetch_locks_master:
        if k not in _fetch_locks:
            _fetch_locks[k] = threading.Lock()
        return _fetch_locks[k]


# USE_MOPS=true 時優先用 MOPS REST API (Cache Layer 3 last resort)
# 2026-04-18 ~ 2026-04-21 MOPS WAF ban，後 6 連 probe success (4/21~4/27)
# 2026-04-27 切回 USE_MOPS=true
# 2026-05-05 改回 default false：MOPS 一年只在 ~16 天 refresh peak (4 季 deadline + 12 月營收
# 公告) 派上用場，其他時段 cache 都 hit、用不到；偏偏這 16 天是 trip 高發窗口
# (4/20 + 5/5 兩次 hang 都踩在 deadline 觸發 bulk refresh)。FinMind 600 req/hr
# 已能應付這些 peak day (~3.5h sustained)。env override 仍生效，可一鍵切回 true。
USE_MOPS = os.getenv("USE_MOPS", "false").lower() == "true"


def set_use_mops(enabled: bool) -> None:
    """Runtime 切換 MOPS 開關。呼叫後，之後所有 `from cache_manager import USE_MOPS`
    都會讀到新值（因為是 module 屬性）。
    用途：scanner_job.py --no-mops CLI 啟動時關閉 MOPS 不依賴 env。
    """
    global USE_MOPS
    USE_MOPS = enabled


# ================================================================
# FinMind low-frequency disk cache (P1-P3 optimization, 2026-04-17)
# ================================================================
# 財報季更、月營收月更、股利年更 — 不需要每日抓
# 磁碟快取顯著節省 FinMind 配額（估計 -75% 每日 SCAN 用量）

def get_finmind_cached(dl, cache_key, stock_id, method_name, ttl_days,
                       start_date_filter=None, fixed_wide_start='2015-01-01',
                       freshness=None):
    """Disk-cached FinMind fetch for low-frequency datasets.

    永遠用 `fixed_wide_start` 抓完整歷史快取，caller 可選傳 `start_date_filter`
    在回傳前過濾。

    Stale check：
      - 若 freshness='monthly' / 'quarterly'：先走 calendar-aware (publish-window) 判定，
        兜底用 ttl_days mtime
      - 若 freshness=None：純 mtime TTL（向後相容，但不建議用於 publish-window 類資料）

    2026-05-16 修：原版純 mtime TTL 在 USE_MOPS=false default path 下完全沒 calendar-aware，
    導致 2344 Q1 (5/5 公告) 要等 4/18+60d=6/17 才 force refresh。
    新版接通 _is_cache_stale_quarterly/monthly 的 publish-window 邏輯。

    Args:
        dl: FinMindTracker (or raw DataLoader) instance
        cache_key: 快取分類鍵，例：'financial_statement' / 'month_revenue'
        stock_id: 股票代號
        method_name: dl 上的方法名，例：'taiwan_stock_financial_statement'
        ttl_days: 兜底 mtime TTL（calendar-aware 之外的最大 age）
        start_date_filter: 呼叫端想要的起始日期（optional，讀取時過濾）
        fixed_wide_start: 快取底層一律用此起始日抓（預設 2015-01-01，涵蓋 10 年）
        freshness: 'monthly' / 'quarterly' / None — 走 publish-window 邏輯

    Returns:
        DataFrame（empty 時回 pd.DataFrame()）
    """
    from pathlib import Path
    path = Path(CACHE_DIR) / 'finmind_cache' / f"{cache_key}_{stock_id}.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)

    df = None
    stale_df = None          # 過期但仍可用的磁碟資料（抓取失敗時的退路）
    stale_age = None
    today = date.today()
    # 1. 嘗試讀磁碟快取
    if path.exists():
        age_days = (time.time() - path.stat().st_mtime) / 86400
        is_stale = False
        df_cached = None
        # Calendar-aware stale check first
        if freshness in ('monthly', 'quarterly'):
            try:
                df_cached = pd.read_parquet(path)
                if freshness == 'monthly':
                    is_stale = _is_cache_stale_monthly(df_cached, today, age_days)
                else:
                    is_stale = _is_cache_stale_quarterly(df_cached, today, age_days)
            except Exception:
                df_cached = None
                is_stale = age_days >= ttl_days
        else:
            is_stale = age_days >= ttl_days

        if not is_stale:
            try:
                df = df_cached if df_cached is not None else pd.read_parquet(path)
                logger.debug("finmind_cache HIT %s/%s (age %.1fd freshness=%s)",
                             cache_key, stock_id, age_days, freshness)
            except Exception as e:
                logger.warning("finmind_cache read failed %s: %s", path, e)
                df = None
        else:
            # 過期不等於沒用。先留著：抓取失敗時「過期的真實資料」遠勝空 frame，
            # 而 FinMindQuotaBlockedError 的訊息本來就宣稱 caller 會退回過期快取
            # （2026-08-02 code review 查出實際沒有這條路徑，此處補上）。
            try:
                stale_df = df_cached if df_cached is not None else pd.read_parquet(path)
                stale_age = age_days
            except Exception as e:
                logger.warning("finmind_cache stale read failed %s: %s", path, e)
                stale_df = None

    # 2. 快取 miss 或過期 → 抓 FinMind
    if df is None:
        try:
            method = getattr(dl, method_name)
            df = method(stock_id=stock_id, start_date=fixed_wide_start)
            if df is not None and not df.empty:
                with _cache_lock:
                    try:
                        df.to_parquet(path)
                        logger.debug("finmind_cache WRITE %s/%s (%d rows)",
                                     cache_key, stock_id, len(df))
                    except Exception as e:
                        logger.warning("finmind_cache write failed %s: %s", path, e)
        except Exception as e:
            logger.warning("FinMind fetch failed %s/%s: %s", cache_key, stock_id, e)
            # 只有「抓取丟例外」才退回過期快取。抓到空結果不退 —— 那可能是下市股
            # 本來就沒資料的合法結果，拿舊資料頂替會把「已無資料」變成「還有資料」。
            if stale_df is not None and not stale_df.empty:
                logger.warning("finmind_cache STALE FALLBACK %s/%s: 用磁碟上 %.1f 天前的"
                               " %d 列頂替（抓取失敗，過期資料仍優於空 frame）",
                               cache_key, stock_id, stale_age or -1, len(stale_df))
                df = stale_df
            else:
                return pd.DataFrame()

    if df is None or df.empty:
        return pd.DataFrame() if df is None else df

    # 3. Apply start_date filter
    if start_date_filter and 'date' in df.columns:
        try:
            filter_date = pd.to_datetime(start_date_filter)
            df_dates = pd.to_datetime(df['date'])
            df = df[df_dates >= filter_date].copy()
        except Exception as e:
            logger.debug("start_date_filter skipped: %s", e)

    return df

# ================================================================
# Calendar-aware stale check helpers
# ================================================================

def _is_cache_stale_monthly(df: pd.DataFrame, today: date, age_days: float = 0) -> bool:
    """月營收：在公告窗 (10 號 deadline) 後若 cache 缺上月資料 -> stale。

    台股月營收法規：每月 10 號 deadline，但實際多數公司在 1-10 號間提前公告
    （e.g., 2344 5/5 提前公告 Q1）。原邏輯 `day < 13` 等到 13 號才檢查 → 1-12 號公告
    全部漏網 (2026-05-16 修)。

    cache_latest 必須用「營收月」(revenue_year/revenue_month)，不可用 FinMind 的
    `date` 欄 —— date 是「公告月」(營收月 + 1 月的 1 日)，例：5 月營收 date=2026-06-01、
    4 月營收 date=2026-05-01。若直接拿 date.max() 算 cache_latest 會 off-by-one：cache
    只到 4 月營收時 date.max() 前 7 碼 ="2026-05"，被誤當成已有 5 月 → 永遠晚一個月才
    refresh (2026-06-17 修)。優先用 revenue_year/revenue_month；缺欄才退回 date 往前推 1 月。

    新邏輯：每月 1 號起就進入公告窗，若 cache 缺上月資料且 mtime > 1 天就 stale。
    """
    if df is None or df.empty:
        return True
    last_month_date = (today.replace(day=1) - timedelta(days=1))
    last_month_str = last_month_date.strftime("%Y-%m")
    months_set = None  # 西元 yyyymm 整數集合，供 isolated-gap 偵測
    mx = None
    try:
        if "revenue_year" in df.columns and "revenue_month" in df.columns:
            ym = (pd.to_numeric(df["revenue_year"], errors="coerce") * 100
                  + pd.to_numeric(df["revenue_month"], errors="coerce")).dropna()
            if ym.empty:
                return True
            ym = ym.astype(int)
            mx = int(ym.max())
            cache_latest = f"{mx // 100:04d}-{mx % 100:02d}"
            months_set = set(ym.tolist())
        elif "date" in df.columns:
            # date = 公告月 (營收月 + 1)，往前推 1 個月還原成營收月
            pub_max = pd.to_datetime(df["date"]).max()
            cache_latest = (pub_max.replace(day=1) - timedelta(days=1)).strftime("%Y-%m")
        else:
            return True
    except Exception:
        return True
    # 公告窗：每月 1-10 號為提前公告期 + 10-end 為 deadline 後
    # 若 cache 缺上月且 mtime > 1 天，trigger refresh
    if cache_latest < last_month_str and age_days > 1.0:
        return True
    # 兩月以上落後一律 stale (不依 age_days)
    two_months_ago = (today.replace(day=1) - timedelta(days=1)).replace(day=1) - timedelta(days=1)
    if cache_latest < two_months_ago.strftime("%Y-%m"):
        return True
    # Isolated-gap 偵測：近 12 月內若某月「前後月都在、唯獨自己缺」→ 屬抓取漏列
    # (非 IPO/停牌的連續/邊界缺)，cache 重抓全歷史 (fixed_wide_start) 可自愈。僅在
    # mtime>1 天時觸發，避免剛重抓完又被判 stale；FinMind 真缺該月時至多每天重試一次。
    # 2026-06-17 加：舊邏輯只看 max(營收月)，看不到 2308-style 中間月破洞 (全市場 1863
    # 檔缺 2026-04，根因見 bulk/backfill 覆寫 + stale 只看 max)。
    if months_set is not None and mx is not None and age_days > 1.0:
        def _ym_off(yyyymm: int, k: int) -> int:
            idx = (yyyymm // 100) * 12 + (yyyymm % 100 - 1) + k
            return (idx // 12) * 100 + (idx % 12) + 1
        for k in range(12):
            c = _ym_off(mx, -k)
            if (c not in months_set
                    and _ym_off(c, -1) in months_set
                    and _ym_off(c, 1) in months_set):
                return True
    return False


def _is_cache_stale_quarterly(df: pd.DataFrame, today: date, age_days: float = 0) -> bool:
    """財報：在公告窗 (quarter_end + 30d 起到 deadline + 1d) 內 cache 缺該季 -> stale。

    台股季報法規：
      Q4 (次年 3/31 deadline)  -> publish window: 2/1 ~ 4/1
      Q1 (5/15 deadline)       -> publish window: 4/30 ~ 5/16
      Q2 (8/14 deadline)       -> publish window: 7/30 ~ 8/15
      Q3 (11/14 deadline)      -> publish window: 10/30 ~ 11/15

    bug 演進歷程：
      v1 (~2026-04): deadline + 7d buffer → 過保守，turnaround stock 漏抓
      v2 (2026-05-16 早): deadline + 1d → 仍只在 deadline 那天 trigger，提前公告漏網
      v3 (2026-05-16 晚): publish-window-based → 進入窗就 daily check (本版本)

    例：2344 Q1 2026 公告日 5/5 → 4/30 起進入公告窗 → 任何 5/5 後跑的 scanner
    若 cache mtime > 1d 即 trigger refresh，能在 5/6 抓到 Q1 而非等 5/15+1d。
    """
    year = today.year
    # (publish_start, deadline, expected_period)
    PUBLISH_WINDOWS = [
        (date(year, 3, 1),   date(year, 4, 1),   f"{year - 1}-12"),  # Q4
        (date(year, 4, 30),  date(year, 5, 16),  f"{year}-03"),       # Q1
        (date(year, 7, 30),  date(year, 8, 15),  f"{year}-06"),       # Q2
        (date(year, 10, 30), date(year, 11, 15), f"{year}-09"),       # Q3
    ]
    if "date" not in df.columns or df.empty:
        return True
    try:
        cache_latest = pd.to_datetime(df["date"]).max().strftime("%Y-%m")
    except Exception:
        return True

    # 1. 公告窗內 (mtime > 1d) → daily check
    for pub_start, deadline, exp_period in PUBLISH_WINDOWS:
        if pub_start <= today <= deadline:
            if cache_latest < exp_period and age_days > 1.0:
                return True
    # 2. deadline + 1d 之後 cache 仍缺 → 強制 stale（兜底）
    expected_latest = None
    for _, deadline, exp_period in PUBLISH_WINDOWS:
        if today > deadline:
            if expected_latest is None or exp_period > expected_latest:
                expected_latest = exp_period
    if expected_latest and cache_latest < expected_latest:
        return True
    return False


def _apply_date_filter(df: pd.DataFrame, start_date_filter) -> pd.DataFrame:
    """按 start_date_filter 過濾 DataFrame（若無 date 欄則直接回傳）。"""
    if start_date_filter is None or "date" not in df.columns or df.empty:
        return df
    try:
        filter_dt = pd.to_datetime(start_date_filter)
        df_dates = pd.to_datetime(df["date"])
        return df[df_dates >= filter_dt].copy()
    except Exception as e:
        logger.debug("start_date_filter skipped: %s", e)
        return df


# ================================================================
# Unified fundamental cache (Cache 三層架構 — frozen + live + MOPS/FinMind)
# ================================================================
# Layer 0 frozen: data_cache/fundamental_frozen/  唯讀、絕不覆寫、已驗證歷史
# Layer 1 live:   data_cache/fundamental_cache/   calendar-aware 增量 (現役)
# Layer 2 bulk:   mops_bulk_fetcher (mopsfin CSV) — 由 backfill tool 呼叫
# Layer 3 指定:   MOPS / FinMind individual API — last resort
# ================================================================

FROZEN_DIR = Path(CACHE_DIR) / "fundamental_frozen"
LIVE_DIR = Path(CACHE_DIR) / "fundamental_cache"


def _load_frozen_layer(cache_key: str, stock_id: str) -> Optional["pd.DataFrame"]:
    """Layer 0: 讀凍結層歷史 (唯讀, 永不覆寫). 不存在回 None."""
    p = FROZEN_DIR / f"{cache_key}_{stock_id}.parquet"
    if not p.exists() or p.stat().st_size == 0:
        return None
    try:
        return pd.read_parquet(p)
    except Exception as e:
        logger.warning("frozen read failed %s: %s", p, e)
        return None


def _merge_frozen_and_live(frozen_df: Optional["pd.DataFrame"],
                            live_df: Optional["pd.DataFrame"]) -> Optional["pd.DataFrame"]:
    """Frozen + live 合併: 按 'date' (或 'revenue_year+month') 去重, live 優先 (newer)."""
    parts = [df for df in (frozen_df, live_df) if df is not None and not df.empty]
    if not parts:
        return None
    if len(parts) == 1:
        return parts[0]
    merged = pd.concat(parts, ignore_index=True)
    if 'date' in merged.columns:
        merged['date'] = pd.to_datetime(merged['date'])
        # 同一 (stock_id, date) 重複時保留 last (live 在 concat 後段)
        merged = merged.drop_duplicates(subset=['stock_id', 'date'], keep='last')
        merged = merged.sort_values('date').reset_index(drop=True)
    return merged


def get_cached_fundamentals(
    dl,
    cache_key: str,
    stock_id: str,
    mops_fetcher,           # callable: mops_fetcher(stock_id) -> DataFrame
    finmind_method: str,    # dl 上的方法名
    freshness: str = "quarterly",  # 'monthly' / 'quarterly' / 'annual'
    start_date_filter=None,
    mtime_max_age_days: int = 180,
    fixed_wide_start: str = "2015-01-01",
):
    """三層快取讀取: frozen (Layer 0) + live (Layer 1) -> MOPS/FinMind (Layer 3) fallback。

    Layer 0 (frozen): data_cache/fundamental_frozen/ 唯讀歷史
    Layer 1 (live):   data_cache/fundamental_cache/ calendar-aware 增量
    讀取時 frozen + live concat 後去重 (同 date 取 live);
    寫入只寫 live (frozen 必須由 promote_to_frozen.py 手動推升)。

    freshness:
      'monthly'   -> calendar-aware: 每月 13 號後檢查是否缺上月
      'quarterly' -> calendar-aware: 按季度公告 deadline 檢查
      'annual'    -> mtime TTL 30 天

    mtime_max_age_days: 超過此天數強制 refresh (兜底)
    """
    cache_path = LIVE_DIR / f"{cache_key}_{stock_id}.parquet"
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    today = date.today()

    # Layer 0: frozen
    frozen_df = _load_frozen_layer(cache_key, stock_id)

    df_cached = None
    cache_stale = True

    if cache_path.exists() and cache_path.stat().st_size > 0:
        age_days = (time.time() - cache_path.stat().st_mtime) / 86400
        try:
            df_cached = pd.read_parquet(cache_path)
            logger.debug("fundamental_cache READ %s/%s (age %.1fd)", cache_key, stock_id, age_days)
        except Exception as e:
            logger.warning("fundamental_cache read failed %s: %s", cache_path, e)
            df_cached = None

        if df_cached is not None and not df_cached.empty:
            # Calendar-aware stale check
            if freshness == "monthly":
                cache_stale = _is_cache_stale_monthly(df_cached, today, age_days)
            elif freshness == "quarterly":
                cache_stale = _is_cache_stale_quarterly(df_cached, today, age_days)
            elif freshness == "annual":
                cache_stale = age_days > 30
            else:
                cache_stale = age_days > mtime_max_age_days

            # 兜底：無論 calendar 怎麼說，超過 mtime_max_age_days 強制 refresh
            if age_days > mtime_max_age_days:
                cache_stale = True
        else:
            cache_stale = True

    if not cache_stale and df_cached is not None and not df_cached.empty:
        logger.debug("fundamental_cache HIT %s/%s", cache_key, stock_id)
        merged_hit = _merge_frozen_and_live(frozen_df, df_cached)
        return _apply_date_filter(merged_hit, start_date_filter)

    # MISS -> fetch (Layer 3 last resort)
    # 鐵則 #6: 同 (cache_key, stock_id) 並行 fetch lock — 防 scanner + backfill 撞同一 ticker
    fetch_lock = _get_fetch_lock(cache_key, stock_id)
    if not fetch_lock.acquire(blocking=False):
        # 別人正在 fetch 同 ticker — 等他寫完再 re-read live cache
        logger.debug("fetch_lock contention %s/%s, wait...", cache_key, stock_id)
        with fetch_lock:
            pass  # 等別人 fetch 完，下面 re-read
        if cache_path.exists() and cache_path.stat().st_size > 0:
            try:
                df_cached2 = pd.read_parquet(cache_path)
                if df_cached2 is not None and not df_cached2.empty:
                    merged2 = _merge_frozen_and_live(frozen_df, df_cached2)
                    return _apply_date_filter(merged2, start_date_filter)
            except Exception:
                pass
        fetch_lock.acquire()  # 對方都 fetch 完仍空，自己重抓

    try:
        new_df = None
        if USE_MOPS and mops_fetcher is not None:
            try:
                new_df = mops_fetcher(stock_id)
                if new_df is not None and not new_df.empty:
                    logger.debug("fundamental_cache MOPS HIT %s/%s (%d rows)",
                                 cache_key, stock_id, len(new_df))
                else:
                    new_df = None
            except Exception as e:
                logger.warning("MOPS failed %s/%s: %s (fallback to FinMind)",
                               cache_key, stock_id, e)
                new_df = None

        if new_df is None or new_df.empty:
            # FinMind fallback
            try:
                method = getattr(dl, finmind_method)
                new_df = method(stock_id=stock_id, start_date=fixed_wide_start)
                if new_df is not None and not new_df.empty:
                    logger.debug("fundamental_cache FinMind HIT %s/%s (%d rows)",
                                 cache_key, stock_id, len(new_df))
            except Exception as e:
                logger.warning("FinMind failed %s/%s: %s", cache_key, stock_id, e)
                # 若 cache 有舊資料 OR frozen 有資料,降級使用 (總比沒有好)
                if df_cached is not None and not df_cached.empty:
                    logger.info("fundamental_cache STALE FALLBACK %s/%s", cache_key, stock_id)
                    merged_stale = _merge_frozen_and_live(frozen_df, df_cached)
                    return _apply_date_filter(merged_stale, start_date_filter)
                if frozen_df is not None and not frozen_df.empty:
                    logger.info("frozen-only FALLBACK %s/%s", cache_key, stock_id)
                    return _apply_date_filter(frozen_df, start_date_filter)
                return pd.DataFrame()

        if new_df is not None and not new_df.empty:
            # 鐵則 #2: backfill 只寫 live (frozen 必須手動 promote)
            with _cache_lock:
                try:
                    new_df.to_parquet(cache_path)
                    logger.debug("fundamental_cache WRITE %s/%s (%d rows)",
                                 cache_key, stock_id, len(new_df))
                except Exception as e:
                    logger.warning("fundamental_cache write failed %s: %s", cache_path, e)

        if new_df is None or new_df.empty:
            # final fallback: 還是有 frozen 就用 frozen
            if frozen_df is not None and not frozen_df.empty:
                return _apply_date_filter(frozen_df, start_date_filter)
            return pd.DataFrame()
        # Merge frozen with newly fetched live
        merged_new = _merge_frozen_and_live(frozen_df, new_df)
        return _apply_date_filter(merged_new, start_date_filter)
    finally:
        # 鐵則 #6: 釋放 fetch lock
        try:
            fetch_lock.release()
        except RuntimeError:
            pass  # already released (recursive/nested case)


# ================================================================
# FinMind DataLoader Factory (shared, token-aware, rate-tracked)
# ================================================================
_finmind_tracker = None
_finmind_lock = threading.Lock()

_FINMIND_RATE_LIMIT = 600       # requests per hour (free tier with token)
_FINMIND_RATE_WARN = 540        # warn threshold
_FINMIND_RATE_PAUSE = 580       # auto-pause threshold

# server 端說「額度爆了」時的退避階梯（秒）。**不可**拿 _seconds_until_window_reset()
# 當封鎖長度：那算的是「本 process 自己視窗」的剩餘時間，而剛啟動的 process 第一筆
# 請求就會被 _reserve_request 塞進 deque，於是 oldest≈now → 回 ≈3605 秒，等於一撞
# 就鎖滿一小時（2026-08-02 code review 實測重現）。server 端視窗何時重置我們並不
# 知道，所以改用固定上限的指數退避 + 成功即歸零。
_FINMIND_QUOTA_BLOCK_START = 300.0
_FINMIND_QUOTA_BLOCK_CAP = 900.0


class FinMindQuotaBlockedError(RuntimeError):
    """FinMind server-side 額度已爆且離整點重置還久 — 本小時內 fail-fast 不再打 API。"""
    pass


class FinMindTracker:
    """Wraps DataLoader with request counting and rate limit tracking."""

    def __init__(self, dl, has_token):
        self._dl = dl
        self.has_token = has_token
        self.request_count = 0
        self._hour_start = time.time()
        self._request_times = deque()
        self._lock = threading.Lock()
        self._quota_blocked_until = 0.0  # server-side 額度爆掉的 negative cache (epoch)
        self._quota_block_level = 0      # 指數退避階數，成功一次即歸零

    def __getattr__(self, name):
        """Proxy all DataLoader method calls through the tracker."""
        attr = getattr(self._dl, name)
        if not callable(attr):
            return attr

        def tracked_call(*args, **kwargs):
            _now = time.time()
            if _now < self._quota_blocked_until:
                raise FinMindQuotaBlockedError(
                    f"FinMind quota exhausted, fail-fast for {int(self._quota_blocked_until - _now)}s "
                    "until rolling-window cooldown (callers fall back to stale cache)")
            count, stamp, oldest = self._reserve_request()
            if count % 50 == 0:
                elapsed = max(stamp - oldest, 0.001)
                rate = count / (elapsed / 3600) if elapsed > 0 else 0
                logger.info("FinMind API: %d requests (%.0f/hr rate), %.0fs elapsed",
                            count, rate, elapsed)
            if count == _FINMIND_RATE_WARN:
                logger.warning("FinMind API: approaching rate limit (%d/%d)",
                               count, _FINMIND_RATE_LIMIT)
            try:
                result = attr(*args, **kwargs)
            except KeyError as e:
                if str(e) == "'data'":
                    # FinMind server-side quota (response 無 'data' key)。實測為
                    # rolling 60-minute window，不是鐘點整點重置。只有接近本
                    # tracker 視窗尾端才等待；其餘 fail-fast + negative cache。
                    # (舊版盲睡 65s 再 retry — 離重置遠時必然又失敗，互動路徑每個
                    #  builder 白卡 65s, 2026-06-10 實測 prompt 組裝因此拖到 170s)
                    wait = self._seconds_until_window_reset()
                    if wait <= 90:
                        logger.warning("FinMind quota hit, %.0fs to hour reset, waiting...", wait)
                        time.sleep(wait)
                        try:
                            self._reserve_request()
                            result = attr(*args, **kwargs)
                        except KeyError as retry_error:
                            if str(retry_error) != "'data'":
                                raise
                            retry_wait = self._next_quota_block()
                            raise FinMindQuotaBlockedError(
                                "FinMind quota remained exhausted after retry; "
                                f"blocked for {int(retry_wait)}s"
                            ) from retry_error
                        else:
                            self._clear_quota_block()
                            return result
                    block = self._next_quota_block()
                    logger.warning("FinMind quota hit (server-side) -- fail-fast, blocking "
                                   "FinMind calls for %.0fs then re-probing (own window "
                                   "would reset in %.0fs, but that says nothing about the "
                                   "server's)", block, wait)
                    raise FinMindQuotaBlockedError(
                        f"FinMind quota exhausted; blocked for {int(block)}s"
                    ) from e
                raise
            self._clear_quota_block()
            return result

        return tracked_call

    def _prune_window_locked(self, now):
        cutoff = now - 3600.0
        while self._request_times and self._request_times[0] <= cutoff:
            self._request_times.popleft()
        if self._request_times:
            self._hour_start = self._request_times[0]

    def _reserve_request(self):
        """Atomically wait for and reserve one rolling-window request slot."""
        while True:
            now = time.time()
            with self._lock:
                old_count = self.request_count
                self._prune_window_locked(now)
                current_count = len(self._request_times)
                self.request_count = current_count
                if current_count < _FINMIND_RATE_PAUSE:
                    self._request_times.append(now)
                    self.request_count = len(self._request_times)
                    reserved = (
                        self.request_count,
                        now,
                        self._request_times[0],
                    )
                else:
                    reserved = None
            if old_count and current_count < old_count:
                logger.info(
                    "FinMind API: rolling window released %d request(s)",
                    old_count - current_count,
                )
            if reserved is not None:
                return reserved

            wait_seconds = self._seconds_until_window_reset()
            logger.warning(
                "FinMind API: rate limit reached (%d/%d), pausing %.0fs until "
                "the rolling window releases a slot",
                current_count,
                _FINMIND_RATE_LIMIT,
                wait_seconds,
            )
            time.sleep(wait_seconds)

    def _set_quota_block(self, wait_seconds):
        with self._lock:
            self._quota_blocked_until = max(
                self._quota_blocked_until,
                time.time() + max(float(wait_seconds), 1.0),
            )

    def _next_quota_block(self):
        """算下一階退避秒數並套用；回傳實際封鎖秒數。

        300 → 600 → 900 → 900...（`_FINMIND_QUOTA_BLOCK_CAP` 封頂）。有上限才有
        「解除後重探」：舊版把封鎖長度綁在自家視窗剩餘時間，剛啟動的 process 一撞
        就鎖 3605 秒，長時間多次呼叫者（chip_history_dl 的 per-stock 迴圈、backfill、
        scanner、常駐 Streamlit）整小時拿不到任何 FinMind 資料。
        """
        with self._lock:
            block = min(_FINMIND_QUOTA_BLOCK_START * (2 ** self._quota_block_level),
                        _FINMIND_QUOTA_BLOCK_CAP)
            self._quota_block_level += 1
            self._quota_blocked_until = max(self._quota_blocked_until,
                                            time.time() + block)
        return block

    def _clear_quota_block(self):
        """成功一次就把退避歸零 —— 否則服務恢復後仍背著上一輪的長封鎖。"""
        with self._lock:
            self._quota_block_level = 0
            self._quota_blocked_until = 0.0

    def _seconds_until_window_reset(self):
        """Seconds until this tracker's rolling 60-minute window expires."""
        now = time.time()
        with self._lock:
            self._prune_window_locked(now)
            oldest = self._request_times[0] if self._request_times else self._hour_start
        return max(0.0, oldest + 3600.0 - now + 5.0)

    def get_stats(self):
        """Return current API usage stats."""
        now = time.time()
        with self._lock:
            self._prune_window_locked(now)
            if self._request_times:
                self.request_count = len(self._request_times)
            else:
                self.request_count = 0
                self._hour_start = now
            elapsed = now - self._hour_start
        return {
            'request_count': self.request_count,
            'elapsed_seconds': round(elapsed, 1),
            'rate_per_hour': round(self.request_count / (elapsed / 3600), 1) if elapsed > 0 else 0,
            'remaining': _FINMIND_RATE_LIMIT - self.request_count,
            'has_token': self.has_token,
        }


# --- 台股名稱/產業對照表：3 層快取 (memory -> disk <7天 -> FinMind，失敗回 stale disk) ---
_TW_STOCK_INFO_CACHE = None
_tw_stock_info_lock = threading.Lock()
_TW_STOCK_INFO_DISK = os.path.join('data_cache', 'tw_stock_info.csv')
_TW_STOCK_INFO_TTL_DAYS = 7


def get_tw_stock_info():
    """台股 stock_id -> 名稱/產業對照表 (FinMind TaiwanStockInfo)；回 DataFrame 或 None。

    對照表年變動極少，stale 一週無害。2026-06-10 前 technical_analysis / peer_comparison /
    fundamental_analysis 三處各自裸打 FinMind，額度爆時互動路徑每處卡 65s
    (AI 報告 prompt 組裝實測拖到 ~170s) — 統一收斂到此處落盤共用，每週只花 1 筆額度。
    """
    global _TW_STOCK_INFO_CACHE
    if _TW_STOCK_INFO_CACHE is not None:
        return _TW_STOCK_INFO_CACHE
    with _tw_stock_info_lock:
        if _TW_STOCK_INFO_CACHE is not None:
            return _TW_STOCK_INFO_CACHE
        disk_df = None
        try:
            if os.path.exists(_TW_STOCK_INFO_DISK):
                disk_df = pd.read_csv(_TW_STOCK_INFO_DISK, dtype={'stock_id': str})
                if disk_df.empty:
                    disk_df = None
                else:
                    age_days = (time.time() - os.path.getmtime(_TW_STOCK_INFO_DISK)) / 86400
                    if age_days < _TW_STOCK_INFO_TTL_DAYS:
                        _TW_STOCK_INFO_CACHE = disk_df
                        return _TW_STOCK_INFO_CACHE
        except Exception as e:
            logger.warning("tw_stock_info disk cache read failed: %s", e)
            disk_df = None
        try:
            logger.info("Downloading TW stock list (FinMind)")
            df = get_finmind_loader().taiwan_stock_info()
            if df is not None and not df.empty:
                try:
                    os.makedirs(os.path.dirname(_TW_STOCK_INFO_DISK), exist_ok=True)
                    df.to_csv(_TW_STOCK_INFO_DISK, index=False)
                except Exception as e:
                    logger.warning("tw_stock_info disk cache write failed: %s", e)
                _TW_STOCK_INFO_CACHE = df
                return _TW_STOCK_INFO_CACHE
        except Exception as e:
            logger.warning("FinMind taiwan_stock_info failed (%s)%s", e,
                           " -- using stale disk cache" if disk_df is not None else ", no fallback")
        if disk_df is not None:
            _TW_STOCK_INFO_CACHE = disk_df
            return _TW_STOCK_INFO_CACHE
        return None


def get_finmind_loader():
    """
    Get a shared FinMind DataLoader with API token and rate tracking.

    Token is read from local/.env (FINMIND_API_TOKEN=...).
    Tracks API call count, logs every 50 calls, auto-pauses at 580/600.
    """
    global _finmind_tracker
    if _finmind_tracker is not None:
        return _finmind_tracker

    with _finmind_lock:
        if _finmind_tracker is not None:
            return _finmind_tracker

        from FinMind.data import DataLoader
        dl = DataLoader()

        # Try to load token from local/.env
        env_path = os.path.join(os.path.dirname(__file__), 'local', '.env')
        token = None
        if os.path.exists(env_path):
            try:
                with open(env_path, 'r') as f:
                    for line in f:
                        line = line.strip()
                        if line.startswith('FINMIND_API_TOKEN=') and '=' in line:
                            token = line.split('=', 1)[1].strip()
                            break
            except Exception as e:
                logger.warning("Failed to read FinMind token: %s", e)

        has_token = False
        if token:
            try:
                dl.login_by_token(api_token=token)
                has_token = True
                logger.info("FinMind: logged in with API token")
            except Exception as e:
                logger.warning("FinMind token login failed: %s", e)
        else:
            logger.warning("FinMind: no API token, anonymous mode (lower rate limit)")

        _finmind_tracker = FinMindTracker(dl, has_token)
        return _finmind_tracker


def get_finmind_stats():
    """Get current FinMind API usage stats (or None if not initialized)."""
    if _finmind_tracker is not None:
        return _finmind_tracker.get_stats()
    return None

# 盤中快取過期時間 (秒) - 交易時段內快取僅維持 5 分鐘
INTRADAY_CACHE_TTL = 60 * 5  # 5 分鐘

class CacheManager:
    """
    Local Data Cache Manager
    
    Strategy:
    - Save DataFrames as CSV in `data_cache/`
    - Timestamp Check:
        - If file modified date == Today and Current Time > 13:30 (Market Close), it's considered "Final" for today.
        - If file modified date < Today, it's stale (needs update).
        - During trading hours (09:00-13:30 weekdays), cache expires after INTRADAY_CACHE_TTL (5 min).
    """
    
    def __init__(self):
        if not os.path.exists(CACHE_DIR):
            os.makedirs(CACHE_DIR)

    @staticmethod
    def _is_tw_trading_hours():
        """
        判斷目前是否在台股盤中交易時段 (週一至週五 09:00 ~ 13:30)
        """
        now = datetime.datetime.now()
        # 週六(5) / 週日(6) 不是交易日
        if now.weekday() >= 5:
            return False
        market_open = now.replace(hour=9, minute=0, second=0, microsecond=0)
        market_close = now.replace(hour=13, minute=30, second=0, microsecond=0)
        return market_open <= now <= market_close

    def _get_path(self, ticker, data_type):
        """
        data_type: 'price' or 'chip'
        """
        from ticker_market import tw_core
        symbol, separator, subtype = ticker.partition('_')
        safe_ticker = tw_core(symbol) + separator + subtype
        # Defense-in-depth: strip any path separators
        safe_ticker = os.path.basename(safe_ticker)
        safe_ticker = re.sub(r'[^A-Za-z0-9_\-]', '', safe_ticker)
        return os.path.join(CACHE_DIR, f"{safe_ticker}_{data_type}.csv")

    def load_cache(self, ticker, data_type, force_reload=False):
        """
        Attempt to load data from cache.
        Returns: (DataFrame, status, last_date)
        status: "hit", "miss", "partial"
        last_date: datetime or None (only for partial)
        """
        if force_reload:
            return pd.DataFrame(), "miss", None
            
        file_path = self._get_path(ticker, data_type)
        
        if not os.path.exists(file_path):
            return pd.DataFrame(), "miss", None
            
        # Check timestamp
        mtime = os.path.getmtime(file_path)
        file_time = datetime.datetime.fromtimestamp(mtime)
        now = datetime.datetime.now()
        file_age_seconds = time.time() - mtime
        
        try:
            logger.debug(f"Loading {data_type} cache for {ticker}...")
            if data_type == 'price':
                df = pd.read_csv(file_path, index_col=0)
                # [FIX] yfinance 新版多層 header: 移除 "Ticker"/"Price"/"Date" 等非數據行
                bad_idx = df.index.astype(str).isin(['Ticker', 'Price', 'Date', ''])
                if bad_idx.any():
                    df = df[~bad_idx]
                # Ensure index is datetime
                df.index = pd.to_datetime(df.index, errors='coerce')
                df = df[df.index.notna()]
                # Ensure numeric columns
                for col in ['Open', 'High', 'Low', 'Close', 'Volume']:
                    if col in df.columns:
                        df[col] = pd.to_numeric(df[col], errors='coerce')
            else:
                df = pd.read_csv(file_path)
                # Chip data usually has 'date' column
                if 'date' in df.columns:
                    df['date'] = pd.to_datetime(df['date'])
                    df.set_index('date', inplace=True)

            # Check if stale
            last_date = df.index[-1] if (isinstance(df.index, pd.DatetimeIndex) and not df.empty) else None

            # 1. 盤中時段: 不論檔案日期，只要超過 TTL 就觸發增量更新
            if self._is_tw_trading_hours() and data_type == 'price':
                if file_age_seconds > INTRADAY_CACHE_TTL:
                    logger.info(f"盤中模式: 快取已超過 {INTRADAY_CACHE_TTL//60} 分鐘，觸發增量更新...")
                    return df, "partial", last_date
                else:
                    remaining = int(INTRADAY_CACHE_TTL - file_age_seconds)
                    logger.debug(f"盤中模式: 快取仍有效 (剩餘 {remaining} 秒)")
                    return df, "hit", None

            # 2. 非盤中: 若資料最後日期 < 「最後一個應有資料的交易日」，才觸發增量更新
            # （週末/假日 today 不是交易日 → 期望日 = 上週五；避免無謂的 FinMind 呼叫）
            if last_date:
                from tw_calendar import expected_tw_data_date
                from datetime import time as _dtime
                # 2026-05-16 修：chip 按 sub-type 分流 cutoff
                # - price: 13:30 收盤後資料定案
                # - inst (三大法人): 17:00 公告
                # - margin / day_trading / sbl / shareholding: 21:00 後發布
                # 原版一律 21:00 → 17-21 點 ad-hoc query 法人資料失準
                if data_type == 'price':
                    cutoff = _dtime(13, 30)
                elif '_inst' in ticker:
                    cutoff = _dtime(17, 0)
                else:
                    cutoff = _dtime(21, 0)
                expected = expected_tw_data_date(cutoff, now)
                if last_date.date() < expected:
                    return df, "partial", last_date

            return df, "hit", None
            
        except Exception as e:
            logger.error(f"Corrupt cache: {e}", exc_info=True)
            return pd.DataFrame(), "miss", None

    def save_cache(self, ticker, df, data_type):
        """
        Save DataFrame to cache (atomic write with temp file)
        """
        if df.empty:
            return

        # 防呆 (2026-06-07): price 快取擋 Close NaN/<0.01 列 — yfinance 對冷門股
        # 無成交日回填充列 (H=L=C=V=0)、還原殘渣可為負/微正；TWSE 最低 tick 0.01，
        # 更低=物理不可能。歷史曾累積 12,944 列毒列進 ohlcv_tw 害 ATR%/breadth/市值
        # 失真 (見 reports/rvol_atr_factor_validation.md)。與 refresh_universe_prices /
        # refresh_backtest_panels 同款三層防線之一。
        if data_type == 'price' and 'Close' in getattr(df, 'columns', []):
            # 防 MultiIndex columns 下 df['Close'] 回 DataFrame (yfinance 新版單 ticker
            # 攤平漏網時的兜底) -- pd.to_numeric 只吃 1-d
            _close = df['Close']
            if hasattr(_close, 'ndim') and _close.ndim > 1:
                _close = _close.iloc[:, 0]
            _c = pd.to_numeric(_close, errors='coerce')
            df = df[_c.notna() & (_c >= 0.01)]
            if df.empty:
                return

        file_path = self._get_path(ticker, data_type)
        tmp_path = file_path + ".tmp"
        with _cache_lock:
            try:
                df.to_csv(tmp_path)
                os.replace(tmp_path, file_path)
                logger.info(f"Saved {data_type} cache for {ticker}")
            except Exception as e:
                logger.error(f"Failed to save cache: {e}", exc_info=True)
                # Clean up temp file on failure
                if os.path.exists(tmp_path):
                    try:
                        os.remove(tmp_path)
                    except OSError:
                        pass
            
    def clear_cache(self):
        """Delete all files in cache dir"""
        import shutil
        with _cache_lock:
            try:
                shutil.rmtree(CACHE_DIR)
            except Exception as e:
                logger.error(f"Failed to clear cache directory: {e}")
            os.makedirs(CACHE_DIR, exist_ok=True)

    def list_cached_tickers(self):
        """
        List all unique tickers currently in cache (based on price files).
        Returns: list of str (e.g., ['2330', 'TSM'])
        """
        if not os.path.exists(CACHE_DIR):
            return []
            
        ticker_files = []
        for f in os.listdir(CACHE_DIR):
            if f.endswith('_price.csv'):
                # filename format: {ticker}_price.csv
                ticker = f.replace('_price.csv', '')
                file_path = os.path.join(CACHE_DIR, f)
                mtime = os.path.getmtime(file_path)
                ticker_files.append((ticker, mtime))
        
        # Sort by mtime desc
        ticker_files.sort(key=lambda x: x[1], reverse=True)
        
        # Return top 20 tickers
        return [t[0] for t in ticker_files[:20]]

    def delete_ticker_cache(self, ticker):
        """
        Delete cache files for a specific ticker.
        """
        deleted = False
        # Try delete price
        price_path = self._get_path(ticker, 'price')
        if os.path.exists(price_path):
            os.remove(price_path)
            deleted = True

        # Try delete chip (inst, margin, day_trading, shareholding)
        for chip_type in ['inst', 'margin', 'day_trading', 'shareholding']:
            chip_path = self._get_path(f"{ticker}_{chip_type}", 'chip')
            if os.path.exists(chip_path):
                os.remove(chip_path)
                deleted = True

        return deleted
