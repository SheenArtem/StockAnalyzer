# filename: technical_analysis.py

import sys
import io

# Fix Windows cp950 encoding for emoji output
if sys.stdout and hasattr(sys.stdout, 'encoding') and sys.stdout.encoding and sys.stdout.encoding.lower() in ('cp950', 'cp936', 'cp932'):
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8', errors='replace')
if sys.stderr and hasattr(sys.stderr, 'encoding') and sys.stderr.encoding and sys.stderr.encoding.lower() in ('cp950', 'cp936', 'cp932'):
    sys.stderr = io.TextIOWrapper(sys.stderr.buffer, encoding='utf-8', errors='replace')

import pandas as pd
import numpy as np
from pattern_recognition import identify_patterns
from ticker_market import market_of, is_tw, tw_core
# ⚠️ 不要直接呼叫 yf.download：它不是 thread-safe，會拿到別檔的資料並被寫進 cache
# （2026-10-30 九檔美股 cache 被寫成別檔價量）。單一代號一律走 yf_safe.yf_history。
from yf_safe import yf_history


def calculate_volume_profile(df, days=120, bins=50):
    """
    計算籌碼成交分佈 (Volume Profile)
    :param df: 日線資料
    :param days: 回算天數 (預設半年約 120 交易日)
    :param bins: 價格區間數量
    :return: (profile_df, poc_price)
    """
    if df.empty or len(df) < 5:
        return pd.DataFrame(), 0
        
    # Use recent data
    subset = df.iloc[-days:] if len(df) > days else df
    
    # Define Price Range
    price_min = subset['Low'].min()
    price_max = subset['High'].max()
    
    if price_min == price_max:
        return pd.DataFrame(), price_min
        
    # Create Bins
    bin_edges = np.linspace(price_min, price_max, bins + 1)
    bin_midpoints = (bin_edges[:-1] + bin_edges[1:]) / 2
    
    # Digitize prices (Use 'Close' or 'Typical Price' (H+L+C)/3)
    typical_prices = (subset['High'] + subset['Low'] + subset['Close']) / 3
    bin_indices = np.digitize(typical_prices, bin_edges)
    
    # Aggregate Volume
    vol_profile = np.zeros(bins)
    volumes = subset['Volume'].values
    
    for i in range(len(volumes)):
        idx = bin_indices[i] - 1
        if 0 <= idx < bins:
            vol_profile[idx] += volumes[i]
            
    # Create DataFrame
    profile_df = pd.DataFrame({
        'Price': bin_midpoints,
        'Volume': vol_profile
    })
    
    # Find POC (Point of Control)
    max_vol_idx = profile_df['Volume'].idxmax()
    poc_price = profile_df.iloc[max_vol_idx]['Price']
    
    return profile_df, poc_price

def calculate_all_indicators(df):
    """
    核心運算引擎：計算所有技術指標
    包含：MA, BB, ATR, Ichimoku, RSI, KD, MACD, OBV, DMI
    """
    # Each result belongs to this complete OHLCV series, including historical revisions.
    df = df.copy()

    logger.debug("Calculating indicators (MA120/MA240 & Advanced Targets)")
    # 1. 基礎數據清洗
    if isinstance(df.columns, pd.MultiIndex):
        df.columns = df.columns.get_level_values(0)
    
    # 2. 均線系統 (Moving Averages)
    df['MA5'] = df['Close'].rolling(window=5).mean()
    df['MA10'] = df['Close'].rolling(window=10).mean()
    df['MA20'] = df['Close'].rolling(window=20).mean()
    df['MA60'] = df['Close'].rolling(window=60).mean()
    df['MA120'] = df['Close'].rolling(window=120).mean()
    df['MA240'] = df['Close'].rolling(window=240).mean()

    # 3. 布林通道 (Bollinger Bands)
    df['std20'] = df['Close'].rolling(window=20).std()
    df['BB_Up'] = df['MA20'] + (2 * df['std20'])
    df['BB_Lo'] = df['MA20'] - (2 * df['std20'])
    
    # 3.5 乖離率 (BIAS)
    df['BIAS'] = (df['Close'] - df['MA20']) / df['MA20'] * 100

    # 4. ATR 與 停損線 (Chandelier Exit)
    prev_close = df['Close'].shift(1)
    df['H-L'] = df['High'] - df['Low']
    df['H-PC'] = abs(df['High'] - prev_close)
    df['L-PC'] = abs(df['Low'] - prev_close)
    df['TR'] = df[['H-L', 'H-PC', 'L-PC']].max(axis=1)
    df['ATR'] = df['TR'].rolling(window=14).mean()
    df['ATR_pct'] = df['ATR'] / df['Close'] * 100  # ATR as % of price (volatility)
    df['ATR_Stop'] = df['Close'] - (2 * df['ATR'])

    # 5. 一目均衡表 (Ichimoku) - 簡化版
    # 轉換線 (Tenkan) & 基準線 (Kijun)
    df['Tenkan'] = (df['High'].rolling(window=9).max() + df['Low'].rolling(window=9).min()) / 2
    df['Kijun'] = (df['High'].rolling(window=26).max() + df['Low'].rolling(window=26).min()) / 2

    # 6. RSI (Relative Strength Index)
    delta = df['Close'].diff()
    gain = (delta.where(delta > 0, 0)).rolling(window=14).mean()
    loss = (-delta.where(delta < 0, 0)).rolling(window=14).mean()
    rs = gain / loss.replace(0, np.nan)
    df['RSI'] = 100 - (100 / (1 + rs))
    df['RSI'] = df['RSI'].fillna(100)  # loss=0 代表全漲，RSI=100

    # 7. KD (Stochastic)
    low_min = df['Low'].rolling(window=9).min()
    high_max = df['High'].rolling(window=9).max()
    denom = (high_max - low_min).replace(0, np.nan)
    df['RSV'] = (df['Close'] - low_min) / denom * 100
    df['RSV'] = df['RSV'].fillna(50)  # 高低相同時 RSV=50（中性）
    df['K'] = df['RSV'].ewm(com=2).mean()
    df['D'] = df['K'].ewm(com=2).mean()

    # 8. MACD
    exp12 = df['Close'].ewm(span=12, adjust=False).mean()
    exp26 = df['Close'].ewm(span=26, adjust=False).mean()
    df['MACD'] = exp12 - exp26
    df['Signal'] = df['MACD'].ewm(span=9, adjust=False).mean()
    df['Hist'] = df['MACD'] - df['Signal']

    # 9. OBV (On-Balance Volume)
    df['OBV'] = (np.sign(df['Close'].diff()) * df['Volume']).fillna(0).cumsum()
    # 9b. OBV_Value (Value-weighted OBV) - 成交值加權，跨股票比較更準確
    df['OBV_Value'] = (np.sign(df['Close'].diff()) * df['Close'] * df['Volume']).fillna(0).cumsum()

    # 10. DMI & ADX
    up = df['High'].diff()
    down = -df['Low'].diff()
    plus_dm = np.where((up > down) & (up > 0), up, 0.0)
    minus_dm = np.where((down > up) & (down > 0), down, 0.0)
    tr_smooth = df['TR'].rolling(window=14).mean().replace(0, np.nan)
    df['+DI'] = 100 * (pd.Series(plus_dm, index=df.index).rolling(window=14).mean() / tr_smooth)
    df['-DI'] = 100 * (pd.Series(minus_dm, index=df.index).rolling(window=14).mean() / tr_smooth)
    di_sum = (df['+DI'] + df['-DI']).replace(0, np.nan)
    df['DX'] = 100 * abs(df['+DI'] - df['-DI']) / di_sum
    df['ADX'] = df['DX'].rolling(window=14).mean()

    # 6. 埃爾德強力指標 (Elder's Force Index)
    # EFI = (Close - PrevClose) * Volume
    change = df['Close'].diff()
    df['EFI'] = change * df['Volume']
    df['EFI_EMA13'] = df['EFI'].ewm(span=13, adjust=False).mean() # 長期趨勢 (歸零軸判斷)
    df['EFI_EMA2'] = df['EFI'].ewm(span=2, adjust=False).mean()   # 短期力道 (抓轉折)

    # 11. 神奇九轉 (Magic Nine / TD Sequential Setup)
    # Logic: 
    #  - Buy Setup: Close < Close[4] for 9 consecutive days
    #  - Sell Setup: Close > Close[4] for 9 consecutive days
    df['TD_Buy_Setup'] = 0
    df['TD_Sell_Setup'] = 0
    
    # Vectorized approach or Loop? Loop is safer for consecutive logic.
    # Since df is typically small (< 3 years), loop is fast enough.
    buy_count = 0
    sell_count = 0
    
    # Pre-calculate Close shift 4
    close_shift_4 = df['Close'].shift(4)
    
    # 轉成 numpy 加速
    closes = df['Close'].values
    shifts = close_shift_4.values
    buy_setups = np.zeros(len(df), dtype=int)
    sell_setups = np.zeros(len(df), dtype=int)
    
    for i in range(4, len(df)):
        # Buy Setup
        if closes[i] < shifts[i]:
            buy_count += 1
        else:
            buy_count = 0
        
        # Sell Setup
        if closes[i] > shifts[i]:
            sell_count += 1
        else:
            sell_count = 0
            
        # 只要是 1~9 都記錄，方便作圖
        if buy_count > 0:
            # 只保留 1-9，超過 9 就歸零 (避免圖上出現 10, 11...)
            buy_setups[i] = buy_count if buy_count <= 9 else 0 
        if sell_count > 0:
            sell_setups[i] = sell_count if sell_count <= 9 else 0
            
    df['TD_Buy_Setup'] = buy_setups
    df['TD_Sell_Setup'] = sell_setups

    # 12. [NEW] K-Line Pattern Recognition (Candlestick Patterns)
    # This adds 'Pattern' and 'Pattern_Type' columns
    pat_df = identify_patterns(df)
    df = df.join(pat_df) # Join columns to main df

    # 13. VWAP (Volume Weighted Average Price) - Anchored from rolling window
    # 使用 20 日滾動 VWAP，模擬法人成本線
    typical_price = (df['High'] + df['Low'] + df['Close']) / 3
    tp_vol = typical_price * df['Volume']
    vol_sum = df['Volume'].rolling(window=20).sum().replace(0, np.nan)
    df['VWAP'] = tp_vol.rolling(window=20).sum() / vol_sum

    # 14. Supertrend (基於 ATR 的趨勢指標)
    # 台灣散戶圈主流趨勢指標，產生明確多空翻轉信號
    st_period = 10
    st_multiplier = 3.0
    st_atr = df['TR'].rolling(window=st_period).mean()
    hl2 = (df['High'] + df['Low']) / 2
    st_upper = hl2 + (st_multiplier * st_atr)
    st_lower = hl2 - (st_multiplier * st_atr)

    supertrend = np.full(len(df), np.nan)
    direction = np.ones(len(df))  # 1 = bullish, -1 = bearish
    # Initialize first valid value
    first_valid = st_atr.first_valid_index()
    if first_valid is not None:
        start_idx = df.index.get_loc(first_valid)
        supertrend[start_idx] = st_lower.iloc[start_idx]  # Start bullish
    else:
        start_idx = 0

    for i in range(max(1, start_idx + 1), len(df)):
        # Adjust bands based on previous values
        if st_lower.iloc[i] > st_lower.iloc[i-1] or df['Close'].iloc[i-1] < st_lower.iloc[i-1]:
            pass  # keep current lower band
        else:
            st_lower.iloc[i] = st_lower.iloc[i-1]

        if st_upper.iloc[i] < st_upper.iloc[i-1] or df['Close'].iloc[i-1] > st_upper.iloc[i-1]:
            pass  # keep current upper band
        else:
            st_upper.iloc[i] = st_upper.iloc[i-1]

        # Determine direction
        if direction[i-1] == 1:  # was bullish
            if df['Close'].iloc[i] < st_lower.iloc[i]:
                direction[i] = -1  # flip to bearish
                supertrend[i] = st_upper.iloc[i]
            else:
                direction[i] = 1
                supertrend[i] = st_lower.iloc[i]
        else:  # was bearish
            if df['Close'].iloc[i] > st_upper.iloc[i]:
                direction[i] = 1  # flip to bullish
                supertrend[i] = st_lower.iloc[i]
            else:
                direction[i] = -1
                supertrend[i] = st_upper.iloc[i]

    df['Supertrend'] = supertrend
    df['Supertrend_Dir'] = direction  # 1=多, -1=空

    # 15. RVOL (Relative Volume) - 相對成交量
    # RVOL = 今日成交量 / 20日均量，> 1.5 為放量確認
    vol_ma20 = df['Volume'].rolling(window=20).mean()
    df['RVOL'] = df['Volume'] / vol_ma20
    df['Vol_MA5'] = df['Volume'].rolling(window=5).mean()

    # 15b. Trading Value + RVOL_Value (相對成交值)
    # 成交值 = 收盤價 * 成交量，跨股票比較時比純成交量更準確
    df['Trading_Value'] = df['Close'] * df['Volume']
    tv_ma20 = df['Trading_Value'].rolling(window=20).mean()
    df['RVOL_Value'] = df['Trading_Value'] / tv_ma20
    df['TV_MA5'] = df['Trading_Value'].rolling(window=5).mean()

    # 16. Squeeze Momentum (布林帶壓縮進 Keltner Channel)
    # 偵測波動壓縮即將爆發的信號
    kc_ema20 = df['Close'].ewm(span=20, adjust=False).mean()
    kc_upper = kc_ema20 + (1.5 * st_atr)  # Keltner Channel 使用 ATR
    kc_lower = kc_ema20 - (1.5 * st_atr)
    # Squeeze: BB 在 KC 內部 = 壓縮中
    df['Squeeze_On'] = (df['BB_Up'] < kc_upper) & (df['BB_Lo'] > kc_lower)
    # Squeeze Momentum: 使用線性回歸斜率作為動量
    # 簡化版：使用 Close 相對於 BB 中線的位置
    df['Squeeze_Mom'] = df['Close'] - (df['BB_Up'] + df['BB_Lo']) / 2

    # Mean-reversion raw signals (for mean_rev_composite, P1 BM-3a)
    # BIAS (MA20 dev) already exists at line ~105
    bb_width = df['BB_Up'] - df['BB_Lo']
    df['BB_pct'] = (df['Close'] - df['BB_Lo']) / bb_width.replace(0, np.nan)  # 0~1
    df['VWAP_dev'] = (df['Close'] - df['VWAP']) / df['VWAP'].replace(0, np.nan) * 100
    df['RSI_dev'] = df['RSI'] - 50  # -50~+50

    # Z-Score columns for scoring normalization (rolling 252-day)
    _zscore_window = 252
    for col, z_col in [('BIAS', 'BIAS_z'), ('ADX', 'ADX_z'), ('RVOL', 'RVOL_z'),
                        ('RVOL_Value', 'RVOL_Value_z'),
                        ('EFI_EMA13', 'EFI_z'), ('Squeeze_Mom', 'Squeeze_Mom_z'),
                        ('BB_pct', 'BB_pct_z'), ('VWAP_dev', 'VWAP_dev_z'),
                        ('RSI_dev', 'RSI_dev_z'), ('ATR_pct', 'ATR_pct_z')]:
        if col in df.columns:
            rolling_mean = df[col].rolling(_zscore_window, min_periods=60).mean()
            rolling_std = df[col].rolling(_zscore_window, min_periods=60).std()
            df[z_col] = (df[col] - rolling_mean) / rolling_std.replace(0, np.nan)

    # Mean Reversion Composite: average of 5 correlated z-scores
    # (IC v2: MA20dev/VWAPdev/BB%B/RSIdev/EFI corr 0.78-0.93, merge into 1)
    _mr_cols = ['BIAS_z', 'VWAP_dev_z', 'BB_pct_z', 'RSI_dev_z', 'EFI_z']
    _mr_present = [c for c in _mr_cols if c in df.columns]
    if _mr_present:
        df['MeanRev_Composite'] = df[_mr_present].mean(axis=1)

    return df

# ==========================================
# 新增模組：數據載入與重採樣 (Data Loader & Resampler)
# ==========================================

from cache_manager import get_finmind_loader, get_tw_stock_info
import datetime
import functools
import logging
import warnings

# Configure logging
logger = logging.getLogger(__name__)


def get_stock_info_smart(ticker):
    """
    取得股票資訊 (名稱、產業類別)
    回傳: dict {'name': '台積電', 'sector': '半導體', ...}

    對照表走 cache_manager.get_tw_stock_info() 3 層快取 (memory -> disk 7天 -> FinMind)。
    """
    meta = {'name': ticker, 'sector': '', 'currency': 'TWD'}

    # 清洗 Ticker 取得純代號（去 .TW / .TWO 後綴）
    stock_id = tw_core(ticker)

    # 1. 如果是台股（數字開頭），嘗試從對照表取得中文名稱/產業
    #    ⚠️ 不可用 stock_id.isdigit()：主動型 ETF `00981A` 會被判成美股，
    #    幣別掛成 USD 且拿不到中文名／產業。
    if is_tw(stock_id):
        try:
            info = get_tw_stock_info()
            if info is not None:
                row = info[info['stock_id'] == stock_id]
                if not row.empty:
                    meta['name'] = row.iloc[0]['stock_name']
                    meta['sector'] = row.iloc[0]['industry_category']
        except Exception as e:
            logger.error("Failed to get TW stock info: %s", e)

    # 2. 如果是美股 (英文)，嘗試用 yfinance (但比較慢，暫時略過或簡單處理)
    else:
        meta['currency'] = 'USD'
    
    return meta

class FinMindRateLimitError(Exception):
    """Raised when FinMind returns 429 rate limit."""
    pass


def _try_intraday_quote_as_today_bar(raw_input):
    """盤中時段嘗試從 mis.twse 拿即時報價，組成 OHLCV today partial bar。

    僅針對台股（數字開頭）；非交易時段 / 美股 / mis.twse 失敗都回 None。
    回傳的 df 不該被寫入 disk cache（partial bar 還會變動，污染收盤資料）。

    改用 `is_tw()` + `tw_core()` 而非 `raw_input.isdigit()`：後者讓 `2330.TW`
    這種帶後綴的台股也拿不到盤中 bar。⚠️ 主動型 ETF（`00981A`）雖然判定為台股，
    但 2026-08-05 實測 mis.twse **沒有**它的報價（回 None）—— 那是資料源的限制，
    這裡會安靜回 None，不是 bug。"""
    if not is_tw(raw_input):
        return None
    try:
        from mis_twse_client import is_tw_trading_hours, get_quote as mis_get_quote
        if not is_tw_trading_hours():
            return None
        q = mis_get_quote(tw_core(raw_input))
        if q is None:
            return None
        price = q['price']
        idx = pd.Timestamp(q['date'])
        row = {
            'Open': q['open'] if q['open'] is not None else price,
            'High': q['high'] if q['high'] is not None else price,
            'Low': q['low'] if q['low'] is not None else price,
            'Close': price,
            'Volume': q['volume'] if q['volume'] is not None else 0,
        }
        logger.info(
            "mis.twse intraday partial bar for %s: %s @ %s (src=%s, vol=%s)",
            raw_input, price, q['time'], q['price_source'], row['Volume']
        )
        return pd.DataFrame([row], index=[idx])
    except Exception as e:
        logger.warning("mis.twse intraday fallback failed for %s: %s", raw_input, e)
        return None


# 各市場日 K 的收盤定案時間（判斷一根 bar 能不能寫進 disk cache）。
# buffer 給交易所 / 資料源結算用 —— 剛收盤那幾分鐘 yfinance 的量價還會微調。
_MARKET_SESSION = {
    'us': ('America/New_York', 16, 0),
    'tw': ('Asia/Taipei', 13, 30),
}
_BAR_SETTLE_BUFFER_MIN = 15


def _market_of(raw_input):
    """**數字開頭** -> 台股，字母開頭 -> 美股。

    判定邏輯已收斂到 `ticker_market.market_of()`（唯一權威，零依賴）；這裡保留
    本名是因為既有呼叫點與測試都用它。用「數字開頭」而非「全數字」是刻意的：
    台股**主動型 ETF** 代號帶字母後綴（`00981A`、`00982A`…），
    `'00981A'.isdigit()` 是 False，用全數字判斷會把它當成美股。
    """
    return market_of(raw_input)


def is_bar_settled(bar_date, market='us', now=None):
    """該根日 K 是否已收盤定案（＝可以安全寫進 disk cache）。

    盤中抓到的當日 bar 是「未完成 bar」：Close 只是當下報價、Volume 只累積到當下。
    它一旦落地就永久有效 —— 增量更新只從 cache 最後一列往後續抓，那根壞 bar
    再也不會被重抓修正。2026-08-04 實測：MSFU 08-03 cache 收 35.84 / 量 6.85M，
    真實收盤 36.47 / 量 11.84M（-1.7%）；TSMX 07-28 -3.4% 已躺六天。
    比照 _try_intraday_quote_as_today_bar 的既有原則：partial bar 只進記憶體不落地。

    以**市場當地時間**判斷，不能用本機時間 —— 台灣晚上正是美股盤中，
    本機日期還比美東早一天，用本機時鐘會把盤中 bar 誤判成已定案。
    now 可注入（tz-aware 或 naive 皆可）供測試。
    """
    if bar_date is None:
        return False
    tz_name, close_h, close_m = _MARKET_SESSION.get(market, _MARKET_SESSION['us'])
    if now is not None:
        now_local = now
    else:
        try:
            from zoneinfo import ZoneInfo
            now_local = datetime.datetime.now(ZoneInfo(tz_name))
        except Exception as e:
            # 沒有 tz database 可用時保守處理：只信「日期早於本機今天」的 bar
            logger.warning("zoneinfo unavailable (%s), falling back to local date", e)
            return bar_date < datetime.date.today()
    if bar_date < now_local.date():
        return True
    if bar_date > now_local.date():
        return False          # 時區錯位跑到未來，保守當成未定案
    close_dt = now_local.replace(hour=close_h, minute=close_m,
                                 second=0, microsecond=0)
    return now_local >= close_dt + datetime.timedelta(minutes=_BAR_SETTLE_BUFFER_MIN)


def drop_unsettled_bars(df, market='us', now=None):
    """剔除尚未收盤定案的 bar，回 (可落地的 df, 被剔除的日期 list)。

    只用在「寫入 disk cache 之前」；記憶體端仍保留當日 partial bar 供盤中顯示。
    非日期索引列（yfinance 多層 header 殘留等）一律保留，交給既有清理邏輯處理。
    """
    if df is None or getattr(df, 'empty', True):
        return df, []
    try:
        # 混雜非日期索引（yfinance 多層 header 殘留）時 pandas 會 warn 格式推斷失敗，
        # errors='coerce' 已把它們變成 NaT 並在下方保留，warning 無實益。
        with warnings.catch_warnings():
            warnings.simplefilter('ignore', UserWarning)
            dates = pd.to_datetime(df.index, errors='coerce')
    except Exception:
        return df, []
    keep, dropped = [], []
    for d in dates:
        if pd.isna(d):
            keep.append(True)
            continue
        ok = is_bar_settled(d.date(), market, now=now)
        keep.append(ok)
        if not ok:
            dropped.append(d.date())
    if not dropped:
        return df, []
    return df.iloc[[i for i, k in enumerate(keep) if k]], dropped


def fetch_from_finmind(stock_id, start_date=None, max_retries=3):
    """
    從 FinMind 抓取台股股價資料 (含 retry backoff)
    Args:
        stock_id: 台股代號 (純數字)
        start_date: 起始日期 (str 'YYYY-MM-DD')，預設抓 10 年
        max_retries: 最大重試次數 (一般錯誤用；429 直接拋出讓上層處理)
    Raises:
        FinMindRateLimitError: 429 rate limit，上層應暫停而非跳過
    """
    import time as _time
    for attempt in range(max_retries):
        try:
            if attempt > 0:
                wait = 2 ** attempt
                logger.warning("FinMind retry %d/%d for %s, waiting %ds", attempt+1, max_retries, stock_id, wait)
                _time.sleep(wait)

            logger.info("Fetching %s from FinMind", stock_id)
            dl = get_finmind_loader()
            if start_date is None:
                start_date = '2016-01-01'

            df = dl.taiwan_stock_daily(stock_id=stock_id, start_date=start_date)

            if df.empty:
                return pd.DataFrame()

            # 標準化欄位
            df['date'] = pd.to_datetime(df['date'])
            df = df.set_index('date')
            df = df.rename(columns={
                'open': 'Open',
                'max': 'High',
                'min': 'Low',
                'close': 'Close',
                'Trading_Volume': 'Volume'
            })

            cols = ['Open', 'High', 'Low', 'Close', 'Volume']
            if 'Trading_money' in df:
                df['trading_value'] = pd.to_numeric(df['Trading_money'], errors='coerce')
                cols.append('trading_value')
            df = df[cols].astype(float)

            return df
        except Exception as e:
            err_str = str(e)
            is_rate_limit = '429' in err_str or 'rate' in err_str.lower()

            if is_rate_limit:
                # 429: raise immediately so scanner can pause globally
                raise FinMindRateLimitError(
                    f"FinMind 429 rate limit for {stock_id}") from e

            logger.error("FinMind download error for %s: %s", stock_id, e)
            if attempt == max_retries - 1:
                return pd.DataFrame()
    return pd.DataFrame()

def _tw_index_prices(symbol, force_update):
    """Prefer the maintained TAIEX history. Yahoo's index symbols take no exchange suffix."""
    from pathlib import Path
    from cache_manager import CACHE_DIR
    from tw_calendar import expected_tw_data_date

    official = pd.DataFrame()
    path = Path(CACHE_DIR) / 'TAIEX_price.parquet'
    if symbol == '^TWII' and path.is_file():
        try:
            data = pd.read_parquet(path)
            data = data.loc[data['stock_id'].eq('TAIEX')].copy()
            data['date'] = pd.to_datetime(data['date'], errors='raise')
            cols = {'open': 'Open', 'max': 'High', 'min': 'Low', 'close': 'Close',
                    'Trading_Volume': 'Volume'}
            official = data.set_index('date')[list(cols)].rename(columns=cols).sort_index()
            official = official[~official.index.duplicated(keep='last')].dropna()
        except (OSError, ValueError, KeyError) as exc:
            logger.warning('Cannot load TAIEX index history: %s', exc)
    if not official.empty:
        last = official.index[-1]
        if not force_update and last.date() >= expected_tw_data_date(datetime.time(13, 45)):
            return official
        fresh = yf_history(symbol, start=last.date().isoformat(), auto_adjust=False, timeout=30)
        if fresh.empty:
            return official
        return pd.concat([official, fresh.loc[fresh.index > last]])
    return yf_history(symbol, period='10y', auto_adjust=False, timeout=30)


def load_and_resample(source, force_update=False, *, latest_possible_session=None):
    """
    智慧數據載入器：
    1. 若輸入是字串 (Ticker) -> 智慧抓取 (.TW -> .TWO -> FinMind)
    2. 若輸入是 DataFrame (CSV) -> 直接使用並自動產生週線
    latest_possible_session 是投組能確定的最近收盤日，供該頁校正快取新鮮度。
    """
    df_day = pd.DataFrame()
    df_week = pd.DataFrame()
    ticker_name = "Unknown"
    stock_meta = {'name': 'Unknown', 'sector': '', 'currency': ''}

    # 情境 A: 傳入的是股票代號 (字串)
    if isinstance(source, str) and source.strip().startswith('^') and is_tw(source):
        ticker_name = source.strip().upper()
        df_day = _tw_index_prices(ticker_name, force_update)
        stock_meta = {'name': ticker_name, 'sector': '', 'currency': 'TWD'}
    elif isinstance(source, str):
        raw_input = source.strip()
        
        # [CACHE] Initialize Cache Manager
        from cache_manager import CacheManager
        cm = CacheManager()
        
        # 1. 嘗試讀取快取 (Price Data)
        cached_df, status, last_date = cm.load_cache(raw_input, 'price', force_reload=force_update)

        if latest_possible_session is not None and not cached_df.empty:
            last_bar = cached_df.index[-1]
            if last_bar.date() <= latest_possible_session:
                # 以實際資料日為準。快取預設用台北時間，包含對美股無意義的盤中 TTL。
                # 最近兩根須有完整 OHLCV，否則仍走原本的增量補價。
                recent = cached_df.tail(2).reindex(columns=['Open', 'High', 'Low', 'Close', 'Volume'])
                covered = (last_bar.date() == latest_possible_session and len(recent) == 2
                           and cached_df.index.is_monotonic_increasing and cached_df.index.is_unique
                           and np.isfinite(recent).all().all() and (recent['Close'] >= 0.01).all())
                if covered:
                    status = 'hit'
                else:
                    status, last_date = 'partial', last_bar
        
        if status == "hit" and not cached_df.empty:
            logger.debug("Cache hit: %s (local)", raw_input)
            df_day = cached_df
            ticker_name = raw_input
            stock_meta = get_stock_info_smart(ticker_name)
            
        elif status == "partial" and not cached_df.empty:
            logger.info("Incremental update: %s (cache through %s)", raw_input, last_date.date())
            ticker_name = raw_input
            
            # 從 last_date 本身起算，不是隔天 —— cache 最後一列若是先前盤中寫入的
            # 未完成 bar，這次會被重抓的真收盤覆寫（下方 concat 用 keep='last'）。
            # 只 +1 天的話那根壞 bar 永遠落在抓取範圍外，不會自己好。多抓一天成本可忽略。
            start_date_new = last_date.strftime('%Y-%m-%d')
            
            # Download only new data — 台股優先 FinMind，美股用 yfinance
            new_df = pd.DataFrame()
            incremental_failed = False
            # Skip yfinance if start_date_new is past UTC today — yfinance uses
            # UTC for its default "end=today" and will error with start>end when
            # the scanner runs past local midnight but before UTC midnight
            # (e.g., 00:00-08:00 TW time on day D means UTC is still day D-1).
            today_utc = datetime.datetime.now(datetime.timezone.utc).date()
            start_dt_parsed = datetime.datetime.strptime(start_date_new, '%Y-%m-%d').date()
            yf_would_error = start_dt_parsed > today_utc
            try:
                # ⚠️ 用 is_tw()（數字開頭）而非 raw_input.isdigit()：主動型 ETF
                # `00981A` 的 isdigit() 是 False，會掉進美股分支用裸代號打 yfinance
                # → Yahoo 404，且增量只從 cache 尾端往後抓，那檔 cache 永遠不會更新。
                # FinMind / yfinance 都吃**不帶後綴**的核心代號，所以一律傳 tw_core()。
                if is_tw(raw_input):
                     tw_id = tw_core(raw_input)
                     # 台股: FinMind 優先 (格式乾淨，無多層 header 問題)
                     new_df = fetch_from_finmind(tw_id, start_date=start_date_new)
                     if new_df.empty and not yf_would_error:
                         # Fallback: yfinance
                         try_ticker = f"{tw_id}.TW"
                         new_df = yf_history(try_ticker, start=start_date_new, interval='1d', progress=False, auto_adjust=False, timeout=30)
                         if new_df.empty:
                             try_ticker = f"{tw_id}.TWO"
                             new_df = yf_history(try_ticker, start=start_date_new, interval='1d', progress=False, auto_adjust=False, timeout=30)
                elif not yf_would_error:
                     # 美股: yfinance
                     new_df = yf_history(raw_input, start=start_date_new, interval='1d', progress=False, auto_adjust=False, timeout=30)
                # else: start_dt is beyond UTC today, skip yf (no data possible anyway)
            except Exception as e:
                logger.warning("Incremental update failed (%s), falling back to full refetch", e)
                incremental_failed = True

            if incremental_failed:
                # Force full re-download instead of using stale cache
                status = "miss"
                df_day = pd.DataFrame()  # Force the subsequent full-download path
            elif not new_df.empty:
                 # Standardize Index Name
                 # yf download might have timezone, cache usually doesn't.
                 # Ensure consistency?
                 if isinstance(new_df.columns, pd.MultiIndex):
                     new_df.columns = new_df.columns.get_level_values(0)
                 
                 # Concat
                 # Ensure no duplicates
                 if is_tw(raw_input):
                     from tools.tw_panel import retain_trading_value
                     new_df = retain_trading_value(cached_df, new_df)
                 df_day = pd.concat([cached_df, new_df])
                 df_day = df_day[~df_day.index.duplicated(keep='last')]
                 df_day.sort_index(inplace=True)
                 
                 logger.info("Incremental update done: +%d rows for %s", len(new_df), raw_input)
                 ticker_name = raw_input
                 if is_tw(raw_input):
                      stock_meta = get_stock_info_smart(raw_input)
                 else:
                      stock_meta['name'] = ticker_name

                 # Save merged Cache —— 未收盤定案的 bar 不落地（df_day 仍保留供盤中顯示）。
                 # 這裡對整段 df_day 過濾而非只過濾 new_df，順帶把先前盤中誤寫進 cache
                 # 的當日壞 bar 一併清掉。
                 df_for_disk, _unsettled = drop_unsettled_bars(df_day, _market_of(raw_input))
                 if _unsettled:
                     logger.info("Unsettled bar(s) not written to cache for %s: %s",
                                 raw_input, [str(d) for d in _unsettled])
                 if not df_for_disk.empty:
                     cm.save_cache(raw_input, df_for_disk, 'price')
            else:
                 # FinMind/yfinance 都沒有 new bar — 盤中嘗試從 mis.twse 拼 today partial
                 today_bar = _try_intraday_quote_as_today_bar(raw_input)
                 if today_bar is not None and not today_bar.empty:
                     df_day = pd.concat([cached_df, today_bar])
                     df_day = df_day[~df_day.index.duplicated(keep='last')]
                     df_day.sort_index(inplace=True)
                     ticker_name = raw_input
                     stock_meta = get_stock_info_smart(ticker_name)
                     # 注意：mis.twse partial bar 不寫 disk cache (盤中還會變)
                 else:
                     # No new data found (maybe holiday / 美股 / mis.twse miss), trust cache
                     logger.debug("No new data (likely holiday), using cached")
                     df_day = cached_df
                     ticker_name = raw_input
                     stock_meta = get_stock_info_smart(ticker_name)
                 
        if df_day.empty: # Either status="miss" or partial failed catastrophically
            # Cache Miss - Start Download
            # 1. 如果是台股（數字開頭，含主動型 ETF），啟動智慧判斷序列
            #    ⚠️ 不可用 raw_input.isdigit()：`00981A` 會掉到美股分支打裸代號 → 404。
            if is_tw(raw_input):
                tw_id = tw_core(raw_input)
                # 台股: FinMind 優先 (格式乾淨、穩定、免費 20 年資料)
                logger.info("Downloading %s (FinMind first)", tw_id)
                df_day = fetch_from_finmind(tw_id)
                ticker_name = raw_input

                if df_day.empty:
                    # Fallback 1: yfinance .TW (上市)
                    try_ticker = f"{tw_id}.TW"
                    logger.info("FinMind empty for %s, trying %s via yfinance", tw_id, try_ticker)
                    df_day = yf_history(try_ticker, period='10y', interval='1d', progress=False, auto_adjust=False, timeout=30)
                    if not df_day.empty:
                        ticker_name = try_ticker

                if df_day.empty:
                    # Fallback 2: yfinance .TWO (上櫃)
                    try_ticker = f"{tw_id}.TWO"
                    logger.info("Trying %s via yfinance", try_ticker)
                    df_day = yf_history(try_ticker, period='10y', interval='1d', progress=False, auto_adjust=False, timeout=30)
                    if not df_day.empty:
                        ticker_name = try_ticker

                # 取得台股中文資訊
                stock_meta = get_stock_info_smart(ticker_name)

            else:
                # 2. 美股 (如 TSM, AAPL)，直接透過 yfinance
                ticker_name = raw_input
                logger.info("Downloading %s via yfinance", ticker_name)
                df_day = yf_history(ticker_name, period='10y', interval='1d', progress=False, auto_adjust=False, timeout=30)
                stock_meta['name'] = ticker_name
            
            # yfinance 新版對單一 ticker 回 MultiIndex columns ([('Close','AAPL'),...])
            # -> df['Close'] 變 DataFrame, 害 save_cache / 技術分析 pd.to_numeric 炸
            # (美股必走 yfinance, cache miss 時 100% 觸發)。攤平成單層 OHLCV 欄名。
            if not df_day.empty and isinstance(df_day.columns, pd.MultiIndex):
                df_day.columns = df_day.columns.get_level_values(0)
            # [CACHE] Save to Cache —— 同增量路徑：盤中未定案的當日 bar 不落地
            if not df_day.empty:
                 df_for_disk, _unsettled = drop_unsettled_bars(df_day, _market_of(raw_input))
                 if _unsettled:
                     logger.info("Unsettled bar(s) not written to cache for %s: %s",
                                 raw_input, [str(d) for d in _unsettled])
                 if not df_for_disk.empty:
                     cm.save_cache(raw_input, df_for_disk, 'price')

    # 情境 B: 傳入的是 CSV 資料 (DataFrame)
    elif isinstance(source, pd.DataFrame):
        logger.info("Processing uploaded CSV data")
        ticker_name = "Uploaded_Data"
        df_day = source.copy()
        stock_meta['name'] = "CSV Data"
        
        # 確保 Index 是 Datetime
        if not isinstance(df_day.index, pd.DatetimeIndex):
            for col in df_day.columns:
                if 'date' in col.lower() or '時間' in col:
                    df_day[col] = pd.to_datetime(df_day[col])
                    df_day.set_index(col, inplace=True)
                    break
        
        # 確保欄位名稱標準化
        df_day.columns = [c.capitalize() for c in df_day.columns] 

    # -----------------------------------------------
    # 統一處理週線生成 (Resample)
    # -----------------------------------------------
    
    if not df_day.empty:
        # 清洗 MultiIndex
        if isinstance(df_day.columns, pd.MultiIndex):
            df_day.columns = df_day.columns.get_level_values(0)

        # [Defensive] Ensure Index is DatetimeIndex (Crucial for Cache Loaded Data)
        if not isinstance(df_day.index, pd.DatetimeIndex):
            logger.warning("Index is not DatetimeIndex, attempting conversion")
            try:
                # Force Coerce
                df_day.index = pd.to_datetime(df_day.index, errors='coerce')
                logger.debug("Index conversion result: %s", type(df_day.index))
                
                # Drop NaT (invalid dates)
                if df_day.index.isna().any():
                     logger.warning("Found NaT in index after conversion, dropping")
                     df_day = df_day[df_day.index.notna()]
                     
            except Exception as e:
                logger.error("Index conversion failed: %s", e)
                raise ValueError(f"Index conversion failed: {e}")

        # [Defensive] Ensure Columns are Numeric
        cols_to_numeric = ['Open', 'High', 'Low', 'Close', 'Volume']
        for col in cols_to_numeric:
            if col in df_day.columns:
                try:
                    df_day[col] = pd.to_numeric(df_day[col], errors='coerce')
                except Exception as e:
                    logger.warning("Column %s conversion failed: %s", col, e)
        
        # Clean up any rows that became NaN after coercion
        if df_day[cols_to_numeric].isna().any().any():
            logger.warning("Found NaN values after numeric conversion, dropping")
            df_day = df_day.dropna(subset=cols_to_numeric)

        # 自動生成週線
        logic = {
            'Open': 'first', 'High': 'max', 'Low': 'min', 'Close': 'last', 'Volume': 'sum'
        }
        agg_logic = {k: v for k, v in logic.items() if k in df_day.columns}
        
        df_week = df_day.resample('W-FRI').agg(agg_logic)
        # 移除 resample 產生的空週 (連假/無交易日)，避免 rolling 指標被 NaN 行毒化
        df_week = df_week.dropna(subset=['Close'])

    return ticker_name, df_day, df_week, stock_meta

# ==========================================
# 修改後的主程式：支援 CSV 與 Ticker
# ==========================================

def plot_dual_timeframe(source, force_update=False):
    """
    主程式：接受 '代號' 或 'DataFrame' 進行雙週期分析
    """
    # 1. 呼叫智慧載入器
    ticker, df_day, df_week, stock_meta = load_and_resample(source, force_update=force_update)
    
    # 檢查是否有數據
    if df_day.empty:
        logger.error("No price data available (all sources failed)")
        return {}, {'Error': '無法取得數據，請確認代號或網路狀態'}, pd.DataFrame(), pd.DataFrame(), {}

    logger.info("Starting dual-timeframe analysis for %s", ticker)
    
    figures = {}
    errors = {}

    # 2. 繪製週線
    if not df_week.empty:
        try:
            df_week = calculate_all_indicators(df_week)
            fig_week = plot_interactive_chart(ticker, df_week, "Trend (Long)", "Weekly")
            figures['Weekly'] = fig_week
        except Exception as e:
            errors['Weekly'] = f"週線計算錯誤: {e}"
            logger.error("Weekly indicator calc error for %s: %s", ticker, e)
    else:
        errors['Weekly'] = "無週線數據"

    # 3. 繪製日線 (取最近 1 年繪圖 optimize)
    if not df_day.empty:
        try:
            # 為了運算指標精確，先算全部，再切最近1年繪圖? No, plot_single_chart handles tail.
            # But calculating indicators on 3 years of daily data is fine.
            df_day = calculate_all_indicators(df_day)
            fig_day = plot_interactive_chart(ticker, df_day, "Action (Short)", "Daily")
            figures['Daily'] = fig_day
        except Exception as e:
            errors['Daily'] = f"日線計算錯誤: {e}"
            logger.error("Daily indicator calc error for %s: %s", ticker, e)
    else:
        errors['Daily'] = "無日線數據"
        
    return figures, errors, df_week, df_day, stock_meta

def plot_single_chart(ticker, df, title_suffix, timeframe_label):
    """繪製單張圖表 (包含 5 個面板)"""
    import mplfinance as mpf
    
    # 裁切數據: 週線看 100 根 (約2年), 日線看 120 根 (約半年)
    bars = 100 if timeframe_label == 'Weekly' else 120
    plot_df = df.tail(bars).copy()

    # 設定面板 (Subplots)
    apds = []

    # Helper: 安全添加 plot 的小函數
    def add_plot_safe(name, series, **kwargs):
        try:
            # 檢查是否全為 NaN
            vals = series.values
            if pd.isna(vals).all():
                # print(f"DEBUG: Skipping {name} (All NaN)")
                return

            apds.append(mpf.make_addplot(series, **kwargs))
        except Exception as e:
            logger.warning("Error adding plot %s: %s", name, e)
            
    # Panel 0: 主圖
    add_plot_safe("MA_Lines", plot_df[['MA5', 'MA10', 'MA20']], width=1.0)
    add_plot_safe("MA60", plot_df['MA60'], color='#32CD32', width=1.5)
    add_plot_safe("BB_Up", plot_df['BB_Up'], color='gray', linestyle='--', alpha=0.5)
    add_plot_safe("BB_Lo", plot_df['BB_Lo'], color='gray', linestyle='--', alpha=0.5)
    # add_plot_safe("Tenkan", plot_df['Tenkan'], color='cyan', linestyle=':', width=0.8) # Removed per user request
    # add_plot_safe("Kijun", plot_df['Kijun'], color='brown', linestyle=':', width=0.8) # Removed per user request
    add_plot_safe("ATR_Stop", plot_df['ATR_Stop'], color='purple', type='scatter', markersize=6, marker='_')

    # Magic Nine (TD Sequential) Markers
    # 只標示 "9" 轉折點
    # Buy Setup 9: 出現在低檔，提示買進 (marker='^', color='red')
    # Sell Setup 9: 出現在高檔，提示賣出 (marker='v', color='green')
    
    # 製作只包含 9 的 Series，其餘 NaN
    td_buy_9 = plot_df['TD_Buy_Setup'].apply(lambda x: x if x == 9 or x == 13 else np.nan) # 9 or 13
    td_sell_9 = plot_df['TD_Sell_Setup'].apply(lambda x: x if x == 9 or x == 13 else np.nan)
    
    # 為了位置好看，Buy 9 畫在 Low 下方，Sell 9 畫在 High 上方
    td_buy_vals = plot_df['Low'] * 0.99
    td_buy_vals = td_buy_vals.where(td_buy_9.notna(), np.nan)
    
    td_sell_vals = plot_df['High'] * 1.01
    td_sell_vals = td_sell_vals.where(td_sell_9.notna(), np.nan) # Fix: Apply filter!

    # Restore missing plot calls
    add_plot_safe("TD_Buy_9", td_buy_vals, type='scatter', markersize=15, marker='^', color='red')
    add_plot_safe("TD_Sell_9", td_sell_vals, type='scatter', markersize=15, marker='v', color='green')
    
    # 檢查成交量是否有效
    use_volume = True
    if 'Volume' not in plot_df.columns:
        use_volume = False
    else:
        vol_clean = plot_df['Volume'].fillna(0)
        if (vol_clean == 0).all():
            logger.warning("Invalid volume detected (all zeros), hiding volume panel")
            use_volume = False

    if len(plot_df) < 2:
        raise ValueError("數據行數不足，無法繪圖 (Less than 2 rows)")

    fig, axes = mpf.plot(plot_df, type='candle', addplot=apds, 
             volume=use_volume, 
             returnfig=True)
    
    # --------------------------------------------------------
    # 手動標註 Magic Nine 數字 (6, 7, 8, 9)
    # mplfinance 的 x 軸在 candle 模式下是 0, 1, 2... 的整數序列
    # --------------------------------------------------------
    ax_main = axes[0]
    
    # 預先取得欄位以免一直 access
    td_buys = plot_df['TD_Buy_Setup'].values
    td_sells = plot_df['TD_Sell_Setup'].values
    lows = plot_df['Low'].values
    highs = plot_df['High'].values
    
    for i in range(len(plot_df)):
        b_val = td_buys[i]
        if b_val >= 6:
            # 畫在 Low 下方一點點
            label = str(int(b_val))
            # 微調位置: Low * 0.98 (如果是 9 號有三角形，避開一下)
            pos_y = lows[i] * 0.995 if b_val != 9 else lows[i] * 0.98 
            ax_main.text(i, pos_y, label, 
                         color='red', fontsize=6, 
                         ha='center', va='top', fontweight='bold')
                         
        # Sell Setup >= 6
        s_val = td_sells[i]
        if s_val >= 6:
            # 畫在 High 上方一點點
            label = str(int(s_val))
            pos_y = highs[i] * 1.005 if s_val != 9 else highs[i] * 1.02
            ax_main.text(i, pos_y, label, 
                         color='green', fontsize=6, 
                         ha='center', va='bottom', fontweight='bold')

    return fig

def plot_interactive_chart(ticker, df, title_suffix, timeframe_label):
    """
    使用 Plotly 繪製互動式 K 線圖 (含成交量、指標)
    """
    import plotly.graph_objects as go
    from plotly.subplots import make_subplots

    # 裁切數據
    # 裁切數據
    bars = 100 if timeframe_label == 'Weekly' else 120
    plot_df = df.tail(bars).copy()
    
    # [FIX] 1. Remove empty rows (essential for Weekly resampled data) to prevents gaps
    plot_df = plot_df.dropna(subset=['Close'])

    # [FIX] 1.5. 指標 NaN 修補 — 孤立 NaN 前向填充 (limit=2)，防止線圖斷裂
    indicator_cols = [c for c in plot_df.columns if c not in
                      ['Open','High','Low','Close','Volume','Pattern','Pattern_Type',
                       'Supertrend_Dir','TD_Buy_Setup','TD_Sell_Setup']]
    for col in indicator_cols:
        if col in plot_df.columns and plot_df[col].isna().any():
            plot_df[col] = plot_df[col].ffill(limit=2)

    # [FIX] 2. Format Date Index to String (YYYY-MM-DD) removes HH:MM:SS
    if isinstance(plot_df.index, pd.DatetimeIndex):
        plot_df.index = plot_df.index.strftime('%Y-%m-%d')

    # Check volume
    use_volume = True
    if 'Volume' not in plot_df.columns:
        use_volume = False
    else:
        vol_check = plot_df['Volume'].fillna(0)
        if (vol_check == 0).all():
            use_volume = False

    # Create Subplots
    rows = 2 if use_volume else 1
    row_heights = [0.7, 0.3] if use_volume else [1.0]
    vertical_spacing = 0.03

    fig = make_subplots(
        rows=rows, cols=1, 
        shared_xaxes=True, 
        vertical_spacing=vertical_spacing,
        row_heights=row_heights,
        specs=[[{"secondary_y": False}], [{"secondary_y": False}]] if use_volume else [[{"secondary_y": False}]]
    )

    # 1. Candlestick (K線)
    # Colors: Up=Red, Down=Green (Taiwan Style)
    # Plotly default: increasing.line.color, decreasing.line.color
    
    # Create Custom Hover Text (to force Chinese labels in Unified Mode)
    # Unified mode usually ignores hovertemplate header/labels, so we pass the whole block as 'text'
    custom_hover_text = [
        f"日期: {idx}<br>開盤: {o:.2f}<br>最高: {h:.2f}<br>最低: {l:.2f}<br>收盤: {c:.2f}"
        for idx, o, h, l, c in zip(plot_df.index, plot_df['Open'], plot_df['High'], plot_df['Low'], plot_df['Close'])
    ]

    fig.add_trace(go.Candlestick(
        x=plot_df.index,
        open=plot_df['Open'],
        high=plot_df['High'],
        low=plot_df['Low'],
        close=plot_df['Close'],
        name='K線',
        increasing_line_color='red', 
        decreasing_line_color='green',
        increasing_fillcolor='red', # Optional: fill body
        decreasing_fillcolor='green',
        hoverinfo='skip' # [FIX] Hide default English labels completely
    ), row=1, col=1)

    # [FIX] Add invisible Scatter trace to provide the custom localized hover info
    # This works better with 'unified' hovermode than trying to override Candlestick
    fig.add_trace(go.Scatter(
        x=plot_df.index,
        y=plot_df['Close'], # Follow Close price for position
        mode='markers',
        marker=dict(opacity=0), # Invisible
        name='K線', # Header in unified box
        text=custom_hover_text,
        hovertemplate="%{text}<extra></extra>", # Only show custom text
        showlegend=False
    ), row=1, col=1)

    # 2. Indicators (MA, BB, etc.) - Only add if they exist
    # Helper: 只繪製有效 (非 NaN) 的部分，避免開頭空白段
    def _add_line_trace(series, name, color, width=1, dash=None, visible=True, secondary=False):
        """Add a line trace, skipping if all NaN."""
        valid = series.dropna()
        if valid.empty:
            return
        fig.add_trace(go.Scatter(
            x=valid.index, y=valid,
            mode='lines', name=name,
            line=dict(color=color, width=width, dash=dash) if dash else dict(color=color, width=width),
            hovertemplate=f'{name}: %{{y:.2f}}<extra></extra>',
            connectgaps=True,
            visible=True if visible else 'legendonly'
        ), row=1, col=1)

    # MA Lines
    colors = {'MA5': 'white', 'MA10': 'orange', 'MA20': '#9370DB', 'MA60': '#32CD32', 'MA120': 'gray', 'MA240': 'brown'}
    for ma_name, color in colors.items():
        if ma_name in plot_df.columns:
            _add_line_trace(plot_df[ma_name], ma_name, color, width=1)

    # Bollinger Bands
    if 'BB_Up' in plot_df.columns and 'BB_Lo' in plot_df.columns:
        _add_line_trace(plot_df['BB_Up'], 'BB_Up', 'red', width=1.5)
        _add_line_trace(plot_df['BB_Lo'], 'BB_Lo', 'green', width=1.5)

    # Ichimoku Removed per user request
    # if 'Tenkan' in plot_df.columns: ...

    # VWAP (法人成本線)
    if 'VWAP' in plot_df.columns:
        _add_line_trace(plot_df['VWAP'], 'VWAP', '#FFD700', width=2, dash='dot')

    # Supertrend (趨勢翻轉指標)
    if 'Supertrend' in plot_df.columns and 'Supertrend_Dir' in plot_df.columns:
        st_dir = plot_df['Supertrend_Dir']
        st_val = plot_df['Supertrend']
        # 在方向切換處讓兩條線重疊一個點，消除斷口
        st_bull = st_val.where(st_dir == 1, np.nan).copy()
        st_bear = st_val.where(st_dir == -1, np.nan).copy()
        for i in range(1, len(st_dir)):
            if st_dir.iloc[i] != st_dir.iloc[i-1]:
                # 切換點: 讓前一方向的線延伸到切換點
                st_bull.iloc[i] = st_val.iloc[i]
                st_bear.iloc[i] = st_val.iloc[i]
                st_bull.iloc[i-1] = st_val.iloc[i-1]
                st_bear.iloc[i-1] = st_val.iloc[i-1]

        st_bull_valid = st_bull.dropna()
        st_bear_valid = st_bear.dropna()
        if not st_bull_valid.empty:
            fig.add_trace(go.Scatter(
                x=st_bull_valid.index, y=st_bull_valid,
                mode='lines', name='Supertrend 多',
                line=dict(color='#00FF7F', width=2),
                hovertemplate='ST多: %{y:.2f}<extra></extra>',
                connectgaps=False
            ), row=1, col=1)
        if not st_bear_valid.empty:
            fig.add_trace(go.Scatter(
                x=st_bear_valid.index, y=st_bear_valid,
                mode='lines', name='Supertrend 空',
                line=dict(color='#FF4500', width=2),
                hovertemplate='ST空: %{y:.2f}<extra></extra>',
                connectgaps=False
            ), row=1, col=1)

    # ATR Stop
    if 'ATR_Stop' in plot_df.columns:
        fig.add_trace(go.Scatter(
            x=plot_df.index, y=plot_df['ATR_Stop'],
            mode='markers', name='ATR_Stop',
            marker=dict(symbol='line-ew', color='purple', size=10, line=dict(width=2)),
            hovertemplate='ATR_Stop: %{y:.2f}<extra></extra>',
            visible='legendonly' # Hidden by default per user request
        ), row=1, col=1)
    
    # 3. Magic Nine Markers
    if 'TD_Buy_Setup' in plot_df.columns:
        # Buy 9 (Triangle Up, Red)
        buy_mask = (plot_df['TD_Buy_Setup'] == 9) | (plot_df['TD_Buy_Setup'] == 13)
        buy_pts = plot_df[buy_mask]
        if not buy_pts.empty:
            fig.add_trace(go.Scatter(
                x=buy_pts.index, y=buy_pts['Low'] * 0.99,
                mode='markers+text', name='TD Buy 9',
                marker=dict(symbol='triangle-up', color='red', size=10),
                text=buy_pts['TD_Buy_Setup'].astype(str),
                textposition="bottom center"
            ), row=1, col=1)

    if 'TD_Sell_Setup' in plot_df.columns:
        # Sell 9 (Triangle Down, Green)
        sell_mask = (plot_df['TD_Sell_Setup'] == 9) | (plot_df['TD_Sell_Setup'] == 13)
        sell_pts = plot_df[sell_mask]
        if not sell_pts.empty:
            fig.add_trace(go.Scatter(
                x=sell_pts.index, y=sell_pts['High'] * 1.01,
                mode='markers+text', name='TD Sell 9',
                marker=dict(symbol='triangle-down', color='green', size=10),
                text=sell_pts['TD_Sell_Setup'].astype(str),
                textposition="top center"
            ), row=1, col=1)

    # 4. Volume Chart
    if use_volume:
        # Color based on Close change (Standard Taiwan: Red if Close > Open, Green otherwise. 
        # Actually usually Close > PrevClose, but candlestick convention is often Close > Open)
        # Check standard: usually matches candle color.
        colors_vol = ['red' if row['Close'] >= row['Open'] else 'green' for i, row in plot_df.iterrows()]
        
        fig.add_trace(go.Bar(
            x=plot_df.index, 
            y=plot_df['Volume'],
            name='成交量',
            marker_color=colors_vol
        ), row=2, col=1)

    # ----------------------------------------------------
    # 7. Candlestick Patterns (Markers)
    # ----------------------------------------------------
    try:
        pat_df = identify_patterns(plot_df)
        # Filter where patterns are found
        bullish_pats = pat_df[pat_df['Pattern_Type'] == 'Bullish']
        bearish_pats = pat_df[pat_df['Pattern_Type'] == 'Bearish']
        neutral_pats = pat_df[pat_df['Pattern_Type'] == 'Neutral']
        
        # Bullish Markers (Purple Triangle Up)
        if not bullish_pats.empty:
            # Align with original df index to get Low prices
            bull_marker_y = plot_df.loc[bullish_pats.index, 'Low'] * 0.99
            
            fig.add_trace(go.Scatter(
                x=bullish_pats.index,
                y=bull_marker_y,
                mode='markers',
                marker=dict(symbol='triangle-up', size=8, color='purple'),
                name='Bullish Pattern',
                text=bullish_pats['Pattern'],
                hovertemplate='%{x}<br>Pattern: %{text}<extra></extra>'
            ), row=1, col=1)

        # Bearish Markers (Orange Triangle Down)
        if not bearish_pats.empty:
             bear_marker_y = plot_df.loc[bearish_pats.index, 'High'] * 1.01
             
             fig.add_trace(go.Scatter(
                x=bearish_pats.index,
                y=bear_marker_y,
                mode='markers',
                marker=dict(symbol='triangle-down', size=8, color='orange'),
                name='Bearish Pattern',
                text=bearish_pats['Pattern'],
                hovertemplate='%{x}<br>Pattern: %{text}<extra></extra>'
            ), row=1, col=1)

        # Neutral Markers (Yellow Diamond)
        if not neutral_pats.empty:
             neutral_marker_y = plot_df.loc[neutral_pats.index, 'High'] * 1.01 # Slightly above high like bearish? or on top?
             # Let's put equal to High * 1.005
             neutral_marker_y = plot_df.loc[neutral_pats.index, 'High'] * 1.005
             
             fig.add_trace(go.Scatter(
                x=neutral_pats.index,
                y=neutral_marker_y,
                mode='markers',
                marker=dict(symbol='diamond', size=6, color='yellow'),
                name='Neutral Pattern',
                text=neutral_pats['Pattern'],
                hovertemplate='%{x}<br>Pattern: %{text}<extra></extra>'
            ), row=1, col=1)
            
    except Exception as e:
        logger.warning("Pattern plot warning: %s", e)

    # Layout Configuration
    fig.update_layout(
        title=dict(text=f"{ticker} - {title_suffix} ({timeframe_label})", x=0.5), # Centered title
        xaxis_rangeslider_visible=False,
        hovermode='x unified', # Reverted to unified for single-box UI
        height=600 if use_volume else 450,
        margin=dict(l=50, r=50, t=50, b=50),
        legend=dict(orientation="v", yanchor="top", y=1, xanchor="left", x=1.02),
        dragmode='pan',  # TradingView/三竹 風格：預設拖曳=平移（而非 box zoom）
        modebar=dict(
            remove=['lasso2d', 'select2d', 'autoScale2d', 'toggleSpikelines'],
            orientation='v',
        ),
    )

    # Enable Spikelines for better "Ruler" feel — 跨 subplot crosshair（TradingView 風格）
    fig.update_xaxes(
        showspikes=True, spikemode='across', spikesnap='cursor', showline=True, spikedash='dash',
        spikecolor='rgba(180,180,180,0.6)', spikethickness=1,
        type='category',
        tickmode='auto',
        nticks=20  # Limit ticks to avoid clutter
    )
    fig.update_yaxes(
        showspikes=True, spikemode='across', spikesnap='cursor', spikedash='dash',
        spikecolor='rgba(180,180,180,0.6)', spikethickness=1,
    )

    return fig

if __name__ == "__main__":
    # 測試用
    plot_dual_timeframe('2330')
