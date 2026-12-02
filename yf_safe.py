"""yfinance 抓價的安全入口（App 行程內唯一入口）。不要再直接呼叫 `yf.download`。

為什麼需要：yfinance 的 `download()` 把每檔結果放在**模組層級的全域 dict**
（`yfinance.shared._DFS`），由背景 thread 寫入；每次呼叫先把 dict 重設，再等「dict 裡的筆數
>= 這次要的代號數」，最後把 dict 裡**所有**東西併起來回傳。後果有兩層：

1. 兩條 thread 同時呼叫時，A 會拿到 B 的 DataFrame（或兩檔併在一起）。
2. 一旦有一次呼叫提早返回，它自己那條還沒抓完的背景 thread 就變成「殘留」：稍後才把結果寫進
   **下一次呼叫**的 dict。之後即使完全循序呼叫，每一次都會拿到**前一次**要的那一檔 ——
   2026-11-11 實測：並行 40 次有 39 次拿到別檔；改成加鎖循序後，殘留 thread 仍讓 40 次全錯。

呼叫端一旦把欄位上代號那一層丟掉（`columns.get_level_values(0)`），就再也看不出這份資料其實
是別檔的。實際災情（2026-10-30 22:29 寫入、2026-11-11 查出）：投資組合頁兩輪執行重疊，9 個
美股 price cache 的 2026-10-22～10-28 被寫成別檔的價量（`GOOG` 存的是 S&P 500、`CRDO` 存的是
`VST`、`TSMX` 存的是 `TSM`），`^GSPC` 則少了四天。每一欄都是「合理的正數」，數值健康度檢查
全部擋不到。

對策：
- **單一代號**一律用 `yf_history()` —— 直接走 `yf.Ticker(sym).history()`，同步、不經過那個
  全域 dict，沒有混線也沒有殘留 thread 的問題。回傳形狀比照 `yf.download` 單檔攤平後的樣子。
- **多代號批次**才用 `yf_download()` —— 共用一把鎖、一次只跑一個，回傳前核對欄位上的代號
  都是這次要的，否則 raise。寧可這次抓不到，也不把別檔的資料交出去。

`tools/` 下的批次腳本各自是獨立的單執行緒行程，不受影響。
"""
from __future__ import annotations

import logging
import threading

import pandas as pd
import yfinance as yf

logger = logging.getLogger(__name__)

_DOWNLOAD_LOCK = threading.Lock()


class YFinanceTickerMismatch(RuntimeError):
    """`yf.download` 回傳的資料含有這次沒要求的代號（並行呼叫混線）。"""


def yf_history(ticker, *, period=None, start=None, end=None, interval='1d',
               auto_adjust=True, timeout=10, progress=False):
    """單一代號的歷史價量。參數與預設值比照 `yf.download(ticker, ...)`。

    回傳單層欄位（依字母排序，`auto_adjust=False` 時含 `Adj Close`）、日線為不帶時區的
    `DatetimeIndex`。抓不到一律回空 DataFrame —— 比照 `yf.download`，呼叫端都用 `.empty` 判斷；
    限流（429）這類 yfinance 會直接 raise 的錯誤在這裡記一筆 warning 後同樣回空表。
    `progress` 只為了與 `yf.download` 的呼叫寫法相容，這裡沒有進度列。
    """
    try:
        df = yf.Ticker(ticker).history(period=period, start=start, end=end, interval=interval,
                                       auto_adjust=auto_adjust, actions=False, timeout=timeout)
    except Exception as e:  # noqa: BLE001 - 與 yf.download 相同的契約：任何抓取失敗都是空表
        logger.warning("yfinance history failed for %s: %s: %s", ticker, type(e).__name__, e)
        return pd.DataFrame()
    if df is None or df.empty:
        return pd.DataFrame()
    if interval[-1] not in ('m', 'h'):          # 比照 download()：日線以上去掉交易所時區
        df.index = df.index.tz_localize(None)
    return df.reindex(sorted(df.columns), axis=1)


def _requested(tickers) -> set:
    """比照 yfinance 自己的正規化：字串可用逗號 / 空白分隔，代號一律大寫。"""
    if isinstance(tickers, str):
        tickers = tickers.replace(',', ' ').split()
    return {str(t).upper() for t in tickers}


def yf_download(tickers, **kwargs):
    """多代號批次：等同 `yf.download(tickers, **kwargs)`，但序列化執行並核對回傳的代號。

    回傳值的形狀完全不變（多層欄位照舊）。單一代號請改用 `yf_history()`。
    Raises:
        YFinanceTickerMismatch: 回傳的欄位含有別的代號。
    """
    with _DOWNLOAD_LOCK:
        df = yf.download(tickers, **kwargs)
    if df is None or df.empty or not isinstance(df.columns, pd.MultiIndex):
        return df
    if 'Ticker' not in df.columns.names:
        return df  # 沒有具名的代號層（舊版 yfinance），無從核對
    got = {str(t).upper() for t in df.columns.get_level_values('Ticker')}
    want = _requested(tickers)
    if not got <= want:
        raise YFinanceTickerMismatch(
            f"yf.download 要求 {sorted(want)}，卻拿到 {sorted(got)}（並行呼叫混線，資料已捨棄）")
    return df
