"""
投組報價層 — 現價 + 歷史價（💼 投資組合 tab，2026-07-01）

全部複用既有 fetcher，不自寫每日線：
  現價 get_current_prices(tickers, live):
    - 預設 (live=False)：load_and_resample 的最後日線收盤 + 前收，缺資料時仍可更新。
    - live=True 台股盤中：mis.twse ex_ch 批次（≤50/請求，一個投組 1~2 請求；真即時 tick）
    - live=True 美股：Yahoo v8 chart 逐檔（range=1d + interval=1m + includePrePost）。
        常規盤實測延遲數秒（近即時，非早年那句「15 分鐘延遲」）；盤前/盤後最新價取
        1 分 K 棒最後一根非空收盤（Yahoo meta 不給 pre/postMarketPrice 標量）。
  歷史價 get_price_history(tickers)：load_and_resample 的 df_day Close（供 Phase 3 NAV）。
  績效最新估值日缺價 performance_quotes：只接受同日正常盤報價，供當次暫估。

回傳 quote schema（每檔一個 dict）：
    {'price', 'prev_close', 'change_pct'(小數), 'currency'('TWD'|'USD'),
     'source'('mis.twse'|'yahoo'|'eod'|'none'), 'market_state', 'name', 'asof'}
"""
import logging
import math
import time
from datetime import datetime, time as market_time, timedelta
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import requests

import mis_twse_client
from cache_manager import INTRADAY_CACHE_TTL
from portfolio_store import detect_market, market_today, normalize_ticker
from technical_analysis import is_bar_settled, load_and_resample

logger = logging.getLogger(__name__)

_YF_UA = (
    'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
    '(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36'
)
# 美股用 v8 chart endpoint（單檔一 URL），參數 range=1d + interval=1m +
# includePrePost=true：
#   - meta.regularMarketPrice = 常規盤最後成交，實測延遲數秒（近即時，非早年那句
#     「15 分鐘延遲」——2026-07-10 量測 AAPL/NVDA/TSLA/SPY lag 0~4 秒）。
#   - 盤前/盤後最新價「不在 meta」（Yahoo 這個 endpoint 不給 pre/postMarketPrice
#     標量，marketState 也回 None），而在 1 分 K 棒 indicators.quote.close 裡，取最後
#     一根非空收盤。盤別改用 meta.currentTradingPeriod 的 pre/regular/post 時間窗判斷。
#   - range=1d 時 meta.chartPreviousClose/previousClose 即為前一交易日常規盤收盤
#     （range=5d 時 chartPreviousClose 會是視窗基準日、非昨收，故不可用 5d）。
# 實測本機 v7 /quote 被擋(401 Unauthorized，market-pulse 靠 Cloudflare Worker IP 才行)，
# v8 chart 則回 200。無 mis 的硬節流，投組數檔迴圈即可。
_YF_CHART_URL = 'https://query1.finance.yahoo.com/v8/finance/chart/{sym}'


def _now_epoch() -> float:
    """現在時間 (epoch 秒)。抽成函式方便測試注入盤別。"""
    return time.time()


def _empty_quote(ticker: str, source: str = 'none') -> dict:
    return {'price': None, 'prev_close': None, 'change_pct': None,
            'currency': 'TWD' if detect_market(ticker) == 'tw' else 'USD',
            'source': source, 'market_state': None, 'name': None, 'asof': None}


def _pct(price, prev):
    if price is None or prev in (None, 0):
        return None
    return (price - prev) / prev


# ====================================================================
#  美股：Yahoo Finance v8 chart（單檔迴圈；常規盤近即時 + 盤前盤後）
# ====================================================================

def _yahoo_chart_result(symbol: str) -> dict:
    """Return the first Yahoo v8 chart result for a symbol, or None.

    range=1d + interval=1m + includePrePost=true：回應同時帶常規盤與盤前/盤後的
    1 分 K 棒，meta 含 currentTradingPeriod（判斷盤別）與 previousClose（前一交易日收）。

    被擋（401 / 429）時必須丟例外：舊版直接 `r.json()`，Yahoo 的錯誤 body 解出來沒有
    `chart.result`，於是回 None，呼叫端的 `continue` 靜默跳過該檔 —— 畫面上仍寫「即時」
    卻整批沒有報價，看不出是被擋還是真的沒資料（2026-08-02 code review）。
    `raise_for_status()` 丟的 HTTPError 是 RequestException 子類，呼叫端既有的
    except 分支會記錄它。
    """
    r = requests.get(_YF_CHART_URL.format(sym=symbol),
                     params={'range': '1d', 'interval': '1m',
                             'includePrePost': 'true'},
                     headers={'User-Agent': _YF_UA}, timeout=15)
    r.raise_for_status()
    j = r.json()
    res = (j.get('chart', {}) or {}).get('result')
    return res[0] if res else None


def _prev_close(meta: dict) -> float | None:
    """前收（前一交易日常規盤收盤）。range=1d 時 chartPreviousClose 即為正解。"""
    for key in ('previousClose', 'chartPreviousClose', 'regularMarketPreviousClose'):
        v = meta.get(key)
        if v is not None:
            try:
                return float(v)
            except (TypeError, ValueError):
                continue
    return None


def _classify_period(now_epoch: float, ctp: dict) -> str | None:
    """用 meta.currentTradingPeriod 的 pre/regular/post 時間窗判斷現在盤別。

    回 'PRE' | 'REGULAR' | 'POST' | 'CLOSED'；無 currentTradingPeriod 回 None。
    """
    if not ctp:
        return None
    for state, key in (('PRE', 'pre'), ('REGULAR', 'regular'), ('POST', 'post')):
        w = ctp.get(key) or {}
        start, end = w.get('start'), w.get('end')
        if start is not None and end is not None and start <= now_epoch < end:
            return state
    return 'CLOSED'


def _last_extended_bar(result: dict, now_epoch: float):
    """回 (price, epoch) = 最後一根「時間 <= now」的非空 1 分 K 棒收盤；無則 (None, None)。

    盤前/盤後用：Yahoo meta 不給 pre/postMarketPrice 標量，最新成交只在 K 棒裡。
    以 now 上界過濾，避免抓到尚未成交（未來）或跨盤別的 K 棒。
    """
    try:
        ts = result.get('timestamp') or []
        quotes = (result.get('indicators', {}) or {}).get('quote') or [{}]
        closes = quotes[0].get('close') or []
    except (AttributeError, IndexError, TypeError):
        return None, None
    for i in range(len(closes) - 1, -1, -1):
        close = closes[i]
        if close is None:
            continue
        epoch = ts[i] if i < len(ts) else None
        if epoch is not None and epoch > now_epoch:
            continue
        try:
            return float(close), epoch
        except (TypeError, ValueError):
            continue
    return None, None


def _pick_us_price(result: dict, now_epoch: float) -> dict:
    """從一個 chart result 挑現價 + 盤別 + asof。

    常規盤 / 收盤 / 未知盤別 -> meta.regularMarketPrice（近即時 / 最後收盤，秒級新鮮）
    盤前 / 盤後             -> 最後一根非空 1 分 K 棒收盤（meta 此時的常規盤價已凍結）
    前收一律用前一交易日常規盤收盤，故 change_pct 反映「自昨收以來的當日漲跌」。
    """
    meta = result.get('meta') or {}
    state = _classify_period(now_epoch, meta.get('currentTradingPeriod'))
    reg = meta.get('regularMarketPrice')
    reg = float(reg) if reg is not None else None
    reg_time = meta.get('regularMarketTime')

    if state in ('PRE', 'POST'):
        price, epoch = _last_extended_bar(result, now_epoch)
        if price is None:                 # 盤前盤後尚無成交 -> 退回常規盤價
            price, epoch = reg, reg_time
    else:                                  # REGULAR / CLOSED / 未知 -> 常規盤價
        price, epoch = reg, reg_time

    return {
        'price': price,
        'prev_close': _prev_close(meta),
        'market_state': state,
        'asof': epoch,
        'currency': meta.get('currency') or 'USD',
        'name': meta.get('shortName') or meta.get('longName'),
    }


def get_us_quotes(tickers: list) -> dict:
    """美股現價（v8 chart，逐檔，含盤前/盤後）。回 {ticker: quote_dict}（抓不到者不放入）。"""
    now = _now_epoch()
    out = {}
    for t in [t for t in tickers if t]:
        try:
            result = _yahoo_chart_result(t)
        except (requests.RequestException, ValueError, TypeError, AttributeError, KeyError) as e:
            logger.warning("yahoo v8 chart %s failed: %s", t, e)
            continue
        if not isinstance(result, dict) or not result.get('meta'):
            logger.warning("yahoo v8 chart %s: no chart.result/meta in response "
                           "-- 該檔無報價（可能被擋或代號無效）", t)
            continue
        meta = result['meta']
        if not isinstance(meta, dict) or meta.get('symbol', t) != t:
            logger.warning("yahoo v8 chart %s: 回應代號不符，捨棄報價", t)
            continue
        try:
            picked = _pick_us_price(result, now)
            regular = (meta.get('currentTradingPeriod') or {}).get('regular') or {}
            regular_end = regular.get('end')
        except (TypeError, ValueError, OverflowError, AttributeError) as exc:
            logger.warning("yahoo v8 chart %s: 無法解析報價 %s", t, exc)
            continue
        if picked['price'] is None:
            logger.warning("yahoo v8 chart %s: 回應有 meta 但取不到價格 -- 該檔無報價", t)
            continue
        out[t] = {
            'price': picked['price'],
            'prev_close': picked['prev_close'],
            'change_pct': _pct(picked['price'], picked['prev_close']),
            'currency': picked['currency'],
            'source': 'yahoo',
            'market_state': picked['market_state'],
            'name': picked['name'],
            'asof': picked['asof'],
        }
        # 概覽可能選了盤前／盤後成交。績效要保留同一份回應的正常盤價格和時間。
        if (meta.get('symbol') == t and meta.get('currency') == 'USD'
                and meta.get('exchangeTimezoneName') == 'America/New_York'
                and meta.get('instrumentType') in ('EQUITY', 'ETF')):
            out[t]['regular_price'] = meta.get('regularMarketPrice')
            out[t]['regular_asof'] = meta.get('regularMarketTime')
            out[t]['regular_end'] = regular_end
    return out


# ====================================================================
#  台股：mis.twse 批次現價（盤中）
# ====================================================================

def get_tw_quotes(tickers: list) -> dict:
    """台股批次即時現價（盤中）。回 {ticker: quote_dict}（抓不到者不放入）。"""
    tickers = [t for t in tickers if t]
    raw = mis_twse_client.get_quotes(tickers)
    out = {}
    for t in tickers:
        q = raw.get(t)
        if not q:
            continue
        price = q.get('price')
        prev = q.get('prev_close')
        out[t] = {
            'price': price,
            'prev_close': prev,
            'change_pct': _pct(price, prev),
            'currency': 'TWD',
            'source': 'mis.twse',
            'price_source': q.get('price_source'),
            'market_state': 'REGULAR',
            'name': q.get('name'),      # mis.twse payload 的 n（簡稱）
            'asof': ' '.join(filter(None, (q.get('date'), q.get('time')))) or None,
        }
    return out


# ====================================================================
#  EOD（預設）：load_and_resample disk cache 的最後收盤 + 前收
# ====================================================================

_MARKET_OPEN = {'us': ('America/New_York', market_time(9, 30)),
                'tw': ('Asia/Taipei', market_time(9))}


def _latest_possible_close(market, epoch):
    """最近可能已經收盤的平日。常規交易與結算期間回 None，讓原路徑處理提早收盤等情況。"""
    tz_name, opens = _MARKET_OPEN[market]
    try:
        now = datetime.fromtimestamp(epoch, ZoneInfo(tz_name))
    except ZoneInfoNotFoundError:
        return None
    day = now.date()
    if day.weekday() < 5 and now.time() >= opens:
        return day if is_bar_settled(day, market, now=now) else None
    day -= timedelta(days=1)
    while day.weekday() >= 5:
        day -= timedelta(days=1)
    return day  # 若該平日剛好休市，舊日期不會命中，仍由行情來源確認。


def can_reuse_eod_prices(prices, fetched_epoch):
    """同一已收盤場次可沿用；盤中與缺價每五分鐘可重試，時間格與收盤／結算邊界對齊。"""
    now = _now_epoch()
    if int(fetched_epoch) // INTRADAY_CACHE_TTL == int(now) // INTRADAY_CACHE_TTL:
        return True
    for ticker, quote in prices.items():
        market = detect_market(ticker)
        if market == 'us' and not _regular_us_symbol(ticker):
            return False
        day = _latest_possible_close(market, now)
        if (day is None or quote.get('asof') != day.isoformat()
                or _latest_possible_close(market, fetched_epoch) != day):
            return False
    return True


def _regular_us_symbol(ticker):
    # Yahoo 的特殊代號也含外國交易所、期貨與全天候資產，這些不共用紐約股票時段。
    return ticker.isascii() and ticker.isalpha()


def performance_session(market):
    """最新可估值日的上限及是否過了結算時間。仍需逐檔核對資料源時間。"""
    now = _now_epoch()
    settled = _latest_possible_close(market, now)
    day = settled or datetime.fromtimestamp(now, ZoneInfo(_MARKET_OPEN[market][0])).date()
    return day, settled is not None


def _performance_price(quote, market, day, now):
    """盤中只用近期成交，盤後只用正常盤收盤那一分鐘的報價。"""
    zone, opens = _MARKET_OPEN[market]
    tz = ZoneInfo(zone)
    try:
        if market == 'us' and quote.get('source') == 'yahoo':
            price = quote['regular_price']
            stamp = datetime.fromtimestamp(quote['regular_asof'], tz)
            end = datetime.combine(day, market_time(16), tz)
            if quote.get('regular_end'):
                reported = datetime.fromtimestamp(quote['regular_end'], tz)
                if reported.date() == day and opens < reported.time() < end.time():
                    end = reported  # 提早收盤
        elif (market == 'tw' and quote.get('source') == 'mis.twse'
              and quote.get('price_source') in ('z', 'pz')):
            price = quote['price']
            stamp = datetime.strptime(quote['asof'], '%Y-%m-%d %H:%M:%S').replace(tzinfo=tz)
            end = datetime.combine(day, market_time(13, 30), tz)
        else:
            return None
        if isinstance(price, bool):
            return None
        price = float(price)
        if not math.isfinite(price) or price <= 0:
            return None
    except (KeyError, TypeError, ValueError, OverflowError, OSError):
        return None
    if stamp.date() != day or stamp.time() < opens or stamp.timestamp() > now:
        return None
    if now >= end.timestamp():
        if not end <= stamp < end + timedelta(minutes=1):
            return None
    elif now - stamp.timestamp() > INTRADAY_CACHE_TTL:
        return None
    return price


def performance_quotes(tickers, market, day, cached):
    """複用概覽的正常盤報價，只查缺的代號。cached 是獨立的報價暫存，不含日線。"""
    now = _now_epoch()
    need = [t for t in tickers if _performance_price(cached.get(t, {}), market, day, now) is None]
    if need:
        try:
            if market == 'us':
                cached.update(get_us_quotes(need))
            elif mis_twse_client.is_tw_trading_hours(datetime.fromtimestamp(now, ZoneInfo('Asia/Taipei'))):
                cached.update(get_tw_quotes(need))
        except (requests.RequestException, TypeError, ValueError, KeyError, AttributeError) as exc:
            logger.warning("績效即時報價失敗 %s %s: %s", market, need, exc)
    if day != performance_session(market)[0]:  # 查價期間可能跨過開盤
        return {}
    now = _now_epoch()
    return {t: price for t in tickers
            if (price := _performance_price(cached.get(t, {}), market, day, now)) is not None}


def quote_day(quote, market):
    """由報價本身取得交易所日期。猜測讀取時間會將假日行情當成當日。"""
    asof = quote.get('asof')
    if isinstance(asof, (int, float)):
        return datetime.fromtimestamp(asof, ZoneInfo(_MARKET_OPEN[market][0])).date()
    try:
        return datetime.fromisoformat(str(asof)).date()
    except ValueError:
        return None


def _eod_quote(ticker: str, history_out=None) -> dict:
    latest = _latest_possible_close('us', _now_epoch()) if _regular_us_symbol(ticker) else None
    try:
        _name, df, _week, meta = load_and_resample(ticker, latest_possible_session=latest)
    except Exception as e:
        logger.warning("EOD load_and_resample %s failed: %s", ticker, e)
        return _empty_quote(ticker)
    if df is None or getattr(df, 'empty', True) or 'Close' not in df.columns:
        return _empty_quote(ticker)
    close = df['Close'].dropna()
    if latest is not None and len(close) and close.index.max().date() > latest:
        # 舊檔若有未開盤的日期，僅於顯示時排除，不改磁碟資料。
        close = close[close.index.date <= latest]
    if len(close) == 0:
        return _empty_quote(ticker)
    if history_out is not None:
        history_out[ticker] = close
    price = float(close.iloc[-1])
    prev = float(close.iloc[-2]) if len(close) >= 2 else None
    name = None
    if isinstance(meta, dict):
        name = meta.get('name') or meta.get('longName')
    market = detect_market(ticker)
    asof = close.index[-1].date()
    return {
        'price': price,
        'prev_close': prev,
        'change_pct': _pct(price, prev),
        'currency': 'TWD' if market == 'tw' else 'USD',
        'source': 'eod',
        'market_state': 'CLOSED' if is_bar_settled(asof, market) else 'UNSETTLED',
        'name': name,
        'asof': asof.isoformat(),
    }


# ====================================================================
#  對外：orchestration
# ====================================================================

def get_current_prices(tickers, live: bool = False, *, history_out=None) -> dict:
    """投組現價。回 {ticker: quote_dict}。

    live=False（預設）：全部走日線。可用 history_out 接收同一次載入的收盤序列供 YTD 使用。
    live=True：台股盤中走 mis.twse 批次、美股走 Yahoo v8 chart 逐檔（含盤前/盤後）；
               live 抓不到的個別代號自動 fallback 到該檔 EOD。
    """
    tickers = [normalize_ticker(t) for t in tickers if str(t or '').strip()]
    tickers = list(dict.fromkeys(tickers))  # 去重、保序
    result = {}

    if live:
        tw = [t for t in tickers if detect_market(t) == 'tw']
        us = [t for t in tickers if detect_market(t) == 'us']
        if tw and mis_twse_client.is_tw_trading_hours():
            try:
                result.update(get_tw_quotes(tw))
            except Exception as e:
                logger.warning("TW live quotes failed, fallback EOD: %s", e)
        if us:
            try:
                result.update(get_us_quotes(us))
            except Exception as e:
                logger.warning("US live quotes failed, fallback EOD: %s", e)

    # 未 live 或 live 沒抓到的 -> EOD 補齊
    for t in tickers:
        if t not in result or result[t].get('price') is None:
            result[t] = _eod_quote(t, history_out)
    return result


def get_price_history(tickers) -> dict:
    """回 {ticker: pandas.Series(Close, DatetimeIndex)}（供 Phase 3 NAV）；抓不到者略過。"""
    out = {}
    for t in tickers:
        t = normalize_ticker(t)
        if not t or t in out:
            continue
        # 與概覽同樣用美東收盤日檢查日線，避免剛寫過的舊檔命中台股盤中快取。
        _eod_quote(t, history_out=out)
    return out


def split_history(ticker, start, changes):
    """股數跨分割時要有同一次查得的價格與換股事件。最後回到各交易日的當時股數單位。"""
    import pandas as pd
    import yfinance as yf

    symbols = [ticker] if detect_market(ticker) == 'us' else [f'{ticker}.TW', f'{ticker}.TWO']
    for symbol in symbols:
        try:
            bars = yf.Ticker(symbol).history(start=start, interval='1d', auto_adjust=False,
                                             actions=True, timeout=15)
            if bars.empty or 'Close' not in bars or 'Stock Splits' not in bars:
                continue
            bars.index = pd.DatetimeIndex(bars.index).tz_localize(None).normalize()
            ratios = pd.to_numeric(bars['Stock Splits'], errors='raise').fillna(0.)
            if not bars.index.is_unique or not bars.index.is_monotonic_increasing:
                continue
            events = {d.date(): float(r) for d, r in ratios[ratios != 0].items()}
            expected = {day: r for day, r in changes.items()
                        if start <= day.isoformat() and day <= market_today(detect_market(ticker))}
            if events != expected:
                continue
            close = pd.to_numeric(bars['Close'], errors='coerce').copy()
            for day, ratio in events.items():
                close.loc[close.index.date < day] *= ratio
            close.attrs['portfolio_as_traded'] = True
            return close
        except Exception as exc:
            logger.warning('無法核實 %s 的分割價序列：%s', symbol, exc)
    return None
