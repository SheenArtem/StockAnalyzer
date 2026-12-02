"""
Dividend ex-date analysis and monthly revenue tracking for Taiwan stocks.

Provides two main classes:
- DividendAnalyzer: ex-dividend calendar, fill-gap analysis, dividend history
- RevenueTracker: monthly revenue data, YoY/MoM trends, surprise detection
"""

import logging
import time
import datetime
import threading

import pandas as pd
import numpy as np
import requests
from bs4 import BeautifulSoup

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Module-level in-memory cache with TTL
# ---------------------------------------------------------------------------
_mem_cache = {}
_mem_cache_lock = threading.Lock()

# TTL constants (seconds)
_DIVIDEND_TTL = 3600   # 1 hour
_REVENUE_TTL = 1800    # 30 minutes


def _cache_get(key: str):
    """Return cached value if still within TTL, else None."""
    with _mem_cache_lock:
        entry = _mem_cache.get(key)
        if entry is None:
            return None
        value, ts, ttl = entry
        if time.time() - ts > ttl:
            del _mem_cache[key]
            return None
        return value


def _cache_set(key: str, value, ttl: int):
    """Store value in memory cache with given TTL."""
    with _mem_cache_lock:
        _mem_cache[key] = (value, time.time(), ttl)


# ---------------------------------------------------------------------------
# HTTP helpers
# ---------------------------------------------------------------------------
_GOODINFO_HEADERS = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)',
    'Referer': 'https://goodinfo.tw/',
    'Accept-Language': 'zh-TW,zh;q=0.9',
}


def _request_goodinfo(url: str, timeout: int = 15):
    """
    Request a Goodinfo page.  Try requests first; fall back to curl_cffi if
    Goodinfo blocks the plain requests library (403 / connection reset).
    """
    # 第一順位: requests
    try:
        resp = requests.get(url, headers=_GOODINFO_HEADERS, timeout=timeout)
        if resp.status_code == 200:
            # Goodinfo 頁面用 big5 編碼
            resp.encoding = 'big5'
            return resp.text
        logger.warning("Goodinfo returned status %d for %s", resp.status_code, url)
    except Exception as exc:
        logger.warning("requests failed for Goodinfo: %s", exc)

    # 第二順位: curl_cffi (已在專案依賴)
    try:
        from curl_cffi import requests as curl_requests  # type: ignore
        resp = curl_requests.get(
            url,
            headers=_GOODINFO_HEADERS,
            timeout=timeout,
            impersonate="chrome",
        )
        if resp.status_code == 200:
            resp.encoding = 'big5'
            return resp.text
        logger.warning("curl_cffi returned status %d for %s", resp.status_code, url)
    except ImportError:
        logger.warning("curl_cffi not available, skipping fallback")
    except Exception as exc:
        logger.warning("curl_cffi failed for Goodinfo: %s", exc)

    return None


def _get_finmind_loader():
    """Get shared FinMind DataLoader with API token."""
    from cache_manager import get_finmind_loader
    return get_finmind_loader()


# ===================================================================
# DividendAnalyzer
# ===================================================================

class DividendAnalyzer:
    """Ex-dividend calendar, fill-gap analysis, and dividend history."""

    # -----------------------------------------------------------------
    # get_dividend_history
    # -----------------------------------------------------------------
    def get_dividend_history(self, stock_id: str, years: int = 5) -> pd.DataFrame:
        """Fetch historical dividend data for a Taiwan stock.

        Order: Goodinfo (richest, has fill_days direct) -> unified cache
        (MOPS REST API primary -> FinMind fallback -> disk parquet).

        Returns
        -------
        pd.DataFrame
            Columns: year, cash_dividend, stock_dividend, total_dividend,
                     ex_date, fill_days, yield_pct
        """
        stock_id = self._normalize_id(stock_id)
        cache_key = f"div_hist_{stock_id}_{years}"
        cached = _cache_get(cache_key)
        if cached is not None:
            logger.info("Dividend history cache hit for %s", stock_id)
            return cached

        df = self._fetch_dividend_goodinfo(stock_id, years)
        if df is None or df.empty:
            logger.info("Goodinfo unavailable for %s, trying unified (MOPS+FinMind)", stock_id)
            df = self._fetch_dividend_unified(stock_id, years)

        if df is None or df.empty:
            logger.warning("No dividend data found for %s", stock_id)
            df = self._empty_dividend_df()

        _cache_set(cache_key, df, _DIVIDEND_TTL)
        return df

    # -----------------------------------------------------------------
    # get_upcoming_ex_dates
    # -----------------------------------------------------------------
    def get_upcoming_ex_dates(self, stock_id: str) -> dict:
        """Check if there are upcoming ex-dividend dates.

        Returns
        -------
        dict
            has_upcoming, ex_date, dividend_amount, yield_pct, days_until
        """
        stock_id = self._normalize_id(stock_id)
        default = {
            'has_upcoming': False,
            'ex_date': None,
            'dividend_amount': 0.0,
            'yield_pct': 0.0,
            'days_until': 0,
        }

        try:
            today = datetime.date.today()
            events = self.get_dividend_history(stock_id, years=10)
            dates = pd.to_datetime(events['ex_date'], errors='coerce')
            within = dates.between(pd.Timestamp(today), pd.Timestamp(today + datetime.timedelta(days=120)))
            if not within.any():
                return default
            ex_date = dates[within].min()
            same_day = events.loc[dates.eq(ex_date)]
            cash = same_day['cash_dividend'].sum()
            total = same_day['total_dividend'].sum()
            yield_pct = self._estimate_yield(stock_id, cash)
            days_until = (ex_date.date() - today).days

            return {
                'has_upcoming': True,
                'ex_date': ex_date.strftime('%Y-%m-%d'),
                'dividend_amount': round(total, 2),
                'yield_pct': round(yield_pct, 2),
                'days_until': max(days_until, 0),
            }
        except Exception as exc:
            logger.error("Error fetching upcoming ex-dates for %s: %s", stock_id, exc)
            return default

    # -----------------------------------------------------------------
    # get_fill_gap_stats
    # -----------------------------------------------------------------
    def get_fill_gap_stats(self, stock_id: str) -> dict:
        """Analyze historical fill-gap (填息) patterns.

        Returns
        -------
        dict
            avg_fill_days, fill_rate, fastest_fill, slowest_fill, recommendation
        """
        stock_id = self._normalize_id(stock_id)
        default = {
            'avg_fill_days': 0.0,
            'fill_rate': 0.0,
            'fastest_fill': 0,
            'slowest_fill': 0,
            'recommendation': '資料不足，無法評估',
        }

        df = self.get_dividend_history(stock_id, years=10)
        if df.empty:
            return default

        # Exclude future ex-dates (they can't have fill_days yet)
        today_str = datetime.date.today().strftime('%Y-%m-%d')
        past_df = df[df['ex_date'].notna() & (df['ex_date'] < today_str)]
        if 'fill_evaluable' in past_df:
            past_df = past_df[past_df['fill_evaluable'].eq(True)]
        if past_df.empty:
            return default

        # 有填息天數的 = 成功填息的年度
        filled = past_df.dropna(subset=['fill_days'])
        if filled.empty:
            # All past ex-dates failed to fill within 60 days
            return {
                'avg_fill_days': 0.0,
                'fill_rate': 0.0,
                'fastest_fill': 0,
                'slowest_fill': 0,
                'recommendation': '過去均未在60日內完成填息',
            }

        fill_days_list = filled['fill_days'].astype(float).tolist()

        # 60 個交易日內完成填息的比率
        # 分母 = 所有過去曾除息的年度 (含未填息的)
        filled_within_60 = [d for d in fill_days_list if d <= 60]
        total_past_events = len(past_df)
        fill_rate = (len(filled_within_60) / total_past_events * 100) if total_past_events > 0 else 0.0
        avg_fill = float(np.mean(fill_days_list)) if fill_days_list else 0.0

        # 建議
        if fill_rate > 80 and avg_fill < 30:
            recommendation = '填息能力強，適合除息前佈局'
        elif fill_rate > 60:
            recommendation = '填息能力中等，可搭配其他指標判斷'
        else:
            recommendation = '填息能力偏弱，建議除息後觀察'

        return {
            'avg_fill_days': round(avg_fill, 1),
            'fill_rate': round(fill_rate, 1),
            'fastest_fill': int(min(fill_days_list)) if fill_days_list else 0,
            'slowest_fill': int(max(fill_days_list)) if fill_days_list else 0,
            'recommendation': recommendation,
        }

    # =================================================================
    # Private helpers
    # =================================================================
    @staticmethod
    def _normalize_id(stock_id: str) -> str:
        """Strip .TW suffix and whitespace."""
        stock_id = str(stock_id).strip()
        if stock_id.upper().endswith('.TW'):
            stock_id = stock_id[:-3]
        if stock_id.upper().endswith('.TWO'):
            stock_id = stock_id[:-4]
        return stock_id

    @staticmethod
    def _empty_dividend_df() -> pd.DataFrame:
        return pd.DataFrame(columns=[
            'year', 'cash_dividend', 'stock_dividend', 'total_dividend',
            'ex_date', 'fill_days', 'yield_pct',
        ])

    # -----------------------------------------------------------------
    # Goodinfo scraper
    # -----------------------------------------------------------------
    def _fetch_dividend_goodinfo(self, stock_id: str, years: int) -> pd.DataFrame | None:
        """Scrape dividend policy page from Goodinfo.tw."""
        url = f"https://goodinfo.tw/tw/StockDividendPolicy.asp?STOCK_ID={stock_id}"
        html = _request_goodinfo(url)
        if html is None:
            return None

        try:
            soup = BeautifulSoup(html, 'lxml')
        except Exception:
            # lxml 解析失敗改用 html.parser
            try:
                soup = BeautifulSoup(html, 'html.parser')
            except Exception as exc:
                logger.error("HTML parse error for Goodinfo dividend: %s", exc)
                return None

        # Only use a layout with explicit columns. Amounts, dates and percentages
        # elsewhere in the row cannot establish an ex-date or a fill duration.
        labels = ('年度', '現金股利', '股票股利', '除息日', '填息天數')
        for header in soup.find_all('tr'):
            cells = header.find_all(['td', 'th'], recursive=False)
            if any(c.get('colspan', '1') != '1' or c.get('rowspan', '1') != '1' for c in cells):
                continue
            headings = [c.get_text(strip=True).replace('除息交易日', '除息日') for c in cells]
            columns = {label: i for i, name in enumerate(headings)
                       for label in (*labels, '殖利率') if label in name}
            if all(label in columns for label in labels):
                break
        else:
            return None

        rows = header.find_parent('table').find_all('tr')
        records = []
        current_year = datetime.date.today().year
        cutoff_year = current_year - years

        for row in rows:
            cells = row.find_all(['td', 'th'], recursive=False)
            if len(cells) != len(headings):
                continue

            cell_texts = [c.get_text(strip=True) for c in cells]

            # 第一欄通常是年度 (e.g., "113", "112" 或 "2024", "2023")
            year_text = cell_texts[columns['年度']]
            year_val = self._parse_year(year_text)
            if year_val is None or year_val < cutoff_year:
                continue

            cash_div = self._safe_float(cell_texts, columns['現金股利'])
            stock_div = self._safe_float(cell_texts, columns['股票股利'])
            total_div = cash_div + stock_div
            ex_date_str = self._find_date_cell([cell_texts[columns['除息日']]])
            fill_text = cell_texts[columns['填息天數']]
            fill_days_val = self._find_fill_days(fill_text)
            yield_val = self._safe_float(cell_texts, columns['殖利率']) if '殖利率' in columns else 0.

            records.append({
                'year': year_val,
                'cash_dividend': cash_div,
                'stock_dividend': stock_div,
                'total_dividend': total_div,
                'ex_date': ex_date_str,
                'fill_days': fill_days_val,
                'fill_evaluable': fill_days_val is not None,
                'yield_pct': yield_val,
            })

        if not records:
            return None

        missing = [r for r in records if r['ex_date'] and r['fill_days'] is None]
        if missing:
            prices = {}
            self._prefetch_prices_for_fill(stock_id, [
                (r['year'], r['cash_dividend'], r['stock_dividend'], r['total_dividend'], r['ex_date'])
                for r in missing], prices)
            for r in missing:
                r['fill_days'], r['yield_pct'] = self._compute_fill_days(
                    stock_id, r['ex_date'], r['total_dividend'], prices, cash_dividend=r['cash_dividend'])
                r['fill_evaluable'] = r['fill_days'] is not None or self._has_fill_window(
                    prices.get(stock_id), r['ex_date'])

        df = pd.DataFrame(records)
        df = df.sort_values('year', ascending=False).reset_index(drop=True)
        return df

    # -----------------------------------------------------------------
    # Unified fallback (MOPS REST API primary + FinMind + disk cache)
    # -----------------------------------------------------------------
    def _fetch_dividend_unified(self, stock_id: str, years: int) -> pd.DataFrame | None:
        """Fetch dividend history via unified cache manager.

        Routes through cache_manager.get_cached_fundamentals which does:
          disk parquet cache (TTL 30d annual) -> MOPS REST API -> FinMind.
        Then enriches with fill_days/yield_pct via original exchange closes
        (neither MOPS nor FinMind provides these directly).
        """
        try:
            from cache_manager import get_cached_fundamentals, get_finmind_cached, USE_MOPS
            dl = _get_finmind_loader()
            current_year = datetime.date.today().year
            start_date = f"{current_year - years}-01-01"

            if USE_MOPS:
                import mops_fetcher
                raw = get_cached_fundamentals(
                    dl, 'dividend', stock_id,
                    mops_fetcher=mops_fetcher.fetch_dividend,
                    finmind_method='taiwan_stock_dividend',
                    freshness='annual',
                    start_date_filter=start_date,
                )
            else:
                raw = get_finmind_cached(
                    dl, 'dividend', stock_id,
                    'taiwan_stock_dividend',
                    ttl_days=30, start_date_filter=start_date,
                )

            if raw is None or raw.empty:
                return None

            # MOPS's date is the board resolution date. Only explicit ex-dates are
            # eligible for fill statistics. FinMind has a separate cached dividend feed.
            ex_columns = ['CashExDividendTradingDate', 'StockExDividendTradingDate']
            def has_ex_dates(frame):
                dates = frame.reindex(columns=ex_columns)
                return any(pd.to_datetime(dates[c], errors='coerce').notna().any() for c in ex_columns)
            if USE_MOPS and not has_ex_dates(raw):
                try:
                    dated = get_finmind_cached(dl, 'dividend', stock_id, 'taiwan_stock_dividend',
                                               ttl_days=30, start_date_filter=start_date)
                except Exception as exc:
                    logger.warning('Ex-dividend dates unavailable for %s: %s', stock_id, exc)
                    dated = None
                if dated is not None and not dated.empty and has_ex_dates(dated):
                    raw = dated

            # Read the original close history once for all of this stock's ex-dates.
            price_cache = {}  # type: dict

            # First pass: collect all ex-dates and download a single wide
            # price window covering all of them
            ex_dates_info = []
            for _, r in raw.iterrows():
                amounts = {}
                for i, kind in enumerate(('Cash', 'Stock')):
                    earnings = r.get(kind + 'EarningsDistribution')
                    surplus = r.get(kind + 'StatutorySurplus', r.get(kind + 'StaticDistribution'))
                    amount = pd.to_numeric(pd.Series([earnings, surplus]), errors='coerce').sum()
                    if amount > 0:
                        date = pd.to_datetime(r.get(ex_columns[i]), errors='coerce')
                        ex_date = date.date().isoformat() if pd.notna(date) else None
                        amounts.setdefault(ex_date, [0., 0.])[i] = float(amount)
                for ex_date, (cash, stock_d) in amounts.items():
                    event = pd.to_datetime(ex_date or r.get('date'), errors='coerce')
                    year_val = event.year if pd.notna(event) else None
                    ex_dates_info.append((year_val, cash, stock_d, cash + stock_d, ex_date))

            # Pre-download price data covering all ex-dates in one call
            self._prefetch_prices_for_fill(stock_id, ex_dates_info, price_cache)

            records = []
            for year_val, cash, stock_d, total, ex_date_val in ex_dates_info:
                fill_days_val, yield_pct = self._compute_fill_days(
                    stock_id, ex_date_val, total, price_cache, cash_dividend=cash,
                )

                records.append({
                    'year': year_val,
                    'cash_dividend': round(cash, 2),
                    'stock_dividend': round(stock_d, 2),
                    'total_dividend': round(total, 2),
                    'ex_date': ex_date_val,
                    'fill_days': fill_days_val,
                    'fill_evaluable': fill_days_val is not None or self._has_fill_window(
                        price_cache.get(stock_id), ex_date_val),
                    'yield_pct': yield_pct,
                })

            if not records:
                return None

            df = pd.DataFrame(records)
            df = df.sort_values('year', ascending=False).reset_index(drop=True)
            return df

        except Exception as exc:
            logger.error("Unified dividend fetch error for %s: %s", stock_id, exc)
            return None

    def _prefetch_prices_for_fill(self, stock_id: str,
                                   ex_dates_info: list,
                                   price_cache: dict) -> None:
        """Read the original cash-market close history once for these dividend events."""
        today = datetime.date.today()
        past = [pd.Timestamp(row[4]).date() for row in ex_dates_info
                if row[4] and pd.Timestamp(row[4]).date() < today]
        if not past:
            return
        from technical_analysis import fetch_from_finmind, drop_unsettled_bars
        start = min(past) - datetime.timedelta(days=30)
        try:
            frame = fetch_from_finmind(stock_id, start_date=start.isoformat())
            frame, _ = drop_unsettled_bars(frame, 'tw')
            if not frame.empty:
                frame = frame.loc[frame['Close'].gt(0) & frame['Volume'].gt(0)].sort_index()
                frame = frame.loc[~frame.index.duplicated(keep='last')]
            price_cache[stock_id] = frame
        except Exception as exc:
            logger.warning('Original close history unavailable for %s: %s', stock_id, exc)
            price_cache[stock_id] = pd.DataFrame()

    # -----------------------------------------------------------------
    # Parsing utilities
    # -----------------------------------------------------------------
    @staticmethod
    def _parse_year(text: str):
        """Parse ROC year (e.g., '113') or AD year (e.g., '2024') to AD int."""
        text = text.strip().replace(',', '')
        if not text:
            return None
        try:
            val = int(text)
        except ValueError:
            return None
        if val < 200:
            # 民國年轉西元
            return val + 1911
        if 1990 <= val <= 2100:
            return val
        return None

    @staticmethod
    def _safe_float(cells: list, idx: int, default: float = 0.0) -> float:
        """Safely extract float from cell list."""
        if idx >= len(cells):
            return default
        text = cells[idx].strip().replace(',', '').replace('%', '')
        if not text or text == '-':
            return default
        try:
            return round(float(text), 2)
        except ValueError:
            return default

    @staticmethod
    def _find_date_cell(cells: list) -> str | None:
        """Try to find a date-like string (YYYY-MM-DD or YYYY/MM/DD) in cells."""
        import re
        date_pattern = re.compile(r'(\d{4})[/\-](\d{1,2})[/\-](\d{1,2})')
        for c in cells:
            m = date_pattern.search(c)
            if m:
                return f"{m.group(1)}-{int(m.group(2)):02d}-{int(m.group(3)):02d}"
        return None

    @staticmethod
    def _find_fill_days(text: str) -> float | None:
        """Parse a duration only in the provider's explicit fill-days column."""
        import re
        match = re.fullmatch(r'(\d+)\s*(?:交易日|天|日)?', text.strip())
        return float(match[1]) if match and int(match[1]) > 0 else None

    def _estimate_yield(self, stock_id: str, cash_dividend: float) -> float:
        """Estimate dividend yield by fetching current price from yfinance."""
        if cash_dividend <= 0:
            return 0.0
        try:
            import yfinance as yf
            ticker_str = f"{stock_id}.TW"
            info = yf.Ticker(ticker_str).info
            price = info.get('regularMarketPrice') or info.get('previousClose', 0)
            if price and price > 0:
                return round(cash_dividend / price * 100, 2)
        except Exception as exc:
            logger.warning("Could not estimate yield for %s: %s", stock_id, exc)
        return 0.0

    @staticmethod
    def _has_fill_window(prices, ex_date):
        if prices is None or prices.empty or not ex_date:
            return False
        day = pd.Timestamp(ex_date)
        return day in prices.index and prices.index.min() < day and len(prices.loc[day:]) >= 60

    def _compute_fill_days(self, stock_id: str, ex_date_str: str,
                           total_dividend: float,
                           price_cache: dict | None = None, *, cash_dividend=None) -> tuple:
        """Compute fill-gap days and yield_pct for a single ex-dividend event.

        Fill gap (填息) = number of trading days after ex_date until the
        closing price reaches (or exceeds) the closing price on the day
        BEFORE the ex-date.

        Parameters
        ----------
        stock_id : str
            Taiwan stock ID (digits only, no .TW suffix).
        ex_date_str : str
            Ex-dividend date in 'YYYY-MM-DD' format.
        total_dividend : float
            Total dividend amount per share.
        price_cache : dict, optional
            Mutable dict used to cache downloaded price DataFrames across
            multiple calls for the same stock.  Key = stock_id, value = df.

        Returns
        -------
        tuple(fill_days: int | None, yield_pct: float)
            fill_days is None if the stock never recovered within 60 trading
            days, or if ex_date is in the future, or on data error.
        """
        if not ex_date_str or total_dividend <= 0:
            return (None, 0.0)

        try:
            ex_date = pd.to_datetime(ex_date_str).date()
        except Exception:
            return (None, 0.0)

        today = datetime.date.today()
        if ex_date >= today:
            # Future ex-date -- cannot compute
            return (None, 0.0)

        if price_cache is None:
            price_cache = {}
        if stock_id not in price_cache:
            self._prefetch_prices_for_fill(stock_id, [(None, 0, 0, total_dividend, ex_date_str)], price_cache)
        df_price = price_cache.get(stock_id)
        if df_price is None or df_price.empty or pd.Timestamp(ex_date) not in df_price.index:
            return (None, 0.0)

        # Find the closing price on the last trading day BEFORE ex_date
        ex_dt = pd.Timestamp(ex_date)
        before_ex = df_price[df_price.index < ex_dt]
        if before_ex.empty:
            logger.debug("No price data before ex-date %s for %s", ex_date_str, stock_id)
            return (None, 0.0)

        pre_ex_close = float(before_ex['Close'].iloc[-1])
        if pre_ex_close <= 0:
            return (None, 0.0)

        cash = total_dividend if cash_dividend is None else cash_dividend
        yield_pct = round(cash / pre_ex_close * 100, 2)

        # Count trading days from ex_date onward until close >= pre_ex_close
        after_ex = df_price[df_price.index >= ex_dt]
        if after_ex.empty:
            return (None, yield_pct)

        fill_days = None
        for i, (dt, row) in enumerate(after_ex.iterrows()):
            close_price = float(row['Close'])
            if close_price >= pre_ex_close:
                fill_days = i + 1  # 1-based: ex_date itself is day 1
                break
            if i >= 59:
                # 60 trading days cap
                break

        return (fill_days, yield_pct)


# ===================================================================
# RevenueTracker
# ===================================================================

class RevenueTracker:
    """Monthly revenue data, YoY/MoM trends, and revenue-surprise detection."""

    # -----------------------------------------------------------------
    # get_monthly_revenue
    # -----------------------------------------------------------------
    def get_monthly_revenue(self, stock_id: str, months: int = 24) -> pd.DataFrame:
        """Fetch monthly revenue data for a Taiwan stock.

        Unified path via cache_manager.get_cached_fundamentals:
          disk cache -> MOPS REST API (primary) -> FinMind (fallback).
        Last resort: legacy MOPS HTML scraper (_fetch_revenue_mops).

        Returns
        -------
        pd.DataFrame
            Columns: year_month, revenue, yoy_pct, mom_pct,
                     cumulative_revenue, cumulative_yoy_pct
        """
        stock_id = self._normalize_id(stock_id)
        cache_key = f"rev_monthly_{stock_id}_{months}"
        cached = _cache_get(cache_key)
        if cached is not None:
            logger.info("Monthly revenue cache hit for %s", stock_id)
            return cached

        df = self._fetch_revenue_unified(stock_id, months)
        if df is None or df.empty:
            logger.info("Unified revenue unavailable for %s, trying MOPS HTML scrape", stock_id)
            df = self._fetch_revenue_mops(stock_id, months)

        if df is None or df.empty:
            logger.warning("No revenue data found for %s", stock_id)
            df = self._empty_revenue_df()

        _cache_set(cache_key, df, _REVENUE_TTL)
        return df

    # -----------------------------------------------------------------
    # get_revenue_alert
    # -----------------------------------------------------------------
    def get_revenue_alert(self, stock_id: str) -> dict:
        """Check revenue announcement timing and recent trend.

        Returns
        -------
        dict
            next_announcement_date, days_until, last_revenue, last_yoy_pct,
            trend, consecutive_growth_months, alert_text
        """
        stock_id = self._normalize_id(stock_id)
        default = {
            'next_announcement_date': '',
            'days_until': 0,
            'last_revenue': 0.0,
            'last_yoy_pct': 0.0,
            'trend': '資料不足',
            'consecutive_growth_months': 0,
            'alert_text': '無營收資料',
        }

        df = self.get_monthly_revenue(stock_id, months=24)
        if df.empty:
            return default

        # 計算下次營收公布日 (每月10日前公布上月營收)
        today = datetime.date.today()
        # 如果今天 <= 10號, 本月10日就是下次公布日
        # 如果今天 > 10號, 下月10日是下次公布日
        if today.day <= 10:
            next_ann = today.replace(day=10)
        else:
            # 下個月10號
            if today.month == 12:
                next_ann = today.replace(year=today.year + 1, month=1, day=10)
            else:
                next_ann = today.replace(month=today.month + 1, day=10)

        days_until = (next_ann - today).days

        # 最近一筆營收
        latest = df.iloc[0]
        last_revenue = float(latest.get('revenue', 0))
        last_yoy_pct = float(latest.get('yoy_pct', 0))

        # 趨勢判斷: 連續成長 / 連續衰退 / 波動
        trend, consec = self._evaluate_trend(df)

        # 組合提示文字
        yoy_sign = '+' if last_yoy_pct >= 0 else ''
        alert_text = (
            f"距離營收公布還有{days_until}天，"
            f"上月YoY{yoy_sign}{last_yoy_pct:.1f}%"
        )

        return {
            'next_announcement_date': next_ann.strftime('%Y-%m-%d'),
            'days_until': days_until,
            'last_revenue': round(last_revenue, 0),
            'last_yoy_pct': round(last_yoy_pct, 2),
            'trend': trend,
            'consecutive_growth_months': consec,
            'alert_text': alert_text,
        }

    # -----------------------------------------------------------------
    # detect_revenue_surprise
    # -----------------------------------------------------------------
    def detect_revenue_surprise(self, stock_id: str) -> dict:
        """Compare latest revenue to 3-month and 12-month averages.

        Returns
        -------
        dict
            is_surprise, direction, magnitude, text
        """
        stock_id = self._normalize_id(stock_id)
        default = {
            'is_surprise': False,
            'direction': 'neutral',
            'magnitude': 0.0,
            'text': '無異常',
        }

        df = self.get_monthly_revenue(stock_id, months=24)
        if df.empty or len(df) < 13:
            return default

        latest_rev = float(df.iloc[0]['revenue'])
        if latest_rev <= 0:
            return default

        # 12 個月平均 (不含最新月)
        avg_12m = float(df.iloc[1:13]['revenue'].mean())
        # 3 個月平均 (不含最新月)
        avg_3m = float(df.iloc[1:4]['revenue'].mean())

        if avg_12m <= 0:
            return default

        ratio_12m = latest_rev / avg_12m
        ratio_3m = latest_rev / avg_3m if avg_3m > 0 else 1.0

        is_surprise = False
        direction = 'neutral'
        magnitude = round((ratio_12m - 1.0) * 100, 1)

        if ratio_12m > 1.20:
            is_surprise = True
            direction = 'positive'
            text = f"營收年均正驚喜: 較12月均值高{magnitude:.1f}%"
        elif ratio_12m < 0.80:
            is_surprise = True
            direction = 'negative'
            text = f"營收年均負驚喜: 較12月均值低{abs(magnitude):.1f}%"
        else:
            text = f"營收在正常範圍內 (較12月均值{'+' if magnitude >= 0 else ''}{magnitude:.1f}%)"

        return {
            'is_surprise': is_surprise,
            'direction': direction,
            'magnitude': magnitude,
            'text': text,
        }

    # =================================================================
    # Private helpers
    # =================================================================
    @staticmethod
    def _normalize_id(stock_id: str) -> str:
        """Strip .TW suffix and whitespace."""
        stock_id = str(stock_id).strip()
        if stock_id.upper().endswith('.TW'):
            stock_id = stock_id[:-3]
        if stock_id.upper().endswith('.TWO'):
            stock_id = stock_id[:-4]
        return stock_id

    @staticmethod
    def _empty_revenue_df() -> pd.DataFrame:
        return pd.DataFrame(columns=[
            'year_month', 'revenue', 'yoy_pct', 'mom_pct',
            'cumulative_revenue', 'cumulative_yoy_pct',
        ])

    # -----------------------------------------------------------------
    # Unified revenue fetch (MOPS primary + FinMind fallback + disk cache)
    # -----------------------------------------------------------------
    def _fetch_revenue_unified(self, stock_id: str, months: int) -> pd.DataFrame | None:
        """Fetch monthly revenue via unified cache manager.

        Routes through cache_manager.get_cached_fundamentals, which does:
          disk parquet cache (TTL 20d calendar-aware) -> MOPS REST API -> FinMind.
        Returns DataFrame with computed yoy_pct / mom_pct / cumulative columns,
        or None on total failure.
        """
        try:
            from cache_manager import get_cached_fundamentals, get_finmind_cached, USE_MOPS
            dl = _get_finmind_loader()
            today = datetime.date.today()
            # 多抓 13 個月：YoY / 累計 YoY 需要去年同月在窗內才能對齊，
            # 否則 _compute_revenue_metrics 全部 fallback 0.0（2026-06-07 修，先前
            # months=12 的呼叫端 YoY 全為 0）。disk cache 已存全歷史，加寬零成本。
            fetch_months = months + 13
            start_date = (today - datetime.timedelta(days=fetch_months * 35)).strftime('%Y-%m-%d')

            if USE_MOPS:
                import mops_fetcher
                raw = get_cached_fundamentals(
                    dl, 'month_revenue', stock_id,
                    mops_fetcher=mops_fetcher.fetch_monthly_revenue,
                    finmind_method='taiwan_stock_month_revenue',
                    freshness='monthly',
                    start_date_filter=start_date,
                )
            else:
                raw = get_finmind_cached(
                    dl, 'month_revenue', stock_id,
                    'taiwan_stock_month_revenue',
                    ttl_days=20, start_date_filter=start_date,
                    freshness='monthly',
                )

            if raw is None or raw.empty:
                return None
            if 'revenue' not in raw.columns:
                logger.warning("Revenue response missing 'revenue' column for %s", stock_id)
                return None

            raw = raw.sort_values('date', ascending=False).reset_index(drop=True)
            raw = raw.head(fetch_months)

            records = []
            for _, row in raw.iterrows():
                date_str = str(row.get('date', ''))
                revenue = float(row.get('revenue', 0) or 0)
                # 營收所屬月份：FinMind/MOPS 的 date 是「公布月」（= 營收月 +1），
                # 優先用 revenue_year / revenue_month 取真正營收月，缺欄才退回 date
                ry, rm = row.get('revenue_year'), row.get('revenue_month')
                try:
                    if pd.notna(ry) and pd.notna(rm) and 1 <= int(rm) <= 12:
                        year_month = f"{int(ry)}-{int(rm):02d}"
                    else:
                        year_month = date_str[:7] if len(date_str) >= 7 else date_str
                except (TypeError, ValueError):
                    year_month = date_str[:7] if len(date_str) >= 7 else date_str
                records.append({'year_month': year_month, 'revenue': revenue})

            if not records:
                return None

            df = pd.DataFrame(records)
            df = self._compute_revenue_metrics(df)
            # 指標算完才裁切回呼叫端要求的月數（新→舊排序，head = 最新）
            df = df.head(months).reset_index(drop=True)
            return df

        except Exception as exc:
            logger.error("Unified revenue fetch error for %s: %s", stock_id, exc)
            return None

    # -----------------------------------------------------------------
    # MOPS fallback scraper
    # -----------------------------------------------------------------
    def _fetch_revenue_mops(self, stock_id: str, months: int) -> pd.DataFrame | None:
        """Fallback: scrape revenue from MOPS (公開資訊觀測站)."""
        try:
            records = []
            today = datetime.date.today()

            # MOPS 查詢以「年/月」為單位, 逐月查太慢, 改用彙總查詢
            # 使用「彙總報表」API: 查詢最近兩年即可涵蓋 24 個月
            for year_offset in range(0, (months // 12) + 2):
                target_year = today.year - year_offset
                roc_year = target_year - 1911

                for month in range(12, 0, -1):
                    if len(records) >= months:
                        break

                    url = (
                        "https://mops.twse.com.tw/nas/t21/sii/t21sc03_"
                        f"{roc_year}_{month}_0.html"
                    )
                    try:
                        resp = requests.get(url, timeout=10)
                        if resp.status_code != 200:
                            continue
                        resp.encoding = 'big5'
                        soup = BeautifulSoup(resp.text, 'html.parser')

                        # 找到該股票的列
                        for tr in soup.find_all('tr'):
                            tds = tr.find_all('td')
                            if len(tds) < 5:
                                continue
                            if tds[0].get_text(strip=True) == stock_id:
                                rev_text = tds[2].get_text(strip=True).replace(',', '')
                                try:
                                    revenue = float(rev_text) * 1000  # 千元 -> 元
                                except ValueError:
                                    continue
                                year_month = f"{target_year}-{month:02d}"
                                records.append({
                                    'year_month': year_month,
                                    'revenue': revenue,
                                })
                                break
                    except Exception:
                        continue

            if not records:
                return None

            df = pd.DataFrame(records)
            df = df.sort_values('year_month', ascending=False).reset_index(drop=True)
            df = df.head(months)
            df = self._compute_revenue_metrics(df)
            return df

        except Exception as exc:
            logger.error("MOPS revenue fetch error for %s: %s", stock_id, exc)
            return None

    # -----------------------------------------------------------------
    # Revenue metric computation
    # -----------------------------------------------------------------
    @staticmethod
    def _compute_revenue_metrics(df: pd.DataFrame) -> pd.DataFrame:
        """Compute YoY%, MoM%, cumulative revenue, cumulative YoY% columns.

        Input DataFrame must have 'year_month' and 'revenue' columns,
        sorted descending by year_month.
        """
        if df.empty or 'revenue' not in df.columns:
            return df

        df = df.copy()
        df = df.sort_values('year_month', ascending=False).reset_index(drop=True)

        # 建立用於對齊的 lookup (year_month -> revenue)
        rev_map = dict(zip(df['year_month'], df['revenue']))

        yoy_list = []
        mom_list = []

        for _, row in df.iterrows():
            ym = row['year_month']
            rev = row['revenue']

            # 去年同月
            prev_year_ym = _shift_year_month(ym, -12)
            prev_month_ym = _shift_year_month(ym, -1)

            prev_year_rev = rev_map.get(prev_year_ym)
            prev_month_rev = rev_map.get(prev_month_ym)

            if prev_year_rev and prev_year_rev > 0:
                yoy_list.append(round((rev / prev_year_rev - 1) * 100, 2))
            else:
                yoy_list.append(0.0)

            if prev_month_rev and prev_month_rev > 0:
                mom_list.append(round((rev / prev_month_rev - 1) * 100, 2))
            else:
                mom_list.append(0.0)

        df['yoy_pct'] = yoy_list
        df['mom_pct'] = mom_list

        # 累計營收 (同年度 1 月到當月)
        cumulative = []
        cumulative_yoy = []
        # 按年度分組計算累計
        year_cum = {}  # year -> running total
        # 需要按時間順序計算
        df_asc = df.sort_values('year_month').reset_index(drop=True)
        for _, row in df_asc.iterrows():
            ym = row['year_month']
            rev = row['revenue']
            year = ym[:4]
            if year not in year_cum:
                year_cum[year] = 0.0
            year_cum[year] += rev

        # 同年去年累計
        for _, row in df.iterrows():
            ym = row['year_month']
            year = ym[:4]
            month = ym[5:7]

            # 計算本年度截至該月的累計
            cum = 0.0
            for m in range(1, int(month) + 1):
                key = f"{year}-{m:02d}"
                cum += rev_map.get(key, 0.0)
            cumulative.append(round(cum, 0))

            # 去年同期累計
            prev_year = str(int(year) - 1)
            cum_prev = 0.0
            for m in range(1, int(month) + 1):
                key = f"{prev_year}-{m:02d}"
                cum_prev += rev_map.get(key, 0.0)

            if cum_prev > 0:
                cumulative_yoy.append(round((cum / cum_prev - 1) * 100, 2))
            else:
                cumulative_yoy.append(0.0)

        df['cumulative_revenue'] = cumulative
        df['cumulative_yoy_pct'] = cumulative_yoy

        return df

    # -----------------------------------------------------------------
    # Trend evaluation
    # -----------------------------------------------------------------
    @staticmethod
    def _evaluate_trend(df: pd.DataFrame) -> tuple:
        """Evaluate consecutive growth/decline trend.

        Returns (trend_str, consecutive_count).
        """
        if df.empty or 'yoy_pct' not in df.columns:
            return ('資料不足', 0)

        yoy_values = df['yoy_pct'].tolist()
        if not yoy_values:
            return ('資料不足', 0)

        # 從最新月份往回數連續成長或衰退月數
        first = yoy_values[0]
        if first > 0:
            direction = 'growth'
        elif first < 0:
            direction = 'decline'
        else:
            return ('波動', 0)

        count = 0
        for v in yoy_values:
            if direction == 'growth' and v > 0:
                count += 1
            elif direction == 'decline' and v < 0:
                count += 1
            else:
                break

        if direction == 'growth':
            trend = '連續成長' if count >= 2 else '波動'
        else:
            trend = '連續衰退' if count >= 2 else '波動'
            # 帶號回傳：衰退為負 (2026-06-10 修)。原全正值害 addon_factors /
            # analysis_engine 的 consec <= -3 衰退分支永遠到不了 — 連續衰退股
            # 反而拿「📈 營收連續 N 個月成長」+0.3 bonus（5009 實例抓到）。
            count = -count

        return (trend, count)


# ===================================================================
# Module-level utility
# ===================================================================

def _shift_year_month(ym: str, offset_months: int) -> str:
    """Shift a YYYY-MM string by offset_months. E.g., ('2024-03', -12) -> '2023-03'."""
    try:
        year = int(ym[:4])
        month = int(ym[5:7])
        total = year * 12 + (month - 1) + offset_months
        new_year = total // 12
        new_month = total % 12 + 1
        return f"{new_year}-{new_month:02d}"
    except (ValueError, IndexError):
        return ''


# ===================================================================
# __main__ test block
# ===================================================================

if __name__ == '__main__':
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s [%(levelname)s] %(name)s: %(message)s',
    )

    print("=" * 60)
    print("DividendAnalyzer / RevenueTracker - Manual Test")
    print("=" * 60)

    test_stocks = ['2330', '2412']

    da = DividendAnalyzer()
    rt = RevenueTracker()

    for sid in test_stocks:
        print(f"\n{'='*60}")
        print(f"  Stock: {sid}")
        print(f"{'='*60}")

        # --- Dividend History ---
        print(f"\n--- Dividend History (last 5 years) ---")
        div_df = da.get_dividend_history(sid, years=5)
        if not div_df.empty:
            print(div_df.to_string(index=False))
        else:
            print("  (no data)")

        # --- Upcoming Ex-Dates ---
        print(f"\n--- Upcoming Ex-Dates ---")
        upcoming = da.get_upcoming_ex_dates(sid)
        for k, v in upcoming.items():
            print(f"  {k}: {v}")

        # --- Fill-Gap Stats ---
        print(f"\n--- Fill-Gap Stats ---")
        stats = da.get_fill_gap_stats(sid)
        for k, v in stats.items():
            print(f"  {k}: {v}")

        # --- Monthly Revenue (last 12 months) ---
        print(f"\n--- Monthly Revenue (last 12 months) ---")
        rev_df = rt.get_monthly_revenue(sid, months=12)
        if not rev_df.empty:
            print(rev_df.to_string(index=False))
        else:
            print("  (no data)")

        # --- Revenue Alert ---
        print(f"\n--- Revenue Alert ---")
        alert = rt.get_revenue_alert(sid)
        for k, v in alert.items():
            print(f"  {k}: {v}")

        # --- Revenue Surprise ---
        print(f"\n--- Revenue Surprise ---")
        surprise = rt.detect_revenue_surprise(sid)
        for k, v in surprise.items():
            print(f"  {k}: {v}")

    print(f"\n{'='*60}")
    print("Test complete.")
