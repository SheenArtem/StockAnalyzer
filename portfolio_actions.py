"""股數異動只採明確的每股換發比例。除息與價格還原因子不代表股數。"""
from datetime import date
from functools import lru_cache
from math import isfinite
from pathlib import Path

import pandas as pd

from ticker_market import is_tw


_PANELS = Path(__file__).resolve().parent / 'data_cache' / 'backtest'
# TWSE announcement: new units / existing units = 4, effective 2025-06-18.
# https://www.twse.com.tw/staticFiles/news/news/tsecnews/8a8216d696b406fc0196ce290acb0065.pdf
_ANNOUNCED = {'0050': {date(2025, 6, 18): 4.0}}


@lru_cache(maxsize=32)
def _panel_events(path, tickers, mtime_ns, size):
    """版本隨本機面板更新。壞檔必須中止估值，不能視為沒有公司行為。"""
    if path.name == 'ohlcv_us.parquet':
        frame = pd.read_parquet(path, columns=['ticker', 'date', 'Splits'],
                                filters=[('ticker', 'in', list(tickers)), ('Splits', '>', 0)])
        return [(str(tk), pd.Timestamp(day).date(), float(ratio))
                for tk, day, ratio in frame.itertuples(index=False, name=None)]
    frame = pd.read_parquet(path, columns=['stock_id', 'date', 'source'],
                            filters=[('stock_id', 'in', list(tickers)),
                                     ('source', 'in', ['par_value_change', 'capital_reduction'])])
    # 台股表只有調價係數。現金減資可能另發現金，僅知道調價不代表可對帳。
    return [(str(tk), pd.Timestamp(day).date(), 'capital_reduction' if kind == 'capital_reduction' else None)
            for tk, day, kind in frame.itertuples(index=False, name=None)]


def share_changes(tickers):
    """回各股的生效日期及換股比例。無比例的面額變更、可能有現金給付的減資分別保留。"""
    symbols = set(tickers)
    result = {tk: dict(_ANNOUNCED.get(tk, {})) for tk in symbols}
    for market_tw, name in [(True, 'corporate_actions_tw.parquet'), (False, 'ohlcv_us.parquet')]:
        selected = tuple(sorted(tk for tk in symbols if is_tw(tk) == market_tw))
        path = _PANELS / name
        if not selected or not path.exists():
            continue
        try:
            stat = path.stat()
            events = _panel_events(path, selected, stat.st_mtime_ns, stat.st_size)
        except Exception as exc:
            raise ValueError(f'公司行為資料無法讀取：{name}') from exc
        for tk, day, ratio in events:
            if isinstance(ratio, float) and (not isfinite(ratio) or ratio <= 0):
                raise ValueError(f'{tk} {day} 股數比例無效')
            seen = result[tk]
            if day in seen and ratio is not None and seen[day] != ratio:
                raise ValueError(f'{tk} {day} 股數比例不一致')
            if day not in seen:
                seen[day] = ratio
    return result


def ledger_events(transactions, changes, as_of):
    events = [t for t in transactions if t['action'] != 'split' and t['date'] <= as_of.isoformat()]
    for tk, by_date in changes.items():
        for day, ratio in by_date.items():
            if day <= as_of:
                events.append(dict(ticker=tk, date=day.isoformat(), action='split', ratio=ratio))
    return sorted(events, key=lambda t: (t['date'], t['action'] != 'split',
                                         t.get('created_at', ''), t.get('id', '')))


def split_ratio(event):
    if not isinstance(event['ratio'], (float, int)):
        raise ValueError(f"{event['ticker']} {event['date']} 有股數異動，但缺少可核對的換股比例或減資給付")
    return event['ratio']


def transaction_changes(transactions):
    changes = share_changes(t['ticker'] for t in transactions)
    seen = set()
    for t in transactions:
        if t['action'] != 'split':
            continue
        tk, day = t['ticker'], date.fromisoformat(t['date'])
        ratio = float(t['shares'])
        if not isfinite(ratio) or ratio <= 0 or ratio == 1:
            raise ValueError('分割換股比例須為有限正數，且不得為 1')
        if (tk, day) in seen:
            raise ValueError(f'{tk} {day} 已有一筆分割紀錄')
        seen.add((tk, day))
        current = changes[tk]
        if current.get(day) is not None and current[day] != ratio:
            raise ValueError(f'{tk} {day} 公司行為與輸入不符，請核對公告及減資給付')
        current[day] = ratio
    return changes
