"""Common acceptance rules for the derived Taiwan OHLCV panel. Source files stay intact."""
import hashlib
import json
import logging

import numpy as np
import pandas as pd

from tools.tw_universe import legacy_otc_aliases


PANEL_FINGERPRINT = 'tw_ohlcv_fingerprint'


def price_fingerprint(frame):
    """Hash the actual identifier, date and OHLCV inputs consumed by price-derived series."""
    cols = ['stock_id', 'date', 'Open', 'High', 'Low', 'Close', 'Volume']
    digest = hashlib.sha256(b'tw-ohlcv-v1')
    for pos in range(0, len(frame), 100_000):
        block = frame.iloc[pos:pos + 100_000][cols].copy()
        block['stock_id'] = block['stock_id'].astype(str)
        block['date'] = pd.to_datetime(block['date']).astype('datetime64[ns]')
        block = block.astype({col: 'float64' for col in cols[2:]})
        digest.update(pd.util.hash_pandas_object(block, index=False).to_numpy().tobytes())
    return digest.hexdigest()


def read_price_derived(path, fingerprint):
    """Skip legacy or mismatched calculations before loading a large parquet into memory."""
    import pyarrow.parquet as pq
    if path.is_file():
        with path.open('rb') as handle:
            metadata = pq.read_metadata(handle).metadata or {}
            attrs = json.loads(metadata.get(b'PANDAS_ATTRS', b'{}'))
            if attrs.get(PANEL_FINGERPRINT) == fingerprint:
                handle.seek(0)
                return pd.read_parquet(handle)
        logging.getLogger(__name__).warning('Price history has changed or lacks provenance: %s', path)
    return None


def official_trading_value(frame):
    """Exchange-reported TWD. Trading_Value is a close-times-volume estimate and is excluded."""
    result = None
    for column in ('trading_value', 'Trading_money'):
        if column in frame:
            amount = pd.to_numeric(frame[column], errors='coerce')
            amount = amount.where(np.isfinite(amount) & (amount.gt(0) | (amount.eq(0) & frame['Volume'].eq(0))))
            result = amount if result is None else result.fillna(amount)
    return result


def retain_trading_value(cached, new, keys=None):
    """Keep recorded cash turnover when a later Yahoo update supplies a bar without it."""
    previous = official_trading_value(cached)
    incoming = official_trading_value(new)
    if previous is None and incoming is None:
        return new
    current = incoming.copy() if incoming is not None else pd.Series(np.nan, index=new.index)
    if previous is not None:
        old_keys = cached.index if keys is None else pd.MultiIndex.from_frame(cached[keys])
        new_keys = new.index if keys is None else pd.MultiIndex.from_frame(new[keys])
        previous = pd.Series(previous.to_numpy(), index=old_keys)
        prior_values = previous.loc[~previous.index.duplicated(keep='last')].reindex(new_keys)
        current = current.fillna(pd.Series(prior_values.to_numpy(), index=new.index))
    return new.assign(trading_value=current)


def weekly_price_sessions(prices, index_path, start, end):
    """Select the exchange's weekly last session when that session has a price observation."""
    observed = pd.DatetimeIndex(pd.to_datetime(prices['date'].dropna().unique())).normalize()
    if index_path.is_file():
        index = pd.read_parquet(index_path, columns=['date', 'stock_id', 'close'])
        valid = index['stock_id'].eq('TAIEX') & pd.to_numeric(index['close'], errors='coerce').gt(0)
        market_dates = pd.DatetimeIndex(pd.to_datetime(index.loc[valid, 'date'])).normalize()
    else:
        # A supplied price panel can also describe an independent, offline study.
        logging.getLogger(__name__).warning('TAIEX calendar unavailable; using dates observed in the input panel')
        market_dates = observed
    market_dates = market_dates.unique().sort_values()
    weekly = pd.Series(market_dates, index=market_dates).resample('W-FRI').last().dropna()
    selected = weekly[weekly.between(pd.Timestamp(start), pd.Timestamp(end)) & weekly.isin(observed)]
    if selected.empty:
        raise ValueError('No weekly price observations in the requested research period')
    return selected.values


def usable_bars(frame, aliases=None):
    ids = frame['stock_id'].astype(str)
    if aliases is None:
        aliases = legacy_otc_aliases(ids.unique())
    prices = frame[['Open', 'High', 'Low', 'Close', 'Volume']].apply(pd.to_numeric, errors='coerce')
    lo, hi = prices['Low'], prices['High']
    # Tolerance for vendor floating-point roundoff only.
    tolerance = np.maximum(hi.abs(), lo.abs()) * 1e-7 + 1e-8
    valid = (~ids.isin(aliases) & np.isfinite(prices).all(axis=1) & lo.gt(0)
             & prices['Close'].ge(0.01) & prices['Volume'].ge(0) & lo.le(hi)
             & prices['Open'].between(lo - tolerance, hi + tolerance)
             & prices['Close'].between(lo - tolerance, hi + tolerance))
    if not valid.all():
        logging.getLogger(__name__).warning('Excluded %d alias or invalid OHLCV rows from panel',
                                            (~valid).sum())
    out = frame.loc[valid]
    amount = official_trading_value(out)
    return out.assign(trading_value=amount) if amount is not None else out
