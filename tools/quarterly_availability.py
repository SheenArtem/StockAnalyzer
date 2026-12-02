"""Earliest usable trading date for Taiwanese quarterly data used in historical screens."""
import json
import logging
import re
from pathlib import Path

import pandas as pd


log = logging.getLogger(__name__)
_RELEASE = re.compile(
    r'(?:公布|公佈|發布|發佈|公告)(?:本公司(?:合併)?)?\s*'
    r'(\d{3,4})\s*年(?:度)?\s*第?\s*([一二三四1234])\s*季(?:度)?'
    r'(?:合併)?(?:財務報告|財務報表|財報|財務業績)'
)
_QUARTER = dict(zip('一二三四1234', [1, 2, 3, 4] * 2))


def load_release_dates(meta_dir, filings_path=None):
    """Read dated MOPS announcements that identify the exact reported fiscal quarter."""
    dates = {}
    for file in sorted(Path(meta_dir).glob('*.json')):
        for item in json.loads(file.read_text(encoding='utf-8-sig')):
            match = _RELEASE.search(item.get('desc') or '')
            release = re.fullmatch(r'(\d{3,4})/(\d{1,2})/(\d{1,2})', item.get('date') or '')
            if not match or not release or not item.get('stock_id'):
                continue
            year, quarter = int(match[1]), _QUARTER[match[2]]
            year += 1911 if year < 1911 else 0
            y, m, d = map(int, release.groups())
            announced = pd.Timestamp(y + (1911 if y < 1911 else 0), m, d)
            period = pd.Period(f'{year}Q{quarter}', freq='Q').end_time.normalize()
            if announced <= period:
                continue
            # Day-level inputs do not establish that a release preceded the exchange close.
            key = (str(item['stock_id']), period)
            available = announced + pd.Timedelta(days=1)
            dates[key] = min(available, dates.get(key, available))
    if filings_path is not None:
        path = Path(filings_path)
        if path.suffix.lower() == '.csv':
            filings = pd.read_csv(path, dtype={'stock_id': str})
        else:
            filings = pd.read_parquet(path)
        for row in filings[['stock_id', 'quarter_end', 'published_at', 'source']].itertuples(index=False):
            sid = str(row.stock_id).strip()
            period = pd.Timestamp(row.quarter_end).normalize()
            release = pd.Timestamp(row.published_at)
            if release.tzinfo is not None:
                release = release.tz_convert('Asia/Taipei').tz_localize(None)
            if (pd.isna(row.stock_id) or not sid or pd.isna(period) or not period.is_quarter_end
                    or pd.isna(release) or release.normalize() <= period
                    or pd.isna(row.source) or not str(row.source).strip()):
                raise ValueError(f'Invalid filing evidence for {sid}, {row.quarter_end}')
            key = (sid, period)
            available = release.normalize() + pd.Timedelta(days=1)
            dates[key] = min(available, dates.get(key, available))
    return dates


def with_available_dates(frame, releases, label):
    """Keep only periods with a verified date. Never infer publication from quarter end."""
    frame = frame.copy()
    frame['stock_id'] = frame['stock_id'].astype(str)
    frame['date'] = pd.to_datetime(frame['date']).dt.normalize()
    known = pd.Series([releases.get(k, pd.NaT) for k in zip(frame.stock_id, frame.date)],
                      index=frame.index, dtype='datetime64[ns]')
    if 'available_date' in frame:
        # Programmatic callers can also provide the first usable date and its evidence.
        explicit = pd.to_datetime(frame['available_date'], errors='raise').dt.normalize()
        source = frame.get('publication_source', pd.Series('', index=frame.index))
        verified = source.fillna('').astype(str).str.strip().ne('')
        known = explicit.where(explicit.gt(frame['date']) & verified).combine_first(known)
    frame['available_date'] = known
    missing = frame['available_date'].isna()
    if missing.any():
        log.warning('%s: excluding %d/%d quarter rows with no verified publication date',
                    label, missing.sum(), len(frame))
    return frame.loc[~missing].sort_values(['stock_id', 'date'])


def latest_published(frame, day):
    """Newest fiscal period known by the scan date, preserving missing cells in that row."""
    return frame.loc[frame['available_date'].le(day)].drop_duplicates('stock_id', keep='last')


def require_coverage(source, published, start, end, label, allow_partial=False):
    """Check disclosure evidence by fiscal quarter, including the period preceding the study."""
    first = pd.Timestamp(start).to_period('Q').start_time - pd.offsets.QuarterEnd()
    dates = pd.to_datetime(source['date'])
    periods = source.loc[dates.between(first, pd.Timestamp(end), inclusive='left')].copy()
    periods['date'] = pd.to_datetime(periods['date'])
    quarter_ends = pd.period_range(first, end, freq='Q').end_time.normalize()
    quarter_ends = quarter_ends[quarter_ends < pd.Timestamp(end)]
    expected = periods.groupby('date')['stock_id'].nunique().reindex(quarter_ends, fill_value=0)
    confirmed = published.groupby('date')['stock_id'].nunique().reindex(expected.index, fill_value=0)
    gaps = expected.eq(0) | confirmed.div(expected).lt(0.8)
    if expected.empty or gaps.any():
        message = (f'{label}: publication evidence below 80% in {int(gaps.sum())} fiscal quarters; '
                   f'{int(confirmed.sum())}/{int(expected.sum())} company-quarters covered')
        if not allow_partial or not confirmed.sum():
            raise ValueError(message)
        log.warning('PARTIAL RESEARCH: %s', message)


def prepare_quarters(inputs, meta_dir, filings_path, start, end, allow_partial):
    releases = load_release_dates(meta_dir, filings_path)
    result = []
    for label, frame in inputs:
        published = with_available_dates(frame, releases, label)
        require_coverage(frame, published, start, end, label, allow_partial)
        result.append(published)
    return result


def read_market_journal(path):
    """Formal validation reports require a regenerated, coverage-checked simulator output."""
    frame = pd.read_parquet(path)
    if (frame.empty or 'publication_scope' not in frame
            or not frame['publication_scope'].fillna('').eq('coverage_checked').all()):
        raise ValueError(f'{path}: quarterly publication coverage unverified. '
                         'Regenerate the market journal with documented company-quarter filing dates.')
    return frame
