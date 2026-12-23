"""Individual report storage and presentation shared by Streamlit and the publisher."""
from datetime import datetime
from pathlib import Path
import json
import logging
import os
import re
import tempfile

from filelock import FileLock

from ticker_market import is_tw


logger = logging.getLogger(__name__)
REPORTS_DIR = Path(__file__).resolve().parent / 'data' / 'ai_reports'
# Keep historical IDs and permit an extra suffix if two saves finish in the same second.
_REPORT_ID = re.compile(r'(?P<ticker>[\w.^-]+)_(?P<day>\d{8})_(?P<time>\d{6})(?:_(?P<n>\d+))?')
_LEGACY_NOTE = ('舊版美股分析程式會將投入資本報酬率（ROIC）與自由現金流殖利率（FCF Yield）'
                '放大 100 倍。本文保留當時的原文，引用上述數字的論點請以同期間財報重新核對。')


def _atomic_text(path, content):
    fd, temp_name = tempfile.mkstemp(dir=path.parent, prefix='.' + path.name + '.', suffix='.tmp')
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temp_name, path)
    finally:
        Path(temp_name).unlink(missing_ok=True)


def _index_on_disk(directory):
    path = directory / 'index.json'
    if not path.exists():
        return []
    with path.open(encoding='utf-8') as stream:
        records = json.load(stream)
    if not isinstance(records, list) or any(not isinstance(row, dict) or
            not isinstance(row.get('report_id'), str) for row in records):
        raise ValueError(f'報告庫索引格式錯誤：{path}')
    return records


def _report_files(directory):
    """Derive enough metadata to display genuine report files missing from the old index."""
    if not directory.is_dir():
        return {}
    records = {}
    for path in sorted(directory.iterdir()):
        match = _REPORT_ID.fullmatch(path.stem)
        if path.suffix not in ('.html', '.md') or not match or not path.is_file():
            continue
        try:
            dt = datetime.strptime(match['day'] + match['time'], '%Y%m%d%H%M%S')
        except ValueError:
            continue
        records.setdefault(path.stem, dict(report_id=path.stem, ticker=match['ticker'],
                                           filename=path.name, format=path.suffix[1:],
                                           date=f'{dt:%Y-%m-%d}', time=f'{dt:%H:%M:%S}'))
    return records


def load_report_index(directory=None, *, strict=False):
    directory = REPORTS_DIR if directory is None else Path(directory)
    try:
        index = _index_on_disk(directory)
    except (OSError, ValueError) as exc:
        if strict:
            raise
        logger.error('報告索引無法讀取，依現存檔案列出報告：%s', exc)
        index = []
    files = _report_files(directory)
    result = []
    for row in index:
        record = files.pop(row['report_id'], None)
        if record is not None:
            # Files on disk establish the real filename and format; retain historic scores and labels.
            result.append({**row, **record})
    return result + list(files.values())


def _write_index(records):
    _atomic_text(REPORTS_DIR / 'index.json', json.dumps(records, ensure_ascii=False, indent=2))


def notify_report_saved(category: str, path: Path, content: str) -> None:
    """Notify the publisher only after the local report is committed and locks are released."""
    text = content.strip()
    if path.suffix == '.html':
        ready = (re.match(r'(?:<!doctype\s+html\b[^>]*>\s*)?<html\b', text, re.I)
                 and re.search(r'</html\s*>\s*$', text, re.I))
    else:
        ready = path.suffix == '.md' and text and not text.startswith('> ⚠️ **[DRIFT_DETECTED]**')
    if not ready:
        logger.warning('報告未完整或待人工複核，未自動同步 SA REPORT（%s）', path.name)
        return
    try:
        # The publisher imports this library to read the archive.
        from tools.report_autosync import after_save
        after_save(category, path)
    except Exception as exc:
        logger.error('已存入本機，SA REPORT 自動同步異常（%s，%s）', path.name, type(exc).__name__)


def _save(ticker, content, fmt, trigger_score, trend_score, value_score, json_data, units_checked):
    ticker = str(ticker or '').strip().upper()
    if not re.fullmatch(r'[A-Z0-9.^-]{1,20}', ticker):
        raise ValueError('股票代號格式不正確')
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    with FileLock(str(REPORTS_DIR / '.index.lock')):
        index = load_report_index(strict=True)
        stamp = datetime.now()
        base = f'{ticker}_{stamp:%Y%m%d_%H%M%S}'
        rid = base
        n = 0
        while any((REPORTS_DIR / f'{rid}.{ext}').exists() for ext in ('md', 'html', 'json')):
            n += 1
            rid = f'{base}_{n}'
        filename = f'{rid}.{fmt}'
        record = dict(report_id=rid, ticker=ticker, date=f'{stamp:%Y-%m-%d}', time=f'{stamp:%H:%M:%S}',
                      filename=filename, format=fmt, trigger_score=trigger_score, trend_score=trend_score,
                      value_score=value_score, us_percent_units_checked=units_checked)
        created = []
        try:
            if json_data is not None:
                sidecar = REPORTS_DIR / f'{rid}.json'
                _atomic_text(sidecar, json.dumps(json_data, ensure_ascii=False, indent=2))
                created.append(sidecar)
            path = REPORTS_DIR / filename
            _atomic_text(path, content)
            created.append(path)
            _write_index(index + [record])
        except BaseException:
            for path in created:
                path.unlink(missing_ok=True)
            raise
    notify_report_saved('ai', path, content)
    return rid


def save_report(ticker, content, trigger_score=None, trend_score=None, value_score=None, *, units_checked=False):
    return _save(ticker, content, 'md', trigger_score, trend_score, value_score, None, units_checked)


def save_report_html(ticker, html_content, trigger_score=None, trend_score=None, value_score=None,
                     json_data=None, *, units_checked=False):
    return _save(ticker, html_content, 'html', trigger_score, trend_score, value_score, json_data, units_checked)


def present_report(record, content):
    """Annotate legacy US metrics at read/export time. Preserve archived source text and sidecars."""
    if (record.get('us_percent_units_checked') or is_tw(record['ticker'])
            or not re.search(r'ROIC|FCF\s*Yield|自由現金流殖利率|投入資本報酬率', content, re.I)):
        return content
    if record['format'] == 'md':
        return f'> **歷史數值勘誤**　{_LEGACY_NOTE}\n\n{content}'
    banner = f'<aside data-stockpulse-correction="us-percent" style="padding:1em;background:#fff3cd;color:#402d00">歷史數值勘誤　{_LEGACY_NOTE}</aside>'
    if 'data-stockpulse-correction="us-percent"' in content:
        return content
    body = re.search(r'<body\b[^>]*>', content, re.I)
    pos = body.end() if body else 0
    return content[:pos] + banner + content[pos:]


def get_report_filepath(report_id):
    record = next((r for r in load_report_index() if r['report_id'] == report_id), None)
    return str(REPORTS_DIR / record['filename']) if record else None


def load_report_content(report_id):
    record = next((r for r in load_report_index() if r['report_id'] == report_id), None)
    if record is None:
        return None
    try:
        raw = (REPORTS_DIR / record['filename']).read_text(encoding='utf-8')
    except FileNotFoundError:
        return None
    return present_report(record, raw)


def delete_report(report_id):
    if not _REPORT_ID.fullmatch(report_id):
        raise ValueError('報告 ID 格式錯誤')
    if not REPORTS_DIR.is_dir():
        return
    with FileLock(str(REPORTS_DIR / '.index.lock')):
        index = load_report_index(strict=True)
        for ext in ('json', 'md', 'html'):
            (REPORTS_DIR / f'{report_id}.{ext}').unlink(missing_ok=True)
        _write_index([r for r in index if r['report_id'] != report_id])


def list_reports_for_ticker(ticker):
    return sorted((r for r in load_report_index() if r['ticker'] == ticker),
                  key=lambda r: (r['date'], r['time'], r['report_id']), reverse=True)
