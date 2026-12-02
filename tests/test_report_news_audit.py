"""Offline regressions for report inputs, archive integrity, and the nightly news window."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
import json
import subprocess
import sys

import pandas as pd
import pytest

import ai_report
import piotroski
import report_library as library
from tools import news_flow_anomaly, news_theme_extract, publish_reports, theme_momentum


def test_us_financial_percentages_reach_prompt_once(monkeypatch):
    monkeypatch.setattr(piotroski, 'calculate_fscore_us', lambda ticker: None)
    monkeypatch.setattr(piotroski, 'calculate_zscore_us', lambda ticker, cap: None)
    monkeypatch.setattr(piotroski, 'calculate_extra_metrics_us',
                        lambda ticker, cap: {'roic': -1.12, 'fcf_yield': -9.04})
    result = ai_report._build_fundamental_data({'Market Cap': '1B'}, 'IREN')
    assert 'ROIC: -1.1%' in result
    assert 'FCF Yield: -9.0%' in result


def test_value_score_uses_configured_weights_and_otc_id(monkeypatch):
    import value_screener
    def score(self, ticker, row):
        assert ticker == row['stock_id'] == '3324'
        return {'value_score': 48, 'scores': {'gm_qoq': 12, 'smart_money': 88}}
    monkeypatch.setattr(value_screener.ValueScreener, '_score_single', score)
    monkeypatch.setattr(value_screener.ValueScreener, '__init__', lambda self: setattr(self, 'config',
                        dict(value_screener.DEFAULT_CONFIG, weight_gm_qoq=0.12)))
    text = ai_report._build_value_score('3324.TWO', {}, None)
    assert '毛利率季變動 (12%): 12.0' in text
    assert '聰明錢 (0%): 88.0' in text


def test_paste_accepts_the_exported_json_and_existing_html(monkeypatch, tmp_path):
    monkeypatch.setattr(library, 'REPORTS_DIR', tmp_path)
    sample = dict(meta={'ticker': '3324.TWO'}, summary={}, technical={}, chip={}, valuation={}, bull_bear={})
    rid = ai_report.import_dashboard_report('', json.dumps(sample))
    assert rid.startswith('3324.TWO_')
    assert 'window.REPORT_DATA' in library.load_report_content(rid)
    assert json.loads((tmp_path / f'{rid}.json').read_text(encoding='utf-8')) == sample
    html = '<!doctype html><html><body>original</body></html>'
    other = ai_report.import_dashboard_report('ABC', html)
    assert library.load_report_content(other) == html
    with pytest.raises(ValueError):
        ai_report.import_dashboard_report('ABC', 'not a report')
    assert len(library.load_report_index()) == 2


def test_library_recovers_orphans_and_keeps_concurrent_saves(monkeypatch, tmp_path):
    monkeypatch.setattr(library, 'REPORTS_DIR', tmp_path)
    class FixedDate(datetime):
        @classmethod
        def now(cls):
            return cls(2026, 11, 30, 12, 0)
    monkeypatch.setattr(library, 'datetime', FixedDate)
    orphan = 'ABC_20261130_010101'
    (tmp_path / f'{orphan}.html').write_text('<body>ROIC example</body>', encoding='utf-8')
    index_file = tmp_path / 'index.json'
    index_file.write_text(json.dumps([{'report_id': 'ABC_20261129_010101'}]), encoding='utf-8')
    with ThreadPoolExecutor(max_workers=6) as pool:
        ids = list(pool.map(lambda i: library.save_report('ABC', str(i)), range(12)))
    assert len(set(ids)) == 12
    assert {r['report_id'] for r in library.load_report_index()} == {*ids, orphan}
    assert '歷史數值勘誤' in library.load_report_content(orphan)
    assert '歷史數值勘誤' not in (tmp_path / f'{orphan}.html').read_text(encoding='utf-8')
    checked = library.save_report('ABC', 'ROIC 2%', units_checked=True)
    assert library.load_report_content(checked) == 'ROIC 2%'
    library.delete_report(orphan)
    assert library.get_report_filepath(orphan) is None
    index_file.write_text('invalid', encoding='utf-8')
    with pytest.raises(ValueError):
        library.save_report('ABC', 'new report')
    assert index_file.read_text(encoding='utf-8') == 'invalid'
    assert len(list(tmp_path.glob('*.md'))) == 13


def test_publish_retries_clean_pending_commit(monkeypatch, tmp_path):
    monkeypatch.setattr(publish_reports, 'ensure_repo', lambda path: None)
    monkeypatch.setattr(publish_reports, 'sync_files', lambda path: 1)
    monkeypatch.setattr(publish_reports, 'build_index', lambda path: '<html></html>')
    monkeypatch.setattr(publish_reports, 'load_cta_index', lambda: [])
    monkeypatch.setattr(publish_reports, 'SOURCES', {})
    commands = []
    def git(args, cwd):
        commands.append(args[0])
        if args[0] == 'diff':
            return subprocess.CompletedProcess(args, int(commands.count('diff') == 1), '', '')
        if args[0] == 'push' and commands.count('push') == 1:
            return subprocess.CompletedProcess(args, 1, '', 'offline')
        return subprocess.CompletedProcess(args, 0, ' \trefs/heads/main:refs/heads/main\told..new', '')
    monkeypatch.setattr(publish_reports, '_run_git', git)
    assert not publish_reports.publish(tmp_path)['ok']
    assert publish_reports.publish(tmp_path)['pushed']
    assert commands.count('push') == 2 and commands.count('-c') == 1


def test_news_extraction_preserves_targets_and_events_through_rebuild(tmp_path, monkeypatch):
    m = news_theme_extract
    for constant, name in [('ARCHIVE_DIR', 'archive'), ('ANALYST_TARGETS_PATH', 'targets.parquet'),
                           ('MATERIAL_EVENTS_PATH', 'events.parquet')]:
        monkeypatch.setattr(m, constant, tmp_path / name)
    article = {'date': datetime.now().date().isoformat(), 'title': 'quarterly briefing', 'source': 'fixture'}
    classified = {'id': 'Article 1', 'themes': ['orders'], 'tickers': ['2345'],
                  'material_event_type': 'major_contract',
                  'target_prices': [{'broker': 'fixture', 'price': 120, 'rating': 'Buy'}]}
    rows = m._build_rows(m.merge_extracted_batch([article], [classified]))
    m.append_to_archive(rows)
    assert m.rebuild_analyst_targets()['rows'] == m.rebuild_material_events()['rows'] == 1
    assert pd.read_parquet(m.ANALYST_TARGETS_PATH).iloc[0]['target_price'] == 120
    assert pd.read_parquet(m.MATERIAL_EVENTS_PATH).iloc[0]['material_event_type'] == 'major_contract'


@pytest.mark.parametrize(('module', 'loader'), [(news_flow_anomaly, '_load_archive_last_8d'),
                                               (theme_momentum, '_load_archive_last_30d')])
def test_news_window_uses_requested_day_for_partitions_and_midnight_default(tmp_path, monkeypatch, module, loader):
    monkeypatch.setattr(module, 'ARCHIVE_DIR', tmp_path)
    for day in ['2020-01-31', '2020-02-01', '2020-02-02']:
        folder = tmp_path / day[:7]
        folder.mkdir(exist_ok=True)
        rows = pd.DataFrame([dict(date=day, ticker='2330', theme='a', event_id=day, article_type='individual')])
        dest = folder / 'articles.parquet'
        if dest.exists():
            rows = pd.concat([pd.read_parquet(dest), rows], ignore_index=True)
        rows.to_parquet(dest)
    result = getattr(module, loader)(pd.Timestamp('2020-02-01'))
    assert result.date.tolist() == [pd.Timestamp('2020-01-31'), pd.Timestamp('2020-02-01')]
    seen = []
    def capture(day):
        seen.append(day)
        return pd.DataFrame()
    monkeypatch.setattr(module, loader, capture)
    monkeypatch.setattr(sys, 'argv', ['news', '--dry-run'])
    assert module.main() == 0
    assert seen == [pd.Timestamp.now().normalize() - pd.Timedelta(days=1)]


def test_macro_report_reads_both_pcr_history_columns(monkeypatch):
    from tools import macro_compass_report as macro
    frame = pd.DataFrame({'pc_ratio_oi': [1.23], 'pc_ratio_volume': [1.45]},
                         index=pd.DatetimeIndex(['2026-12-01'], name='date'))
    monkeypatch.setattr(macro, '_safe_read_parquet', lambda path: frame if path.name == 'pcr_history.parquet' else None)
    for name in ('dividend_revenue', 'market_banner', 'taifex_data'):
        monkeypatch.setitem(sys.modules, name, None)
    prompt = macro.collect_context()
    assert 'H. 情緒/期權' in prompt
    assert '[pcr_volume]: 當前 1.45' in prompt
    assert '[pcr_oi]: 當前 1.23' in prompt


def test_news_replay_replaces_the_selected_day_preserving_other_dates(tmp_path):
    out = tmp_path / 'alerts.parquet'
    day1 = pd.Timestamp('2026-11-29')
    day2 = pd.Timestamp('2026-11-30')
    for day in (day1, day2):
        news_theme_extract.write_news_detections(out, day, pd.DataFrame([{'detection_date': day, 'ticker': 'ABC'}]))
    new = pd.DataFrame([{'detection_date': day2, 'ticker': 'DEF'}])
    for _ in range(2):
        news_theme_extract.write_news_detections(out, day2, new)
    rows = pd.read_parquet(out)
    assert list(zip(rows.detection_date, rows.ticker)) == [(day2, 'DEF'), (day1, 'ABC')]
    news_theme_extract.write_news_detections(out, day2, pd.DataFrame())
    assert pd.read_parquet(out)['ticker'].tolist() == ['ABC']
    assert list(news_theme_extract.news_detection_dates('2020-03-01', '2020-02-28')) == list(
        pd.date_range('2020-02-28', periods=3))


def test_report_index_is_shared_across_processes(tmp_path):
    source = ('from pathlib import Path\nimport sys, report_library as lib\n'
              'lib.REPORTS_DIR=Path(sys.argv[1])\n'
              'for i in range(3): lib.save_report("ABC", str(i))')
    with ThreadPoolExecutor(max_workers=3) as pool:
        runs = list(pool.map(lambda _: subprocess.run([sys.executable, '-B', '-c', source, str(tmp_path)],
                                                       capture_output=True, timeout=30), range(3)))
    assert all(run.returncode == 0 for run in runs), [run.stderr for run in runs]
    index = json.loads((tmp_path / 'index.json').read_text(encoding='utf-8'))
    assert len(index) == len({r['report_id'] for r in index}) == 9


@pytest.mark.parametrize(('market_date', 'expected'), [
    ('2026-11-27', '交易日 2026-11-27'),
    (None, '擷取日 2026-11-30，交易日未知'),
])
def test_report_labels_risk_trading_and_capture_dates(tmp_path, monkeypatch, market_date, expected):
    monkeypatch.setattr(ai_report, '__file__', str(tmp_path / 'ai_report.py'))
    directory = tmp_path / 'data' / 'sentiment'
    directory.mkdir(parents=True)
    row = {'date': '2026-11-30', 'composite': 60, 'zone': 'yellow'}
    if market_date:
        row['data_date'] = market_date
    pd.DataFrame([row]).to_parquet(directory / 'risk_score_history.parquet')
    assert f'系統性風險燈 ({expected})' in ai_report._build_macro_context('3324.TWO')


def test_multi_stock_news_assigns_only_named_targets_and_events(tmp_path, monkeypatch):
    from types import SimpleNamespace
    article = {'article_type': 'individual', 'themes': ['orders'], 'tickers': ['3324', '2330'],
               'date': datetime.now().date().isoformat(), 'title': 'fixture', 'source': 'fixture',
               'material_event_tickers': ['2330'], 'material_event_type': 'major_contract',
               'target_prices': [{'broker': 'USD 比較', 'price': 5, 'ticker': '3324', 'currency': 'USD'},
                                 {'broker': '台幣比較', 'price': 50, 'ticker': '3324', 'currency': 'TWD'},
                                 {'broker': '舊版幣別', 'price': 10, 'ticker': '3324'},
                                 {'broker': '未指明公司', 'price': 99, 'currency': 'TWD'}]}
    rows = news_theme_extract._build_rows([article])
    target_rows = {r['ticker']: r for r in rows}
    assert target_rows['3324']['material_event_type'] == ''
    assert target_rows['2330']['material_event_type'] == 'major_contract'
    assert target_rows['2330']['target_prices_json'] == '[]'
    assert len(json.loads(target_rows['3324']['target_prices_json'])) == 3

    monkeypatch.setattr(ai_report, '__file__', str(tmp_path / 'ai_report.py'))
    monkeypatch.setattr(news_theme_extract, 'ARCHIVE_DIR', tmp_path / 'archive')
    monkeypatch.setattr(news_theme_extract, 'ANALYST_TARGETS_PATH', tmp_path / 'data/news/analyst_targets.parquet')
    news_theme_extract.append_to_archive(rows)
    news_theme_extract.rebuild_analyst_targets()
    seen = []
    def yahoo(symbol):
        seen.append(symbol)
        return SimpleNamespace(info={'targetMeanPrice': 100, 'currency': 'TWD'})
    monkeypatch.setitem(sys.modules, 'yfinance', SimpleNamespace(Ticker=yahoo))
    prompt = ai_report._build_analyst_targets_context('3324.TWO')
    assert seen == ['3324.TWO']
    assert '目標 5 USD\n' in prompt + '\n'
    assert '目標 10 幣別未明\n' in prompt + '\n'
    assert '目標 50 TWD [outlier' in prompt


def test_legacy_unnamed_prices_are_distinct_without_inventing_brokers(tmp_path, monkeypatch):
    m = news_theme_extract
    monkeypatch.setattr(m, 'ARCHIVE_DIR', tmp_path / 'archive')
    monkeypatch.setattr(m, 'ANALYST_TARGETS_PATH', tmp_path / 'targets.parquet')
    row = {'date': datetime.now().date().isoformat(), 'title': 'fixture', 'tickers': ['2345'],
           'themes': ['a', 'b'], 'target_prices': [{'broker': '', 'price': 2750}, {'price': 3000}]}
    m.append_to_archive(m._build_rows([row]))
    assert m.rebuild_analyst_targets() == {'rows': 2, 'tickers': 1, 'brokers': 0}
    result = pd.read_parquet(m.ANALYST_TARGETS_PATH)
    assert set(result.target_price) == {2750, 3000}
    assert list(result.broker) == ['', '']


def test_public_library_matches_real_reports_and_marks_legacy_content(tmp_path, monkeypatch):
    src, dst = tmp_path / 'source', tmp_path / 'public'
    src.mkdir()
    (dst / 'ai').mkdir(parents=True)
    official = 'IREN_20261130_120000.html'
    obsolete = 'STALE_20261129_010101.html'
    original = '<html><body>ROIC -112%</body></html>'
    (src / official).write_text(original, encoding='utf-8')
    (src / 'draft.html').write_text('<html>scratch</html>', encoding='utf-8')
    (dst / 'ai' / obsolete).write_text('previously published', encoding='utf-8')
    monkeypatch.setattr(publish_reports, 'SOURCES', {'ai': src})
    monkeypatch.setattr(publish_reports, 'load_cta_index', lambda: [])
    assert publish_reports.sync_files(dst) == 1
    assert '歷史數值勘誤' in (dst / 'ai' / official).read_text(encoding='utf-8')
    assert (src / official).read_text(encoding='utf-8') == original
    assert not (dst / 'ai' / 'draft.html').exists()
    index = publish_reports.build_index(dst)
    assert official in index and obsolete not in index


def test_ai_macro_context_identifies_the_actual_valuation_inputs(tmp_path, monkeypatch):
    from banner_risk_score_v4_slow import FEATURE_LABELS

    monkeypatch.setattr(ai_report, '__file__', str(tmp_path / 'ai_report.py'))
    directory = tmp_path / 'data' / 'macro'
    directory.mkdir(parents=True)
    pd.DataFrame([dict(date='2026-12-02', tw_market_pe=20., tw_market_pb=3.,
                       tw_market_yield=2., buffett_rank_tw=93.)]).to_parquet(directory / 'valuation_panel.parquet')
    assert '加權指數近十年百分位 P93' in ai_report._build_macro_context('3324.TWO')
    assert '加權指數' in FEATURE_LABELS['buffett_rank_tw']['name']
    assert 'S&P 500' in FEATURE_LABELS['buffett_indicator_us']['name']
