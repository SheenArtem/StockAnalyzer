"""Exercise local save hooks with temporary archives and a stubbed SA REPORT publisher."""
import json
import sys
from unittest.mock import MagicMock, Mock, call

from filelock import FileLock
import pytest

import ai_report
import macro_dashboard as dashboard
import report_library as library
from tools import macro_compass_report as cli
from tools import report_autosync


HTML = '<!DOCTYPE html>\n<html lang="zh-TW"><body>研究報告</body></html>'


@pytest.fixture(autouse=True)
def publish(monkeypatch, tmp_path):
    stub = Mock()
    monkeypatch.setattr(report_autosync, 'after_save', stub)
    monkeypatch.setattr(library, 'REPORTS_DIR', tmp_path)
    monkeypatch.setattr(dashboard, 'REPORTS_DIR', tmp_path)
    monkeypatch.setattr(cli, 'OUT_DIR', tmp_path)
    return stub


def test_stock_reports_dispatch_after_index_commit_and_unlock(tmp_path, publish):
    visible = []

    def observe(category, path):
        with FileLock(str(tmp_path / '.index.lock'), timeout=0):
            index = json.loads((tmp_path / 'index.json').read_text(encoding='utf-8'))
            visible.append((index[-1]['filename'], path.is_file(), path.with_suffix('.json').is_file()))

    publish.side_effect = observe
    md = library.save_report('MSFT', '# 研究報告')
    page = library.save_report_html('6531.TW', HTML, json_data={'meta': {'ticker': '6531.TW'}})
    pasted = ai_report.import_dashboard_report('XYZ', HTML)
    names = [f'{md}.md', f'{page}.html', f'{pasted}.html']
    assert publish.call_args_list == [call('ai', tmp_path / name) for name in names]
    assert visible == [(names[0], True, False), (names[1], True, True), (names[2], True, False)]


def test_incomplete_or_flagged_reports_do_not_dispatch(publish):
    library.save_report('ABC', '   ')
    library.save_report('ABC', '> ⚠️ **[DRIFT_DETECTED]** Section 8')
    library.save_report_html('ABC', '<html>unfinished')
    with pytest.raises(ValueError):
        ai_report.import_dashboard_report('ABC', 'invalid report')
    publish.assert_not_called()


def test_local_write_failure_does_not_dispatch(monkeypatch, tmp_path, publish):
    monkeypatch.setattr(library, '_write_index', Mock(side_effect=OSError))
    with pytest.raises(OSError):
        library.save_report_html('ABC', HTML, json_data={})
    assert not list(tmp_path.glob('ABC_*'))
    publish.assert_not_called()


def test_sync_exception_preserves_local_report_and_logs_no_payload(publish, caplog):
    publish.side_effect = RuntimeError('sensitive diagnostics')
    rid = library.save_report('XYZ', '# 研究報告')
    assert library.load_report_content(rid) == '# 研究報告'
    assert 'RuntimeError' in caplog.text
    assert 'sensitive diagnostics' not in caplog.text


@pytest.mark.parametrize('ok', [False, True])
def test_macro_worker_only_dispatches_success(monkeypatch, tmp_path, publish, ok):
    monkeypatch.setattr(sys, 'path', sys.path.copy())
    monkeypatch.setitem(sys.modules, 'macro_compass_report', cli)
    result = (True, HTML, {'summary': 'ok'}) if ok else (False, 'failed', None)
    monkeypatch.setattr(cli, 'generate_report_html_local', Mock(return_value=result))
    job = {'progress': []}
    dashboard._macro_report_worker(job, tmp_path)
    if ok:
        assert job['status'] == 'done'
        path = tmp_path / job['result']
        assert path.with_suffix('.json').is_file()
        assert (tmp_path / 'latest.html').read_text(encoding='utf-8') == HTML
        publish.assert_called_once_with('macro', path)
    else:
        assert job['status'] == 'error'
        publish.assert_not_called()


@pytest.mark.parametrize('paste', [HTML, '<html>unfinished'])
def test_macro_paste_only_dispatches_complete_page(monkeypatch, tmp_path, publish, paste):
    ui = MagicMock()
    ui.session_state = {}
    ui.button.side_effect = lambda *args, **kwargs: kwargs.get('key') == 'macro_paste_save'
    ui.text_area.return_value = paste
    ui.selectbox.return_value = '(最新)'
    monkeypatch.setattr(dashboard, 'st', ui)
    dashboard._render_ai_report_section()
    if paste == HTML:
        [page] = tmp_path.glob('????-??-??_??????.html')
        publish.assert_called_once_with('macro', page)
    else:
        publish.assert_not_called()


def test_exporting_macro_prompt_does_not_dispatch(monkeypatch, publish):
    monkeypatch.setattr(cli, 'collect_context', lambda: 'context')
    monkeypatch.setattr(cli, 'build_prompt', lambda context, fmt: 'prompt')
    assert cli.export_prompt().name == 'latest_prompt.md'
    publish.assert_not_called()


@pytest.mark.parametrize('use_second,second_ok,council_ok,expected', [
    (True, True, True, True),
    (True, False, True, False),  # fallback includes the failed analyst's diagnostic
    (True, True, False, False),
    (False, False, False, True),  # explicitly disabled analyst
])
def test_macro_cli_only_dispatches_finished_reports(
        monkeypatch, publish, use_second, second_ok, council_ok, expected):
    monkeypatch.setattr(cli, 'collect_context', lambda: 'context')
    monkeypatch.setattr(cli, 'build_prompt', lambda context: 'prompt')
    monkeypatch.setattr(cli, 'call_claude_opus', lambda prompt: (True, 'first'))
    monkeypatch.setattr(cli, 'call_claude_sonnet_second', lambda prompt: (second_ok, 'second'))
    monkeypatch.setattr(cli, 'call_claude_sonnet_council', lambda *args: (council_ok, 'council'))
    page = cli.run(use_second=use_second)
    assert page.with_suffix('.meta.json').is_file()
    if expected:
        publish.assert_called_once_with('macro', page)
    else:
        publish.assert_not_called()
