"""Isolated archives, a disposable Git remote and simulated Pages. No public writes."""
import json
from pathlib import Path
import shutil
import subprocess
from unittest.mock import Mock

import pytest

import report_library as library
from tools import publish_reports as site
from tools import report_autosync as sync
from tools import report_delivery as delivery


HTML = '<html><body>正式報告</body></html>'
RID = '2026-12-23_6531_valuation_v001_cta'


@pytest.fixture
def archive(tmp_path, monkeypatch):
    cta = tmp_path / 'reports'
    cta.mkdir()
    src = {name: tmp_path / name for name in ('ai', 'macro')}
    for root in src.values():
        root.mkdir()
    monkeypatch.setattr(site, 'CTA_DIR', cta)
    monkeypatch.setattr(site, 'SOURCES', src)
    monkeypatch.setattr(library, 'REPORTS_DIR', src['ai'])
    monkeypatch.setattr(sync, 'STATE', tmp_path / 'state')
    monkeypatch.setattr(delivery, '_public', Mock(side_effect=AssertionError('network disabled')))
    monkeypatch.setattr(site, 'DEFAULT_PUBLISH_REPO', tmp_path / 'mirror')
    monkeypatch.setattr(site, 'PUBLISH_REPO_URL', (tmp_path / 'remote.git').as_posix())
    row = dict(report_id=RID, ticker='6531', title='愛普 & 估值', date='2026-12-23', time='13:15:00')
    (cta / 'cta_index.json').write_text(json.dumps([row]), encoding='utf-8')
    links = f'<div class="web aside">隨附查核檔　<a href="{RID}_files/6531.xlsx">模型</a></div>'
    files = {RID + '.html': HTML.replace('正式報告', links + '正式報告').encode(),
             RID + '.pdf': b'%PDF-1.7 sample'}
    for name, data in files.items():
        (cta / name).write_bytes(data)
    d5 = cta / 'D5.json'
    proof = dict(grade='B 條件式驗收', record=row, files={p: delivery.digest(b) for p, b in files.items()})
    d5.write_text(json.dumps(proof), encoding='utf-8')
    return d5


def test_untracked_cta_requires_matching_local_acceptance(archive, tmp_path):
    path = sync.queue_cta(RID, archive)
    job = json.loads(path.read_text(encoding='utf-8'))['job']
    assert job['source'] != job['files'][job['href']] == delivery.digest(HTML.encode())
    assert set(job['files']) == {'cta/' + RID + ext for ext in ['.html', '.pdf']}
    site.sync_cta_reports(tmp_path)
    assert (tmp_path / job['href']).read_bytes() == HTML.encode()
    assert b'xlsx' in (archive.parent / (RID + '.html')).read_bytes()
    proof = json.loads(archive.read_text(encoding='utf-8'))
    for edits in ({'ok': False}, {'ok': True, 'grade': 'C'}, {'record': {}}, {'rid': 'other'}):
        archive.write_text(json.dumps({**proof, **edits}), encoding='utf-8')
        with pytest.raises(ValueError):
            sync.queue_cta(RID, archive)
    archive.write_text(json.dumps(proof), encoding='utf-8')
    (archive.parent / (RID + '.pdf')).write_bytes(b'%PDF-edited')
    with pytest.raises(ValueError):
        sync.queue_cta(RID, archive)
    assert not sync.drain() and path.is_file()


def test_real_save_enqueues_only_the_new_report(archive, tmp_path, monkeypatch):
    monkeypatch.setattr(sync, 'threading', Mock())
    library.save_report('NEW', '# 標題 <script>example</script>')
    path, = (sync.STATE / 'pending').glob('*.json')
    job = json.loads(path.read_text(encoding='utf-8'))['job']
    _, files = sync._prepare('ai', job['name'])
    page = files[job['href']]
    assert b'&lt;script&gt;' in page and b'<script>' not in page
    out = tmp_path / 'site'
    (out / 'ai').mkdir(parents=True)
    (out / job['href']).write_bytes(page)
    assert job['href'] in site.build_index(out)
    sync.after_save('ai', tmp_path / job['name'])
    library.save_report_html('NEW', HTML.replace('正式報告', '<a href="file:///private">x</a>'))
    library.save_report_html('TEST', HTML.replace('正式報告', 'https://example.invalid/?token=demo'))
    assert list(path.parent.glob('*.json')) == [path]
    sync.threading.Thread.assert_called_once()


@pytest.mark.parametrize("url,allowed", [
    ("https://markets.newyorkfed.org/api/example.json?date=2026", True),
    ("https://example.org/source.csv", True), ("tables/model.xlsx", False),
    ("./proof.zip", False), ("file:///data/source.csv", False),
    ("https://example.org/source.csv?access_token=demo", False),
])
def test_public_sources_and_private_attachments(url, allowed):
    assert bool(sync.PRIVATE.search(f'<a href="{url}">source</a>')) != allowed


def test_macro_late_retry_keeps_newest_and_existing_cards(archive, tmp_path):
    home = site.build_index(tmp_path / 'empty').replace('\n', '\r\n').encode()
    for tm, first in [('130000', True), ('125900', False), ('130001', True)]:
        name = '2026-12-23_' + tm + '.html'
        (site.SOURCES['macro'] / name).write_bytes(HTML.encode())
        job, files = sync._prepare('macro', name)
        home, newest = delivery._insert(home, 'macro', job['href'], job['title'], job['stamp'])
        assert newest is first and len(files) == 1
        assert delivery._insert(home, 'macro', job['href'], job['title'], job['stamp'])[0] == home
    assert home.count(b'href="macro/latest.html"') == 1 and home.count(b'class="card"') == 3


def _git(root, *args):
    return subprocess.check_output(['git', *args], cwd=root).strip()


@pytest.mark.skipif(not shutil.which('git'), reason='local git executable required')
def test_local_git_publish_retry_and_immutable_versions(archive, tmp_path, monkeypatch):
    for role in ('AUTHOR', 'COMMITTER'):
        monkeypatch.setenv('GIT_' + role + '_NAME', 'Test')
        monkeypatch.setenv('GIT_' + role + '_EMAIL', 'test@example.invalid')
    root = site.DEFAULT_PUBLISH_REPO
    root.mkdir()
    _git(root, 'init', '-b', 'main')
    (root / 'cta').mkdir()
    for ext in ('.html', '.pdf'):
        (root / 'cta' / (RID + ext)).write_bytes(b'prior')
    initial = site.build_index(root).replace(RID, 'old').replace('\n', '\r\n').encode()
    for file in (root / 'cta').iterdir():
        file.rename(file.with_name('old' + file.suffix))
    (root / 'index.html').write_bytes(initial)
    _git(root, 'add', '.')
    _git(root, 'commit', '-m', 'initial')
    _git(root, 'clone', '--bare', '.', site.PUBLISH_REPO_URL)
    _git(root, 'remote', 'add', 'origin', site.PUBLISH_REPO_URL)
    (root / 'unrelated').write_bytes(b'local only')
    _git(root, 'add', 'unrelated')
    pending = sync.queue_cta(RID, archive)
    remote = Path(site.PUBLISH_REPO_URL)

    def public(path):
        return subprocess.check_output(['git', 'show', 'main:' + (path or 'index.html')], cwd=remote)

    monkeypatch.setattr(delivery, '_public', lambda path: None if path else initial)
    monkeypatch.setattr(sync, 'time', Mock())
    assert not sync.drain() and pending.exists()
    assert _git(remote, 'rev-list', '--count', 'main') == b'2'
    assert _git(root, 'diff', '--cached', '--name-only') == b'unrelated'
    assert b'unrelated' not in _git(remote, 'ls-tree', '-r', '--name-only', 'main')
    monkeypatch.setattr(delivery, '_public', public)
    assert sync.drain() and not pending.exists()
    assert _git(remote, 'rev-list', '--count', 'main') == b'2'
    assert public('').count(RID.encode()) == 1 and b'old.html' in public('')
    assert public('cta/' + RID + '.html') == HTML.encode()
    job, files = sync._prepare('cta', RID + '.html', json.loads(archive.read_text(encoding='utf-8'))['record'])
    with pytest.raises(FileExistsError):
        delivery.publish(job, {job['href']: b'different'})
    _git(root, 'remote', 'set-url', '--push', 'origin', str(tmp_path / 'another'))
    with pytest.raises(ValueError):
        delivery.publish(job, files)


@pytest.mark.skipif(not shutil.which('git'), reason='local git executable required')
def test_stock_and_macro_new_saves_preserve_prior_and_avoid_backfill(archive, tmp_path, monkeypatch):
    for role in ('AUTHOR', 'COMMITTER'):
        monkeypatch.setenv('GIT_' + role + '_NAME', 'Test')
        monkeypatch.setenv('GIT_' + role + '_EMAIL', 'test@example.invalid')
    root = site.DEFAULT_PUBLISH_REPO
    root.mkdir()
    _git(root, 'init', '-b', 'main')
    (root / 'index.html').write_bytes(site.build_index(root).encode())
    _git(root, 'add', 'index.html')
    _git(root, 'commit', '-m', 'initial')
    _git(root, 'clone', '--bare', '.', site.PUBLISH_REPO_URL)
    _git(root, 'remote', 'add', 'origin', site.PUBLISH_REPO_URL)
    monkeypatch.setattr(sync, 'threading', Mock())
    monkeypatch.setattr(delivery, '_public', lambda path: (root / (path or 'index.html')).read_bytes())
    monkeypatch.setattr(sync, 'time', Mock())
    (site.SOURCES['ai'] / 'OLD_20251005_010000.html').write_bytes(HTML.encode())
    rid = library.save_report_html('6531.TW', HTML, json_data={'ticker': '6531.TW'})
    assert sync.drain()
    assert (root / 'ai' / (rid + '.html')).read_bytes() == HTML.encode()
    assert not list((root / 'ai').glob('*.json')) and not list((root / 'ai').glob('OLD*'))
    for stamp in ('130000', '125900'):
        page = site.SOURCES['macro'] / f'2026-12-23_{stamp}.html'
        page.write_bytes(HTML.replace('正式報告', stamp).encode())
        sync.after_save('macro', page)
        assert sync.drain()
    assert b'130000' in (root / 'macro/latest.html').read_bytes()
    assert (root / 'index.html').read_bytes().count(b'class="card"') == 3
    assert _git(root, 'rev-parse', 'HEAD') == _git(Path(site.PUBLISH_REPO_URL), 'rev-parse', 'main')
    assert _git(root, 'status', '--porcelain') == b''
