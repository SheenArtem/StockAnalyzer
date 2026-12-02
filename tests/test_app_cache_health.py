"""The portfolio landing page should only scan the cache when diagnostics are opened."""
from pathlib import Path
from shutil import copyfile

from streamlit.testing.v1 import AppTest

import portfolio_store


def test_cache_health_scan_is_on_demand(tmp_path, monkeypatch, local_web_client):
    app_file = tmp_path / 'app.py'
    copyfile(Path(__file__).resolve().parents[1] / 'app.py', app_file)
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setattr(portfolio_store, 'MANUAL_TRADES_DIR', tmp_path / 'trades')
    cache_root = tmp_path / 'data_cache'
    live_dir = cache_root / 'fundamental_cache'
    live_dir.mkdir(parents=True)
    (live_dir / 'revenue_2330.parquet').touch()

    scans = []
    rglob = Path.rglob

    def track_scan(path, pattern, **kwargs):
        if path == cache_root:
            scans.append(pattern)
        return rglob(path, pattern, **kwargs)

    monkeypatch.setattr(Path, 'rglob', track_scan)
    app = AppTest.from_file(str(app_file)).run()
    assert not app.exception
    assert not scans
    app.run()
    assert not app.exception
    assert not scans

    app.button(key='cache_health_btn').click().run()
    assert not app.exception
    assert scans
    assert 'live: 1 parquets / 1 stocks' in [c.value for c in app.caption]
    assert any('data_cache 總大小' in c.value for c in app.caption)
