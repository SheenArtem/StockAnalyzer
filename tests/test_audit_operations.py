"""Regression cases for the scheduled jobs and the market dashboard, using offline inputs."""
import json
import os
from datetime import datetime
from pathlib import Path
import subprocess
import sys
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import pytest

import banner_risk_score
import macro_dashboard
import market_banner
from tools import archive_risk_score, sentiment_history, system2_daily_check


@pytest.mark.parametrize('legacy', [False, True], ids=['current-state', 'legacy-truncated-expiry'])
def test_system2_rearms_on_sixtieth_actual_session(tmp_path, monkeypatch, capsys, legacy):
    job = system2_daily_check
    sessions = pd.bdate_range('2025-01-06', periods=128).delete([74, 75, 76, 77, 78])
    trigger, day59, day60 = sessions[60], sessions[119], sessions[120]
    close = pd.Series(100., index=sessions)
    close.loc[[trigger, day59, day60]] = 89.
    pd.DataFrame({'date': sessions, 'close': close.to_numpy(), 'open': 100., 'min': 88.,
                  'max': 101., 'Trading_Volume': 100}).to_parquet(tmp_path / 'taiex.parquet')
    monkeypatch.setattr(job, 'TAIEX_PATH', tmp_path / 'taiex.parquet')
    monkeypatch.setattr(job, 'FEATURES_PATH', tmp_path / 'features.parquet')
    pd.DataFrame({'ma_dist_60': np.linspace(-.2, .1, 18), 'rv_20d': np.linspace(.1, .35, 18),
                  'class': ['A_small', 'B_medium', 'C_crash'] * 6}).to_parquet(job.FEATURES_PATH)
    monkeypatch.setattr(job, 'STATE_PATH', tmp_path / 'trigger.json')
    previous = {'trigger_date': str(trigger.date())}
    if legacy:
        previous['expires_after'] = previous['trigger_date']
    job.STATE_PATH.write_text(json.dumps(previous), encoding='utf-8')

    monkeypatch.setattr(sys, 'argv', ['system2_daily_check', '--as-of', str(day59.date())])
    assert job.main() == 0
    assert '1 sessions remaining' in capsys.readouterr().out
    assert json.loads(job.STATE_PATH.read_text(encoding='utf-8')) == previous

    monkeypatch.setattr(sys, 'argv', ['system2_daily_check', '--as-of', str(day60.date())])
    assert job.main() == 0
    assert '-5% trigger' in capsys.readouterr().out
    next_state = json.loads(job.STATE_PATH.read_text(encoding='utf-8'))
    assert next_state['trigger_date'] == str(day60.date())
    assert sum(next_state[k] for k in ('p_A_small', 'p_B_medium', 'p_C_crash')) == pytest.approx(1.)


@pytest.mark.parametrize(('local_time', 'nyse_open', 'next_open'), [
    ('2026-02-03 22:29', False, '2026-02-03 22:30'),
    ('2026-02-03 22:30', True, None),
    ('2026-02-04 04:59', True, None),
    ('2026-02-04 05:00', False, '2026-02-04 22:30'),
    ('2026-07-07 21:29', False, '2026-07-07 21:30'),
    ('2026-07-07 21:30', True, None),
    ('2026-07-08 03:59', True, None),
    ('2026-07-08 04:00', False, '2026-07-08 21:30'),
    ('2026-03-07 05:00', False, '2026-03-09 21:30'),
    ('2026-10-31 04:00', False, '2026-11-02 22:30'),
])
def test_us_banner_uses_the_new_york_session_including_dst_weekends(monkeypatch, local_time, nyse_open, next_open):
    now = datetime.fromisoformat(local_time)
    taipei = ZoneInfo('Asia/Taipei')
    epoch = now.replace(tzinfo=taipei).timestamp()
    monkeypatch.setattr(market_banner.time, 'time', lambda: epoch)
    assert market_banner._is_us_market_hours(now) == nyse_open
    assert market_banner._is_us_market_hours(now.replace(tzinfo=taipei)) == nyse_open
    expires = market_banner._compute_expiry('us_index', None, now)
    if nyse_open:
        assert expires == epoch + 300
    else:
        assert datetime.fromtimestamp(expires, taipei).replace(tzinfo=None) == datetime.fromisoformat(next_open)


def test_macro_compass_counts_both_mid_signals_and_names_the_actual_proxy():
    chip = {'group_a': {'flag': 'mid', 'reason': 'A', 'foreign_holding_chg_4w_pp': -2.},
            'group_b': {'flag': 'mid', 'reason': 'B', 'margin_ratio_z_252d': 1.2}}
    alone = macro_dashboard._compute_compass_verdict({}, chip, {}, {}, {})
    assert (alone['coverage'], alone['n_mid'], alone['level']) == (2, 2, 'blue')
    with_proxy = macro_dashboard._compute_compass_verdict({}, chip, {}, {}, {'buffett_rank_tw': 95.})
    assert (with_proxy['coverage'], with_proxy['n_mid'], with_proxy['level']) == (3, 3, 'yellow')
    assert any('加權指數' in s and '百分位' in s and '95' in s for s in with_proxy['top_signals'])
    assert all('巴菲特' not in s for s in with_proxy['top_signals'])


def test_sentiment_history_keys_by_source_session_and_keeps_undated_legacy_rows(tmp_path):
    path = tmp_path / 'observations.parquet'
    legacy_capture = pd.Timestamp('2024-09-21 10:30')
    pd.DataFrame({'date': [legacy_capture], 'reading': [9]}).to_parquet(path)
    sentiment_history.save_observations(path, [{'data_date': '2024-09-20', 'reading': 20}])
    sentiment_history.save_observations(path, [{'data_date': '2024-09-20', 'reading': 25},
                                              {'data_date': '2024-09-23', 'reading': 30}])
    rows = pd.read_parquet(path)
    undated = rows[rows['date'].isna()]
    assert undated['reading'].tolist() == [9]
    assert undated['data_date'].isna().all() and undated['captured_at'].iloc[0] == legacy_capture
    dated = rows.dropna(subset=['date'])
    assert dated['date'].tolist() == list(pd.to_datetime(['2024-09-20', '2024-09-23']))
    assert dated['reading'].tolist() == [25, 30]
    assert (dated['captured_at'] > dated['date']).all()
    before = path.read_bytes()
    with pytest.raises(ValueError):
        sentiment_history.save_observations(path, [{'data_date': None, 'reading': 99}])
    assert path.read_bytes() == before


def test_m1b_recaptures_keep_first_observability_and_each_actual_revision(tmp_path):
    path = tmp_path / 'm1b.parquet'
    source = '2024-09-20'
    original_capture = pd.Timestamp('2024-09-23 16:00')
    pd.DataFrame({'date': [pd.Timestamp(source)], 'data_date': [source],
                  'captured_at': [original_capture], 'ratio_pct': [8.]}).to_parquet(path)

    def save(ratio):
        sentiment_history.save_observations(path, [{'data_date': source, 'ratio_pct': ratio}],
                                            revision_field='ratio_pct')
        return pd.read_parquet(path).sort_values('captured_at').reset_index(drop=True)

    unchanged = save(8.)
    assert unchanged['captured_at'].tolist() == [original_capture]
    revised = save(9.)
    assert revised['ratio_pct'].tolist() == [8., 9.]
    assert revised['captured_at'].iloc[0] == original_capture < revised['captured_at'].iloc[1]
    unchanged_revision = save(9.)
    assert unchanged_revision['captured_at'].tolist() == revised['captured_at'].tolist()
    reverted = save(8.)
    assert reverted['ratio_pct'].tolist() == [8., 9., 8.]
    assert reverted['captured_at'].iloc[:2].tolist() == revised['captured_at'].tolist()


def _risk_inputs(tmp_path, monkeypatch):
    job = archive_risk_score
    for name in ('PCR', 'FGI', 'TAIEX', 'M1B', 'OUT'):
        monkeypatch.setattr(job, name, tmp_path / (name.lower() + '.parquet'))
    monkeypatch.setattr(banner_risk_score, 'PCR_HISTORY', job.PCR)
    monkeypatch.setattr(banner_risk_score, 'FGI_HISTORY', job.FGI)
    today = pd.Timestamp.now(tz='Asia/Taipei').tz_localize(None).normalize()
    dates = pd.bdate_range(end=today, periods=180, name='date')
    n = np.arange(len(dates))
    pd.DataFrame({'date': dates, 'close': 100. + n * .1 + np.sin(n / 5)}).to_parquet(job.TAIEX)
    pd.DataFrame({'score': 20. + .1*n}, index=dates).to_parquet(job.FGI)
    pd.DataFrame({'pc_ratio_volume': 1. + n/200, 'pc_ratio_oi': .7 + n/300}, index=dates).to_parquet(job.PCR)
    # Point-in-time dated calibration history, independent of any user's local data.
    history = {name: pd.Series(n / 500., index=dates) for name in ('rv10', 'rv30', 'm1b_ratio')}
    monkeypatch.setattr(banner_risk_score, 'get_panel_history', lambda: history)
    return job, dates


def test_risk_archive_respects_m1b_source_and_capture_dates(tmp_path, monkeypatch):
    job, ds = _risk_inputs(tmp_path, monkeypatch)
    pd.DataFrame({'date': [ds[-5], ds[-3], ds[-2]], 'data_date': [None, str(ds[-5].date()), str(ds[-1].date())],
                  'captured_at': [ds[-5], ds[-3], ds[-2]], 'ratio_pct': [999., 11., 22.]}).to_parquet(job.M1B)
    assert job.main() == 0
    rows = pd.read_parquet(job.OUT).set_index('date')
    assert pd.isna(rows.loc[ds[-4], 'm1b_ratio_value'])
    assert rows.loc[ds[-3], 'm1b_ratio_value'] == rows.loc[ds[-2], 'm1b_ratio_value'] == 11.
    assert rows.loc[ds[-1], 'm1b_ratio_value'] == 22.


def test_risk_archive_rejects_stale_m1b_and_keeps_the_newest_known_source(tmp_path, monkeypatch):
    job, ds = _risk_inputs(tmp_path, monkeypatch)
    sources = [ds[-40], ds[-3], ds[-3], ds[-40]]
    captures = [ds[-4], ds[-3], ds[-2], ds[-1]]
    pd.DataFrame({'date': sources, 'data_date': [d.date().isoformat() for d in sources],
                  'captured_at': captures, 'ratio_pct': [90., 8., 8.5, 99.]}).to_parquet(job.M1B)
    assert job.main() == 0
    rows = pd.read_parquet(job.OUT).set_index('date')
    assert pd.isna(rows.loc[ds[-4], 'm1b_ratio_value'])
    assert rows.loc[ds[-3], 'm1b_ratio_value'] == 8.
    assert rows.loc[ds[-2], 'm1b_ratio_value'] == rows.loc[ds[-1], 'm1b_ratio_value'] == 8.5


def test_risk_archive_can_read_capture_only_m1b_and_future_samples_cannot_change_a_past_score(tmp_path, monkeypatch):
    job, ds = _risk_inputs(tmp_path, monkeypatch)
    pd.DataFrame({'date': [ds[-6]], 'ratio_pct': [123.]}).to_parquet(job.M1B)
    cutoff = ds[-3]
    fgi = pd.read_parquet(job.FGI)
    pcr = pd.read_parquet(job.PCR)
    fgi.loc[:cutoff].to_parquet(job.FGI)
    pcr.loc[:cutoff].to_parquet(job.PCR)
    assert job.main() == 0
    first = pd.read_parquet(job.OUT).set_index('date').loc[cutoff]
    assert pd.isna(first['m1b_ratio_value'])
    fgi.to_parquet(job.FGI)
    pcr.to_parquet(job.PCR)
    assert job.main() == 0
    second = pd.read_parquet(job.OUT).set_index('date')
    assert second.index.max() == ds[-1]
    for col in ('composite', 'pcr_volume_rank', 'pcr_oi_rank', 'fgi_score_rank'):
        assert second.loc[cutoff, col] == pytest.approx(first[col])


@pytest.mark.skipif(os.name != 'nt', reason='Windows cmd.exe batch semantics')
def test_logged_batch_preserves_failure_after_later_success(tmp_path):
    root = Path(__file__).resolve().parents[1]
    log = tmp_path / 'stage log.txt'
    env = {**os.environ, 'SA_JOB_LOG': str(log),
           'AUDIT_HELPER': str(root / 'tools' / 'run_logged_stage.bat'),
           'PATH': str(Path(sys.executable).parent) + os.pathsep + os.environ['PATH']}
    (tmp_path / 'failing stage.py').write_text(
        "import sys\nprint('failed stderr', file=sys.stderr)\nraise SystemExit(23)\n", encoding='ascii')
    (tmp_path / 'successful.py').write_text("print('success stdout')\n", encoding='ascii')
    commands = [
        '@echo off', 'set "SA_JOB_EXIT=0"', 'set "SA_FAILED_STAGES="',
        'call "%AUDIT_HELPER%" "failing stage.py"', 'echo child-failed=%errorlevel%',
        'call "%AUDIT_HELPER%" successful.py', 'echo child-passed=%errorlevel%',
        'echo failed-stages=%SA_FAILED_STAGES%', 'exit /b %SA_JOB_EXIT%',
    ]
    driver = tmp_path / 'caller.bat'
    driver.write_bytes(('\r\n'.join(commands) + '\r\n').encode('ascii'))
    result = subprocess.run([os.environ['COMSPEC'], '/d', '/c', driver.name], cwd=tmp_path,
                            env=env, capture_output=True, timeout=15)
    assert result.returncode == 1
    out = result.stdout.decode('ascii')
    assert 'child-failed=23' in out and 'child-passed=0' in out
    assert 'failing stage.py' in next(line for line in out.splitlines() if line.startswith('failed-stages='))
    recorded = log.read_text(encoding='ascii')
    assert all(s in recorded for s in ('failed stderr', 'failing stage.py exited 23', 'success stdout'))
