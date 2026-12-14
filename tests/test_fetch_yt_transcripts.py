"""YT 字幕抓取 (tools/fetch_yt_transcripts.py) 的離線回歸測試。

完全不連網：yt-dlp 由 FakeYtDlp 取代，資料夾用 tmp_path。
"""
import json
import subprocess
import sys
from datetime import date, timedelta

import pytest

from tools import extract_yt_sector_tags as stage2
from tools import fetch_yt_transcripts as fetcher


SHOW = 'demo'
TODAY = date(2026, 12, 14)
# 2026-12-13、12-14 scanner.log 裡實際出現的錯誤樣子
BOT_CHECK = ('ERROR: [youtube] {vid}: Sign in to confirm you’re not a bot. '
             'Use --cookies-from-browser or --cookies for the authentication.')
RATE_LIMITED = ("WARNING: Unable to download video subtitles for 'zh-Hant': "
                'HTTP Error 429: Too Many Requests')


def _done(returncode=0, stdout='', stderr=''):
    return subprocess.CompletedProcess(['yt-dlp'], returncode, stdout, stderr)


def _vtt(show_dir, vid, suffix='.zh-Hant', body='WEBVTT\n\n00:00.000 --> 00:01.000\n台積電\n'):
    path = show_dir / f'20261211_{vid}_標題{suffix}.vtt'
    path.write_text(body, encoding='utf-8')
    return path


def _entry(vid, duration=1800):
    return {'_type': 'url', 'ie_key': 'Youtube', 'id': vid, 'title': '標題', 'duration': duration}


# --- yt-dlp 對單一影片的各種反應 ---------------------------------------------

def writes(suffix='.zh-Hant'):
    def behaviour(show_dir, vid):
        _vtt(show_dir, vid, suffix)
        return _done(stdout='[info] Writing video subtitles to: ...')
    return behaviour


def bot_check(show_dir, vid):
    return _done(returncode=1, stderr=BOT_CHECK.format(vid=vid))


def rate_limited_leaving_only_simplified(show_dir, vid):
    """字幕 429：yt-dlp 只印 WARNING、exit 仍是 0，而且只留下 Stage 2 不讀的簡體檔。"""
    _vtt(show_dir, vid, '.zh-Hans')
    return _done(stderr=RATE_LIMITED)


def no_subtitles(show_dir, vid):
    return _done(stdout='[info] There are no subtitles for the requested languages')


def filtered(show_dir, vid):
    return _done(stdout='[download] 標題 does not pass filter (duration > 300), skipping ..')


class FakeYtDlp:
    """離線替身：清單回 entries；逐部影片依劇本回應，並記下被請求的 video id。"""

    def __init__(self, show_dir, entries, videos=None, default=None, listing=None):
        self.show_dir = show_dir
        self.entries = entries
        self.videos = videos or {}
        self.default = default
        self.listing = listing
        self.requested = []
        self.commands = []

    def __call__(self, args, timeout):
        self.commands.append(args)
        if '--flat-playlist' in args:
            return self.listing or _done(stdout=json.dumps({'entries': self.entries}))
        vid = args[-1].rsplit('v=', 1)[1]
        self.requested.append(vid)
        behaviour = self.videos.get(vid, self.default)
        assert behaviour is not None, f'測試沒預期會請求 {vid}'
        return behaviour(self.show_dir, vid)


@pytest.fixture
def show_dir(tmp_path, monkeypatch):
    monkeypatch.setattr(fetcher, 'OUT_ROOT', tmp_path)
    monkeypatch.setattr(fetcher, 'SHOWS', {
        SHOW: {'name': '示範節目', 'url': 'https://www.youtube.com/playlist?list=demo'},
    })
    monkeypatch.setattr(fetcher, '_today', lambda: TODAY)
    path = tmp_path / SHOW
    path.mkdir()
    return path


def _install(monkeypatch, fake):
    monkeypatch.setattr(fetcher, '_run_yt_dlp', fake)
    return fake


def _state(show_dir):
    return json.loads((show_dir / fetcher.STATE_FILE).read_text(encoding='utf-8'))


def _write_state(show_dir, pending=None, gave_up=None):
    (show_dir / fetcher.STATE_FILE).write_text(
        json.dumps({'pending': pending or {}, 'gave_up': gave_up or {}}), encoding='utf-8')


def _run_main(monkeypatch, *argv):
    monkeypatch.setattr(sys, 'argv', ['fetch_yt_transcripts.py', *argv])
    with pytest.raises(SystemExit) as exc:
        fetcher.main()
    return exc.value.code


# --- 原始故障：已有字幕的影片每晚被重抓 ---------------------------------------

NEWEST_3 = ['YXv-_SJmJCU', 'hApwL2N8_GU', '6pZS3idKA2Y']


def test_videos_that_already_have_subtitles_are_not_requested_again(show_dir, monkeypatch):
    """2026-12-13、12-14 Scanner exit=1 的原因。

    最新 3 部早就有字幕，舊版仍每晚逐部重抓；YouTube 對其中幾部回
    「Sign in to confirm you're not a bot」，yt-dlp exit 1，整個 stage 失敗。
    現在有字幕的影片完全不發請求，YouTube 擋不擋都不影響結果。
    """
    for vid in NEWEST_3:
        _vtt(show_dir, vid)
    fake = _install(monkeypatch, FakeYtDlp(
        show_dir, [_entry(v) for v in NEWEST_3], default=bot_check))

    result = fetcher.fetch_show(SHOW, playlist_end=3)

    assert fake.requested == []
    assert result.error is None
    assert (result.already, result.new_videos, result.missing) == (3, 0, [])
    assert _state(show_dir) == {'pending': {}, 'gave_up': {}}


def test_main_exits_zero_when_every_video_already_has_subtitles(show_dir, monkeypatch):
    for vid in NEWEST_3:
        _vtt(show_dir, vid)
    _install(monkeypatch, FakeYtDlp(show_dir, [_entry(v) for v in NEWEST_3], default=bot_check))

    assert _run_main(monkeypatch, '--end', '3') == 0


def test_main_exits_nonzero_when_a_new_video_cannot_be_fetched(show_dir, monkeypatch, capsys):
    _install(monkeypatch, FakeYtDlp(show_dir, [_entry('NEWvideo001')], default=bot_check))

    assert _run_main(monkeypatch, '--end', '3') == 1
    err = capsys.readouterr().err
    assert '[MISSING] NEWvideo001' in err
    assert 'Sign in to confirm' in err


# --- 什麼叫「已有可用字幕」--------------------------------------------------

def test_video_with_only_simplified_subtitle_is_fetched(show_dir, monkeypatch):
    """Stage 2 完全跳過 .zh-Hans 檔，所以只有簡體字幕等於沒有。"""
    _vtt(show_dir, 'ONLYhans001', '.zh-Hans')
    fake = _install(monkeypatch, FakeYtDlp(
        show_dir, [_entry('ONLYhans001')], {'ONLYhans001': writes('.zh-TW')}))

    result = fetcher.fetch_show(SHOW, playlist_end=3)

    assert fake.requested == ['ONLYhans001']
    assert (result.new_videos, result.error) == (1, None)


def test_empty_subtitle_file_does_not_count(show_dir):
    _vtt(show_dir, 'EMPTYfile01', body='')

    assert fetcher.has_usable_subtitle(show_dir, 'EMPTYfile01') is False


def test_usable_subtitle_rule_matches_what_stage2_reads(show_dir, tmp_path, monkeypatch):
    """抓取端認定有字幕的影片，Stage 2 一定要讀得到；兩邊規則不可各走各的。"""
    _vtt(show_dir, 'HANTvideo01', '.zh-Hant')
    _vtt(show_dir, 'TWvideo0001', '.zh-TW')
    _vtt(show_dir, 'HANSvideo01', '.zh-Hans')
    _vtt(show_dir, 'HANSvideo01', '.zh-Hans-zh-Hant')
    monkeypatch.setattr(stage2, 'VTT_ROOT', tmp_path)
    monkeypatch.setattr(stage2, 'OUT_ROOT', tmp_path / 'extracts')

    stage2_ids = {stage2.parse_vtt_filename(p)['video_id'] for p in stage2.list_pending(SHOW)}
    fetcher_ids = {vid for vid in ('HANTvideo01', 'TWvideo0001', 'HANSvideo01')
                   if fetcher.has_usable_subtitle(show_dir, vid)}

    assert fetcher_ids == stage2_ids == {'HANTvideo01', 'TWvideo0001'}


# --- 抓新影片 -----------------------------------------------------------------

def test_new_video_is_fetched_without_downloading_media(show_dir, monkeypatch):
    fake = _install(monkeypatch, FakeYtDlp(
        show_dir, [_entry('NEWvideo001')], {'NEWvideo001': writes()}))

    result = fetcher.fetch_show(SHOW, playlist_end=3)

    assert (result.new_videos, result.already, result.error) == (1, 0, None)
    assert _state(show_dir)['pending'] == {}
    listing, video = fake.commands
    assert listing[:3] == ['--flat-playlist', '--playlist-end', '3']
    assert '--skip-download' in video
    assert '--write-sub' in video and '--write-auto-sub' in video
    assert video[-1] == 'https://www.youtube.com/watch?v=NEWvideo001'
    assert str(show_dir) in video[video.index('-o') + 1]


def test_short_video_known_from_the_playlist_is_never_requested(show_dir, monkeypatch):
    fake = _install(monkeypatch, FakeYtDlp(show_dir, [_entry('SHORTvideo1', duration=120)]))

    result = fetcher.fetch_show(SHOW, playlist_end=3)

    assert fake.requested == []
    assert result.error is None
    assert _state(show_dir) == {'pending': {}, 'gave_up': {}}


def test_video_rejected_by_the_duration_filter_is_not_recorded(show_dir, monkeypatch):
    """清單沒給長度 (直播、首播) 的影片要真的問過才知道；沒過門檻不算缺，也不永久跳過。"""
    fake = _install(monkeypatch, FakeYtDlp(
        show_dir, [_entry('LIVEvideo01', duration=None)], {'LIVEvideo01': filtered}))

    result = fetcher.fetch_show(SHOW, playlist_end=3)

    assert fake.requested == ['LIVEvideo01']
    assert result.error is None
    assert _state(show_dir) == {'pending': {}, 'gave_up': {}}


# --- 抓不到：留清單、之後重試 ---------------------------------------------------

def test_blocked_video_fails_loud_and_is_recorded_as_pending(show_dir, monkeypatch):
    _install(monkeypatch, FakeYtDlp(show_dir, [_entry('BLOCKEDvid1')], default=bot_check))

    result = fetcher.fetch_show(SHOW, playlist_end=3)

    assert result.missing == ['BLOCKEDvid1']
    assert 'BLOCKEDvid1' in result.error
    entry = _state(show_dir)['pending']['BLOCKEDvid1']
    assert entry['first_seen'] == '2026-12-14'
    assert entry['attempts'] == 1
    assert 'Sign in to confirm' in entry['last_result']


def test_rate_limited_subtitles_are_missing_not_ok(show_dir, monkeypatch):
    """舊版把這種情況當成功：yt-dlp exit 0，但可用的字幕其實沒抓到。"""
    _install(monkeypatch, FakeYtDlp(
        show_dir, [_entry('RATElimit01')], default=rate_limited_leaving_only_simplified))

    result = fetcher.fetch_show(SHOW, playlist_end=3)

    assert result.missing == ['RATElimit01']
    assert result.error is not None
    assert '429' in _state(show_dir)['pending']['RATElimit01']['last_result']


def test_video_without_subtitles_yet_is_retried_later_without_failing(show_dir, monkeypatch):
    _install(monkeypatch, FakeYtDlp(show_dir, [_entry('NOsubsYet01')], default=no_subtitles))

    result = fetcher.fetch_show(SHOW, playlist_end=3)

    assert result.error is None
    assert result.no_subtitles == ['NOsubsYet01']
    assert 'NOsubsYet01' in _state(show_dir)['pending']


def test_pending_video_is_retried_after_it_leaves_the_newest_n(show_dir, monkeypatch):
    """--end 3 只看最新 3 部；漏掉的影片隔天就被新影片擠出去，沒有清單就永遠補不回來。"""
    for vid in NEWEST_3:
        _vtt(show_dir, vid)
    _write_state(show_dir, pending={
        'OLDmissing1': {'title': '舊影片', 'first_seen': '2026-12-12', 'attempts': 2},
    })
    fake = _install(monkeypatch, FakeYtDlp(
        show_dir, [_entry(v) for v in NEWEST_3], {'OLDmissing1': writes()}))

    result = fetcher.fetch_show(SHOW, playlist_end=3)

    assert fake.requested == ['OLDmissing1']
    assert (result.new_videos, result.error) == (1, None)
    assert _state(show_dir)['pending'] == {}


def test_pending_video_is_given_up_after_max_days(show_dir, monkeypatch):
    first_seen = (TODAY - timedelta(days=fetcher.PENDING_MAX_DAYS)).isoformat()
    _write_state(show_dir, pending={
        'DEADvideo01': {'title': '下架', 'first_seen': first_seen, 'attempts': 7},
    })
    fake = _install(monkeypatch, FakeYtDlp(show_dir, [_entry('DEADvideo01')], default=bot_check))

    last_try = fetcher.fetch_show(SHOW, playlist_end=3)

    assert last_try.missing == ['DEADvideo01']        # 放棄的那一晚仍然要報失敗
    state = _state(show_dir)
    assert state['pending'] == {}
    assert state['gave_up']['DEADvideo01']['attempts'] == 8

    next_night = fetcher.fetch_show(SHOW, playlist_end=3)

    assert fake.requested == ['DEADvideo01']          # 第二晚沒有再請求
    assert next_night.error is None


def test_video_listed_twice_is_requested_once(show_dir, monkeypatch):
    fake = _install(monkeypatch, FakeYtDlp(
        show_dir, [_entry('BLOCKEDvid1'), _entry('BLOCKEDvid1')], default=bot_check))

    result = fetcher.fetch_show(SHOW, playlist_end=3)

    assert fake.requested == ['BLOCKEDvid1']
    assert result.missing == ['BLOCKEDvid1']


def test_stops_requesting_after_consecutive_failures(show_dir, monkeypatch):
    """被 YouTube 整個擋住時不要繼續送請求；沒試到的影片照樣列入待補並報失敗。"""
    ids = [f'BLOCKED{i:04d}' for i in range(5)]
    fake = _install(monkeypatch, FakeYtDlp(show_dir, [_entry(v) for v in ids], default=bot_check))

    result = fetcher.fetch_show(SHOW, playlist_end=5)

    assert fake.requested == ids[:fetcher.MAX_FAILURES_IN_A_ROW]
    assert result.missing == ids
    pending = _state(show_dir)['pending']
    assert sorted(pending) == ids
    assert [pending[v]['attempts'] for v in ids] == [1, 1, 1, 0, 0]


# --- 清單與狀態檔本身出問題 -----------------------------------------------------

def test_playlist_listing_failure_fails_loud(show_dir, monkeypatch):
    fake = _install(monkeypatch, FakeYtDlp(show_dir, [], listing=_done(
        returncode=1, stderr='ERROR: [youtube:tab] demo: Unable to download API page')))

    result = fetcher.fetch_show(SHOW, playlist_end=3)

    assert fake.requested == []
    assert 'playlist listing failed' in result.error
    assert 'Unable to download API page' in result.error


def test_empty_playlist_fails_loud(show_dir, monkeypatch):
    _install(monkeypatch, FakeYtDlp(show_dir, []))

    assert 'playlist returned no videos' in fetcher.fetch_show(SHOW, playlist_end=3).error


def test_unreadable_state_file_is_kept_and_reported(show_dir, monkeypatch):
    for vid in NEWEST_3:
        _vtt(show_dir, vid)
    (show_dir / fetcher.STATE_FILE).write_text('{ not json', encoding='utf-8')
    _install(monkeypatch, FakeYtDlp(show_dir, [_entry(v) for v in NEWEST_3]))

    result = fetcher.fetch_show(SHOW, playlist_end=3)

    assert 'unreadable' in result.error
    assert (show_dir / (fetcher.STATE_FILE + '.bad')).read_text(encoding='utf-8') == '{ not json'
    assert _state(show_dir) == {'pending': {}, 'gave_up': {}}
