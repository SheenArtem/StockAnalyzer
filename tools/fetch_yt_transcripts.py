"""
E1 Stage 1: 抓 3 財經節目 YouTube 自動字幕 (VTT)

3 節目 playlist:
- 錢線百分百 (非凡電視 USTV)     每日 Mon-Fri
- 理財達人秀 (東森 EBCmoneyshow)  每日
- 鈔錢部署 (華視 + 盧燕俐)        Tue/Thu 20:00

輸出: data_cache/yt_transcripts/<show_key>/<YYYYMMDD>_<id>_<title>.zh-TW.vtt
排程: 已整合進 run_scanner.bat 前段 (TUE-SAT 00:00); run_yt_sync.bat 保留供手動重跑

CLI:
    python tools/fetch_yt_transcripts.py                 # 每個節目看 playlist 最新 5 部
    python tools/fetch_yt_transcripts.py --end 30        # 看最新 30 部 (backfill)
    python tools/fetch_yt_transcripts.py --show money100 # 只抓特定節目

實作注意:
- 不重抓：先用 --flat-playlist 列出最新 N 部，磁碟上已有可用字幕的影片完全不發請求。
  (2026-12-14 改。原本靠 --download-archive，但 --skip-download 時 yt-dlp 不會寫 archive，
  等於每晚重抓最新 N 部；其中任何一部被 YouTube 擋下，整個 stage 就 exit=1。)
- 缺的影片逐部抓。有沒有抓到以「磁碟上有沒有可用字幕」為準，不看 yt-dlp exit code
  (字幕 HTTP 429 只是 WARNING，exit 仍是 0)。
- 抓不到的影片記在 <show_key>/fetch_state.json 的 pending，之後每晚重試 (離開最新 N 部
  也照試)；超過 PENDING_MAX_DAYS 天移到 gave_up 不再試。要再試就把該筆從 gave_up 刪掉。
- 自動字幕 (--write-auto-sub) 品質優於人工字幕（這些節目很少有人工字幕）
- yt-dlp 印的 "Did not get any data blocks" 是 live stream 尾段警告，**非錯誤**
- VTT 保留時間碼（LLM 可自行過濾，不必預清洗）
"""
from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO))

from tools.extract_yt_sector_tags import parse_vtt_filename  # noqa: E402

OUT_ROOT = REPO / "data_cache" / "yt_transcripts"

SHOWS = {
    "money100": {
        "name": "錢線百分百",
        "url": "https://www.youtube.com/playlist?list=PLlAWMYbuVkC_x_Hfk6vuA8FhWicFgzCN6",
        "source": "USTV 非凡電視",
        "schedule": "Mon-Fri 21:00 (YT 完整版 22:30/23:00/23:30)",
    },
    "money_deploy": {
        "name": "鈔錢部署",
        "url": "https://www.youtube.com/playlist?list=PLR2vWjaKlfQSpDclqTigQyBrJ6QCCWuV6",
        "source": "華視 + 盧燕俐",
        "schedule": "Tue/Thu 20:00-21:00",
    },
    # 曾嘗試但使用者 2026-04-24 要求 revert 的節目 (不加入 SHOWS):
    # - moneyshow 理財達人秀 (東森): YT 完全無字幕
    # - non_fan_stock 非凡股市現場
    # - guo_zherong 郭哲榮分析師
    # - non_fan_news 非凡財經新聞
}

SUB_LANGS = "zh-TW,zh-Hant,zh-Hans,zh,zh.*"  # 台版/繁體/簡體/自動翻譯通吃
MIN_DURATION_SEC = 300       # 排除 Shorts / 預告 (<5 min)
STATE_FILE = "fetch_state.json"
PENDING_MAX_DAYS = 7         # 待補影片最多重試幾天，之後移到 gave_up
MAX_FAILURES_IN_A_ROW = 3    # 連續這麼多部失敗就停手：被 YouTube 擋的時候不要繼續送請求
VIDEO_ID_RE = re.compile(r"[0-9A-Za-z_-]{11}")


@dataclass
class FetchResult:
    show_key: str
    new_videos: int = 0
    already: int = 0                                        # 本來就有可用字幕、沒發請求
    missing: list[str] = field(default_factory=list)        # 抓取失敗 (已記入 pending)
    no_subtitles: list[str] = field(default_factory=list)   # YouTube 還沒有字幕 (已記入 pending)
    error: str | None = None


def _today() -> date:
    return datetime.now().date()


def _run_yt_dlp(args: list[str], timeout: int) -> subprocess.CompletedProcess:
    # 設 env PYTHONIOENCODING=utf-8 避免 CP950 encode error in Windows cmd
    env = os.environ.copy()
    env["PYTHONIOENCODING"] = "utf-8"
    return subprocess.run(
        ["yt-dlp", *args], capture_output=True, text=True, timeout=timeout,
        encoding="utf-8", errors="replace", env=env,
    )


def _first_problem(stderr: str) -> str:
    """yt-dlp stderr 的第一行 ERROR；沒有就取第一行字幕下載 WARNING。"""
    lines = stderr.splitlines()
    for marker in ("ERROR:", "Unable to download video subtitles"):
        for line in lines:
            if marker in line:
                return line.strip()[:300]
    return ""


def has_usable_subtitle(out_dir: Path, video_id: str) -> bool:
    """磁碟上有沒有這部影片「Stage 2 用得到」的字幕。

    規則要跟 extract_yt_sector_tags.list_pending 一致：它完全跳過 .zh-Hans 檔，
    所以只有簡體字幕的影片仍算缺。另外要求內容以 WEBVTT 開頭，空檔不算。
    """
    for vtt in out_dir.glob("*.vtt"):
        if ".zh-Hans" in vtt.name or parse_vtt_filename(vtt)["video_id"] != video_id:
            continue
        with vtt.open("rb") as f:
            if f.read(9).lstrip(b"\xef\xbb\xbf").startswith(b"WEBVTT"):
                return True
    return False


def list_playlist(url: str, playlist_end: int) -> list[dict]:
    """列出 playlist 最新 N 部 (新 → 舊)。--flat-playlist 只讀 playlist 頁，不逐部影片請求。"""
    result = _run_yt_dlp(
        ["--flat-playlist", "--playlist-end", str(playlist_end), "--dump-single-json", url],
        timeout=300,
    )
    if result.returncode != 0:
        raise RuntimeError(f"yt-dlp exit {result.returncode}: {_first_problem(result.stderr)}")
    data = json.loads(result.stdout)
    entries = [e for e in (data.get("entries") if isinstance(data, dict) else None) or []
               if e and VIDEO_ID_RE.fullmatch(e.get("id") or "")]
    if not entries:
        raise RuntimeError("playlist returned no videos")
    return entries


def fetch_video(video_id: str, out_dir: Path) -> tuple[str, str]:
    """抓一部影片的字幕，回傳 (結果, 說明)。

    結果: fetched / filtered (沒過長度門檻) / no-subtitles (YouTube 還沒有字幕) / failed
    """
    try:
        result = _run_yt_dlp([
            "--skip-download",
            "--write-sub",           # manual subtitles 優先
            "--write-auto-sub",      # fallback auto-generated
            "--sub-lang", SUB_LANGS,
            "--ignore-errors",       # 單一語言的字幕失敗不要中斷其他語言
            "--match-filter", f"duration > {MIN_DURATION_SEC}",
            "-o", f"{out_dir}/%(upload_date)s_%(id)s_%(title).60B.%(ext)s",
            f"https://www.youtube.com/watch?v={video_id}",
        ], timeout=300)
    except subprocess.TimeoutExpired:
        return "failed", "yt-dlp timeout (>5min)"

    if has_usable_subtitle(out_dir, video_id):
        return "fetched", ""
    if "does not pass filter" in result.stdout:
        return "filtered", f"duration <= {MIN_DURATION_SEC}s or unknown"
    if "There are no subtitles for the requested languages" in result.stdout:
        return "no-subtitles", "YouTube has no Chinese subtitles yet"

    err_lines = [l for l in result.stderr.splitlines()
                 if "data blocks" not in l and "fragment not found" not in l]
    if err_lines:
        sys.stderr.write("    stderr (filtered):\n" + "".join(f"      {l}\n" for l in err_lines[:10]))
    return "failed", (_first_problem(result.stderr)
                      or f"yt-dlp exit {result.returncode}, no usable subtitle written")


def _load_state(path: Path) -> dict:
    if not path.exists():
        return {"pending": {}, "gave_up": {}}
    data = json.loads(path.read_text(encoding="utf-8"))
    return {"pending": dict(data["pending"]), "gave_up": dict(data["gave_up"])}


def _save_state(path: Path, state: dict) -> None:
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(state, ensure_ascii=False, indent=2) + "\n",
                   encoding="utf-8", newline="\n")
    os.replace(tmp, path)  # 原子替換：中途被中斷也不會留下半個檔


def fetch_show(show_key: str, playlist_end: int = 10, verbose: bool = True) -> FetchResult:
    if show_key not in SHOWS:
        return FetchResult(show_key, error=f"unknown show: {show_key}")

    show = SHOWS[show_key]
    out_dir = OUT_ROOT / show_key
    out_dir.mkdir(parents=True, exist_ok=True)
    log = sys.stderr.write if verbose else (lambda _s: None)
    log(f"\n=== {show_key} ({show['name']}) ===\n")
    log(f"  url: {show['url']}\n")
    log(f"  playlist_end: {playlist_end}\n")

    result = FetchResult(show_key)
    problems: list[str] = []

    state_path = out_dir / STATE_FILE
    try:
        state = _load_state(state_path)
    except (OSError, ValueError, KeyError, TypeError) as e:
        # 待補清單讀不懂：改名留證、從空清單繼續 (新影片照抓)，但這一輪要報失敗讓人看見
        bad = state_path.with_name(state_path.name + ".bad")
        os.replace(state_path, bad)
        problems.append(f"{STATE_FILE} unreadable, kept as {bad.name}: {e!r}")
        state = {"pending": {}, "gave_up": {}}
    pending, gave_up = state["pending"], state["gave_up"]

    try:
        entries = list_playlist(show["url"], playlist_end)
    except FileNotFoundError:
        problems.append("yt-dlp not installed (pip install yt-dlp)")
    except subprocess.TimeoutExpired:
        problems.append("playlist listing timeout (>5min)")
    except (RuntimeError, ValueError) as e:
        problems.append(f"playlist listing failed: {e}")
    else:
        titles = {e["id"]: e.get("title") or "" for e in entries}
        today = _today()
        # 最新 N 部 (清單上已知 <= 5 分鐘的預告 / Shorts 不發請求)，再加上已離開最新 N 部的待補影片
        newest = [e["id"] for e in entries
                  if not (isinstance(e.get("duration"), (int, float))
                          and e["duration"] <= MIN_DURATION_SEC)]
        queue = list(dict.fromkeys(newest + list(pending)))  # 去重複，保留順序
        failures_in_a_row = 0
        try:
            for vid in queue:
                if vid in gave_up:
                    continue
                if has_usable_subtitle(out_dir, vid):
                    pending.pop(vid, None)
                    result.already += 1
                    log(f"  [HAVE] {vid} already has subtitles, no request\n")
                    continue

                entry = pending.setdefault(vid, {
                    "title": titles.get(vid, ""),
                    "first_seen": today.isoformat(),
                    "attempts": 0,
                })
                if failures_in_a_row >= MAX_FAILURES_IN_A_ROW:
                    entry["last_result"] = "not attempted: earlier videos kept failing in this run"
                    result.missing.append(vid)
                    log(f"  [MISSING] {vid} {entry['last_result']}\n")
                    continue

                outcome, detail = fetch_video(vid, out_dir)
                entry["attempts"] += 1
                entry["last_result"] = f"{outcome}: {detail}"
                if outcome == "fetched":
                    del pending[vid]
                    result.new_videos += 1
                    failures_in_a_row = 0
                    log(f"  [OK] {vid} subtitles written\n")
                    continue
                if outcome == "filtered":
                    # 不記錄：長度未知的直播 / 首播之後可能會過門檻，仍在最新 N 部時下一輪再看
                    del pending[vid]
                    failures_in_a_row = 0
                    log(f"  [FILTERED] {vid} {detail}\n")
                    continue

                # no-subtitles / failed：留在 pending 之後每晚重試，太久就放棄
                if outcome == "failed":
                    result.missing.append(vid)
                    failures_in_a_row += 1
                    tag = "MISSING"
                else:
                    result.no_subtitles.append(vid)
                    failures_in_a_row = 0
                    tag = "NO-SUBS"
                if today - date.fromisoformat(entry["first_seen"]) >= timedelta(days=PENDING_MAX_DAYS):
                    gave_up[vid] = pending.pop(vid)
                    tag = "GAVE-UP"
                log(f"  [{tag}] {vid} first_seen={entry['first_seen']} "
                    f"attempts={entry['attempts']} {detail}\n")
        finally:
            _save_state(state_path, state)

        if result.missing:
            problems.append(f"{len(result.missing)} video(s) missing: {', '.join(result.missing)}")

    result.error = "; ".join(problems) or None
    return result


def list_downloaded(show_key: str | None = None) -> list[dict]:
    """列出已下載的 VTT 檔（給下游 Stage 2 extract 使用）。"""
    shows = [show_key] if show_key else list(SHOWS.keys())
    # Backwards compat: also include deprecated moneyshow dir if exists
    shows = list(dict.fromkeys(shows + (['moneyshow'] if (OUT_ROOT / 'moneyshow').exists() else [])))
    results = []
    for sk in shows:
        show_dir = OUT_ROOT / sk
        if not show_dir.exists():
            continue
        for vtt in sorted(show_dir.glob("*.vtt")):
            # Filename format: YYYYMMDD_videoid_title.zh-TW.vtt (or zh-Hant.vtt)
            # Use video id from filename as unique key
            stem = vtt.stem.rsplit(".", 1)[0]  # strip zh-TW / zh-Hant lang suffix
            parts = stem.split("_", 2)
            if len(parts) < 3:
                continue
            date_str, video_id, title = parts[0], parts[1], parts[2]
            results.append({
                "show_key": sk,
                "show_name": SHOWS[sk]["name"],
                "date": date_str,
                "video_id": video_id,
                "title": title,
                "vtt_path": str(vtt),
                "size_kb": vtt.stat().st_size // 1024,
            })
    return results


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--end", type=int, default=5, help="抓 playlist 最新 N 部 (default 5)")
    ap.add_argument("--show", type=str, default=None, choices=list(SHOWS.keys()),
                    help="只抓特定節目 (default 全抓)")
    ap.add_argument("--list", action="store_true", help="只列出已下載檔案，不抓新的")
    args = ap.parse_args()

    if args.list:
        items = list_downloaded(args.show)
        print(json.dumps(items, ensure_ascii=False, indent=2))
        return

    targets = [args.show] if args.show else list(SHOWS.keys())
    summary = []
    for show_key in targets:
        r = fetch_show(show_key, playlist_end=args.end)
        summary.append(r)

    sys.stderr.write("\n\n== Summary ==\n")
    for r in summary:
        status = "OK" if r.error is None else f"ERR: {r.error}"
        sys.stderr.write(
            f"  {r.show_key:<15s} new={r.new_videos:<3d} already={r.already:<3d} "
            f"missing={len(r.missing):<3d} no_subs={len(r.no_subtitles):<3d} [{status}]\n")

    fail_count = sum(1 for r in summary if r.error)
    sys.exit(0 if fail_count == 0 else 1)


if __name__ == "__main__":
    main()
