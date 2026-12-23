"""publish_reports.py -- 把報告庫同步發佈到 sa-reports (GitHub Pages)。

把 data/ai_reports + data/macro_reports 的 *.html 複製到 sa-reports repo 的
ai/ 與 macro/ 子資料夾，另同步 CTA 目錄收錄的網頁與 PDF，重生封面頁後發佈。
報告在封面頁內開啟，返回列由封面頁提供，報告檔維持原樣。
認證走 git credential manager (使用者已快取的 GitHub 帳號)，不需要 token。

用法:
    python tools/publish_reports.py            # 同步 + commit + push
    python tools/publish_reports.py --dry-run   # 只複製 + 重生 index，不 commit/push
    python tools/publish_reports.py --repo D:/somewhere/sa-reports   # 覆寫發佈 repo 路徑

線上入口: https://sheenartem.github.io/sa-reports/
"""
from __future__ import annotations

import argparse
import html
import json
import re
import shutil
import subprocess
import sys
from datetime import datetime
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from report_library import load_report_index, present_report

DATA = REPO / "data"
CTA_DIR = REPO / "reports"

# 發佈目標 repo (sa-reports)。預設為 StockAnalyzer 的同層目錄。
DEFAULT_PUBLISH_REPO = REPO.parent / "sa-reports"
PUBLISH_REPO_URL = "https://github.com/SheenArtem/sa-reports.git"
PAGES_URL = "https://sheenartem.github.io/sa-reports/"

# 來源分類 -> sa-reports 子資料夾
SOURCES = {
    "ai": DATA / "ai_reports",      # 個股 AI 報告
    "macro": DATA / "macro_reports",  # 總經風向報告
}

# index 封面頁分類標題
CATEGORY_TITLES = {"ai": "個股 AI 報告", "macro": "總經 Macro Compass"}


def load_cta_index() -> list[dict]:
    """本機報告庫與公開網站共用的 CTA 清單。"""
    records = json.loads((CTA_DIR / "cta_index.json").read_text(encoding="utf-8"))
    for record in records:
        if not re.fullmatch(r"[\w-]+", record["report_id"]):
            raise ValueError(f"CTA 報告檔名無效：{record['report_id']!r}")
    return sorted(records, key=lambda r: (r["date"], r["time"]), reverse=True)


def public_cta_html(rid: str, source: bytes) -> bytes:
    """公開版排除整排本機查核簿連結，其他位元組維持不變。"""
    links = r'<a href="' + re.escape(rid) + r'_files/[\w-]+\.xlsx">[^<]*</a>'
    row = '<div class="web aside">隨附查核檔　(?:' + links + '　?)+</div>'
    return re.sub(row, '', source.decode('utf-8')).encode('utf-8')


def sync_cta_reports(publish_repo: Path) -> int:
    """只同步清單列出的報告，各有可直接閱讀的網頁與原始 PDF。"""
    files = [CTA_DIR / f"{r['report_id']}.{ext}"
             for r in load_cta_index() for ext in ("html", "pdf")]
    for source in files:
        if not source.is_file():
            raise FileNotFoundError(f"找不到 CTA 報告：{source}")
    dest = publish_repo / "cta"
    dest.mkdir(parents=True, exist_ok=True)
    for source in files:
        if source.suffix == ".html":
            (dest / source.name).write_bytes(public_cta_html(source.stem, source.read_bytes()))
        else:
            shutil.copy2(source, dest / source.name)
    return len(files)


# ---------------------------------------------------------------------------
# index.html 產生
# ---------------------------------------------------------------------------
def _parse_ai(fn: str) -> tuple[str, str, str]:
    """TICKER_YYYYMMDD_HHMMSS.html -> (title, date, time)。"""
    m = re.match(r"(.+?)_(\d{8})_(\d{6})(?:_\d+)?\.html$", fn)
    if not m:
        return fn[:-5], "", ""
    tk, d, t = m.groups()
    return tk, f"{d[:4]}-{d[4:6]}-{d[6:8]}", f"{t[:2]}:{t[2:4]}"


def _parse_macro(fn: str) -> tuple[str, str, str]:
    """YYYY-MM-DD_HHMMSS.html / latest.html -> (title, date, time)。"""
    if fn == "latest.html":
        return "最新", "", "latest"
    m = re.match(r"(\d{4}-\d{2}-\d{2})_(\d{6})\.html$", fn)
    if not m:
        return fn[:-5], "", ""
    d, t = m.groups()
    return "Macro Compass", d, f"{t[:2]}:{t[2:4]}"


_PARSERS = {"ai": _parse_ai, "macro": _parse_macro}


def _card(href: str, title: str, sub: str) -> str:
    return (f'<a class="card" href="{html.escape(href)}">'
            f'<div class="t">{html.escape(title)}</div>'
            f'<div class="s">{html.escape(sub)}</div></a>')


def _source_pages(category, directory):
    if category == 'ai':
        return [(directory / r['filename'], r) for r in load_report_index(directory, strict=True)
                if r['format'] == 'html']
    return [(path, None) for path in directory.glob('*.html')]


# 封面頁內開啟報告的檢視框。CTA 自動同步會比對報告雜湊，返回列不可寫進報告檔。
VIEWER_CSS = """
#viewer{position:fixed;inset:0;display:flex;flex-direction:column;background:#0e1116}
#viewer[hidden]{display:none}
#viewer .bar{display:flex;align-items:center;gap:14px;padding:8px 16px;border-bottom:1px solid #21262d;font-size:14px}
#viewer span{flex:1;min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;color:#8b949e}
#viewer a{color:#8b949e;white-space:nowrap;text-decoration:none}
#viewer .back{background:#1f6feb;color:#fff;font-weight:600;padding:5px 12px;border-radius:6px}
#viewer iframe{flex:1;width:100%;border:0;background:#fff}
html:has(#viewer:not([hidden])){overflow:hidden}
body:has(#viewer:not([hidden]))>:not(#viewer){visibility:hidden}
"""
VIEWER_HTML = """<div id="viewer" hidden><div class="bar"><a class="back" href="#home">← 回總覽</a><span></span><a class="pdf" target="_blank">PDF</a><a class="raw" target="_blank">單獨開啟</a></div></div>
<script>
(() => {
  const viewer = document.getElementById('viewer'), label = viewer.querySelector('span');
  const pdf = viewer.querySelector('.pdf'), raw = viewer.querySelector('.raw');
  const root = new URL('.', location.href).href, homeTitle = document.title;
  const reports = new Map();
  // 原始檔的卡片網址不變，只在瀏覽器內改成 #路徑，開新分頁或複製連結也會有返回列。
  for (const card of document.querySelectorAll('a.card, a.latest')) {
    const path = card.getAttribute('href');
    const name = card.querySelector('.t')?.textContent ?? card.textContent;
    const when = card.querySelector('.s')?.textContent.split(' · ')[0] ?? '';
    card.href = '#' + path;
    reports.set(card.hash, {path, name: `${name}　${when}`.trim()});
  }
  function show() {
    viewer.querySelector('iframe')?.remove();
    const report = reports.get(location.hash);  // 只開封面頁列出的報告
    viewer.hidden = !report;
    document.title = report ? report.name : homeTitle;
    if (!report) return;
    label.textContent = report.name;
    raw.href = report.path;
    pdf.hidden = !report.path.startsWith('cta/');  // 只有 CTA 附同名 PDF
    pdf.href = report.path.replace('.html', '.pdf');
    const frame = document.createElement('iframe');
    frame.title = report.name;
    frame.src = report.path;
    frame.onload = () => {
      const doc = frame.contentDocument;
      // 報告內的外部連結改開新分頁，許多網站不允許被嵌入。
      doc?.addEventListener('click', event => {
        const link = event.target.closest?.('a[href]');
        if (!link || link.href.split('#')[0] === doc.URL.split('#')[0]) return;
        link.target = link.href === root ? '_top' : '_blank';
      }, true);
      frame.contentWindow.focus();
    };
    viewer.append(frame);
  }
  addEventListener('hashchange', show);
  show();
})();
</script>"""


def build_index(publish_repo: Path) -> str:
    """掃 publish_repo 下各子資料夾的 *.html，產生深色封面頁。

    版面：兩欄 grid（個股 AI 報告 左寬欄 | 總經 Macro Compass 右窄欄），
    讓個股報告再多也不會把 Macro Compass 擠到下方。Macro 欄標題附「最新報告」
    連結按鈕（永遠在欄位最上方），故 latest.html 不再單獨列成卡片。
    """
    cols = []
    counts = {}
    for cat in SOURCES:
        sub = publish_repo / cat
        if not sub.is_dir():
            counts[cat] = 0
            cols.append((cat, f'<h2>{html.escape(CATEGORY_TITLES[cat])}</h2>', ""))
            continue
        parser = _PARSERS[cat]
        files = [sub / path.name for path, _ in _source_pages(cat, SOURCES[cat])
                 if (sub / path.name).is_file()]
        if cat == 'ai':
            # 僅保留已單篇發佈的 Markdown 網頁，全量同步不補發歷史文字檔。
            for record in load_report_index(SOURCES[cat], strict=True):
                page = sub / (record['report_id'] + '.html')
                if record['format'] == 'md' and page.is_file() and page not in files:
                    files.append(page)
        has_latest = any(f.name == 'latest.html' for f in files)
        if cat == "macro":
            # latest.html 改放標題旁連結按鈕，不再單獨列卡片（避免與最新日期卡重複）
            files = [f for f in files if f.name != "latest.html"]
        rows = sorted(
            ((f.name,) + parser(f.name) for f in files),
            key=lambda x: (x[2], x[3]), reverse=True,
        )
        counts[cat] = len(rows)
        cards = "\n".join(
            _card(f"{cat}/{fn}", title, f"{d} {tm}".strip() or "latest")
            for fn, title, d, tm in rows
        )
        if cat == "macro" and has_latest:
            h2 = (f'<h2>{html.escape(CATEGORY_TITLES[cat])}'
                  f'<a class="latest" href="macro/latest.html">📄 最新報告</a></h2>')
        else:
            h2 = f'<h2>{html.escape(CATEGORY_TITLES[cat])}</h2>'
        cols.append((cat, h2, cards))

    cta_cards = [
        _card(f"cta/{r['report_id']}.html", r["title"], f"{r['date']} {r['time'][:5]} · 網頁／PDF")
        for r in load_cta_index()
        if (publish_repo / "cta" / f"{r['report_id']}.html").is_file()
        and (publish_repo / "cta" / f"{r['report_id']}.pdf").is_file()
    ]
    cta_section = ""
    if cta_cards:
        cta_section = ('<section class="cta"><h2>CTA 投資報告</h2><div class="grid">'
                       + "\n".join(cta_cards) + '</div></section>')
    meta = " · ".join(f"{CATEGORY_TITLES[c]} {counts.get(c, 0)} 份" for c in SOURCES)
    if cta_cards:
        meta = f"CTA 投資報告 {len(cta_cards)} 份 · {meta}"
    cols_html = "\n".join(
        f'<section class="col col-{cat}">\n{h2}\n<div class="grid">\n{cards}\n</div>\n</section>'
        for cat, h2, cards in cols
    )
    return f"""<!DOCTYPE html>
<html lang="zh-Hant"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="robots" content="noindex">
<title>StockAnalyzer Reports</title>
<style>
:root{{color-scheme:dark}}
*{{box-sizing:border-box}}
body{{margin:0;font-family:-apple-system,"Segoe UI",system-ui,sans-serif;background:#0e1116;color:#e6edf3;padding:32px 20px;max-width:1140px;margin:0 auto}}
h1{{font-size:24px;margin:0 0 4px}}
.meta{{color:#8b949e;font-size:13px;margin-bottom:28px}}
.cols{{display:grid;grid-template-columns:2fr 1fr;gap:28px;align-items:start}}
@media(max-width:760px){{.cols{{grid-template-columns:1fr}}.col-macro{{order:-1}}}}
h2{{font-size:15px;color:#8b949e;text-transform:uppercase;letter-spacing:.05em;margin:0 0 12px;border-bottom:1px solid #21262d;padding-bottom:8px;overflow:hidden}}
h2 .latest{{float:right;text-transform:none;letter-spacing:normal;font-size:12px;font-weight:600;background:#1f6feb;color:#fff;padding:3px 11px;border-radius:6px;text-decoration:none}}
h2 .latest:hover{{background:#388bfd}}
.grid{{display:grid;grid-template-columns:repeat(auto-fill,minmax(150px,1fr));gap:12px}}
.card{{display:block;background:#161b22;border:1px solid #21262d;border-radius:10px;padding:14px 16px;text-decoration:none;color:inherit;transition:.15s}}
.card:hover{{border-color:#388bfd;background:#1c2230}}
.card .t{{font-weight:600;font-size:16px}}
.card .s{{color:#8b949e;font-size:12px;margin-top:4px}}
.cta{{margin-bottom:28px}}.cta .grid{{grid-template-columns:repeat(auto-fit,minmax(min(100%,240px),1fr))}}{VIEWER_CSS}</style></head><body>
<h1>StockAnalyzer Reports</h1>
<div class="meta">{html.escape(meta)}</div>
{cta_section}
<div class="cols">
{cols_html}
</div>
{VIEWER_HTML}
</body></html>"""


# ---------------------------------------------------------------------------
# 同步 + git
# ---------------------------------------------------------------------------
def _run_git(args: list[str], cwd: Path) -> subprocess.CompletedProcess:
    return subprocess.run(["git", *args], cwd=str(cwd),
                          capture_output=True, text=True)


def ensure_repo(publish_repo: Path) -> None:
    """publish repo 不存在就 clone (走 credential manager)。失敗 raise。"""
    if (publish_repo / ".git").is_dir():
        return
    r = subprocess.run(["git", "clone", PUBLISH_REPO_URL, str(publish_repo)],
                       capture_output=True, text=True)
    if r.returncode != 0:
        raise RuntimeError(f"clone 失敗: {r.stderr.strip()}")


def sync_files(publish_repo: Path) -> int:
    """複製各報告來源到各自的公開目錄，回傳複製檔數。"""
    n = sync_cta_reports(publish_repo)
    for cat, src in SOURCES.items():
        if not src.is_dir():
            print(f"[skip] 來源不存在: {src}")
            continue
        dst = publish_repo / cat
        dst.mkdir(parents=True, exist_ok=True)
        for f, record in _source_pages(cat, src):
            if record is not None:
                raw = f.read_bytes()
                source_text = raw.decode('utf-8')
                shown = present_report(record, source_text)
                if shown != source_text:
                    (dst / f.name).write_bytes(shown.encode('utf-8'))
                    n += 1
                    continue
            shutil.copy2(f, dst / f.name)
            n += 1
    return n


def publish(repo: Path = DEFAULT_PUBLISH_REPO, dry_run: bool = False) -> dict:
    """同步 + 重生 index + (非 dry-run 才) commit/push。

    回傳 {ok, message, url, copied, pushed}；不 sys.exit，供 UI / CLI 共用。
    """
    publish_repo = Path(repo).resolve()
    try:
        if not dry_run:
            ensure_repo(publish_repo)
        elif not (publish_repo / ".git").is_dir():
            return {"ok": False, "message": f"dry-run 需 repo 已存在: {publish_repo}",
                    "url": PAGES_URL, "copied": 0, "pushed": False}

        copied = sync_files(publish_repo)
        (publish_repo / "index.html").write_text(build_index(publish_repo), encoding="utf-8")

        if dry_run:
            return {"ok": True, "message": f"[dry-run] 複製 {copied} 個報告檔 + 重生 index，未 push。",
                    "url": PAGES_URL, "copied": copied, "pushed": False}

        paths = ['index.html']
        paths.extend(f'{cat}/{f.name}' for cat, src in SOURCES.items() for f, _ in _source_pages(cat, src))
        paths.extend(f"cta/{r['report_id']}.{ext}" for r in load_cta_index() for ext in ('html', 'pdf'))
        # Include only files synchronized by this action; preserve other edits and staged files.
        add = _run_git(['add', '--', *paths], publish_repo)
        if add.returncode:
            raise RuntimeError(add.stderr.strip() or 'git add 失敗')
        diff = _run_git(['diff', '--cached', '--quiet', '--', *paths], publish_repo)
        if diff.returncode not in (0, 1):
            raise RuntimeError(diff.stderr.strip() or 'git diff 失敗')
        if diff.returncode == 1:
            ts = datetime.now().strftime("%Y-%m-%d %H:%M")
            commit = _run_git(["-c", "commit.gpgsign=false", "commit", "--only",
                               "-m", f"Publish reports {ts}", "--", *paths], publish_repo)
            if commit.returncode:
                raise RuntimeError(f"commit 失敗: {commit.stdout.strip()} {commit.stderr.strip()}")

        # A failed earlier push leaves a clean worktree and a pending commit.
        push = _run_git(["push", "--porcelain"], publish_repo)
        if push.returncode:
            return {"ok": False, "message": f"push 失敗: {push.stderr.strip()}",
                    "url": PAGES_URL, "copied": copied, "pushed": False}
        updated = any(line.startswith((' ', '*', '+')) and '\t' in line
                      for line in push.stdout.splitlines())
        message = (f"已同步 {copied} 個報告檔，Pages 約 30-60 秒後更新。" if updated
                   else f"{copied} 個報告檔皆已是最新版本。")
        return {"ok": True, "message": message, "url": PAGES_URL,
                "copied": copied, "pushed": updated}
    except Exception as e:  # clone 失敗等
        return {"ok": False, "message": f"發佈失敗: {e}",
                "url": PAGES_URL, "copied": 0, "pushed": False}


def main() -> None:
    ap = argparse.ArgumentParser(description="發佈報告網頁與已收錄的 PDF 到 sa-reports (GitHub Pages)")
    ap.add_argument("--repo", type=Path, default=DEFAULT_PUBLISH_REPO,
                    help=f"sa-reports repo 路徑 (預設 {DEFAULT_PUBLISH_REPO})")
    ap.add_argument("--dry-run", action="store_true",
                    help="只複製 + 重生 index，不 commit/push")
    args = ap.parse_args()

    res = publish(repo=args.repo, dry_run=args.dry_run)
    print(("[OK] " if res["ok"] else "[FATAL] ") + res["message"])
    print(f"線上入口: {res['url']}")
    if not res["ok"]:
        sys.exit(1)


if __name__ == "__main__":
    main()
