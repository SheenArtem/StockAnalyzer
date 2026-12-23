"""Publish a finished AI report after save, or a single CTA version after D5."""
import argparse
from datetime import datetime
import html
import json
import logging
from pathlib import Path
import re
import sys
import threading
import time
from urllib.parse import unquote

from filelock import FileLock

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from report_library import _atomic_text, _index_on_disk, present_report
from tools import publish_reports as site
from tools import report_delivery as delivery


log = logging.getLogger(__name__)
STATE = site.REPO / ".ai" / "sa-reports"
PRIVATE = re.compile(
    r"(?i)file://|[a-z]:[\\/]users[\\/]|https?://(?:localhost|127\.|10\.|192\.168\.|"
    r"172\.(?:1[6-9]|2\d|3[01])\.|\[::1\]|[^/\s]+@)|jsessionid|"
    r"[?&](?:auth|token|key|signature|sig|session|access_token|api_key|email)=|"
    r"(?:api[_-]?key|password|authorization|access_token)\s*['\"]?\s*[:=]\s*['\"]?\S{6,}|"
    r"-----BEGIN [A-Z ]*PRIVATE KEY|(?:gh[pousr]_|github_pat_|sk-)[\w-]{18,}|"
    r"_files[/\\]|(?:href|src)\s*=\s*['\"]?(?!https?://|['\"])[^'\"<>\s]+\.(?:xlsx?|zip|json|csv)(?:['\"\s>]|[?#])"
)


def _require(ok, message):
    if not ok:
        raise ValueError(message)


def _read(directory, name):
    path = directory / name
    _require(path.resolve() == directory.resolve() / name and not path.is_symlink(), "來源路徑不符")
    return path.read_bytes()


def _prepare(category, name, proof=None):
    """Rebuild only the approved files. Retries must match the saved source and output hashes."""
    _require(Path(name).name == name, "檔名無效")
    rid = Path(name).stem
    href = f"{category}/{rid}.html"
    files = {}
    if category == "cta":
        _require(re.fullmatch(r"[\w-]+\.html", name), "CTA 版號無效")
        row, = [r for r in site.load_cta_index() if r["report_id"] == rid]
        _require(row == proof and isinstance(row.get("ticker"), str) and row["ticker"].strip(),
                 "CTA 索引與 D5 不符")
        title, stamp = row["title"], row["date"] + " " + row["time"][:5]
        raw = _read(site.CTA_DIR, name)
        page = site.public_cta_html(rid, raw)
        pdf = _read(site.CTA_DIR, rid + ".pdf")
        _require(pdf.startswith(b"%PDF-") and b"/EmbeddedFiles" not in pdf, "PDF 不符")
        files[f"cta/{rid}.pdf"] = pdf
    elif category == "ai":
        _require(re.fullmatch(r"[A-Z0-9.^-]{1,20}_\d{8}_\d{6}(?:_\d+)?\.(html|md)", name),
                 "個股報告檔名無效")
        directory = site.SOURCES["ai"]
        row, = [r for r in _index_on_disk(directory) if r["report_id"] == rid]
        title, date, tm = site._parse_ai(rid + ".html")
        _require(row["filename"] == name and row["ticker"] == title
                 and row["format"] == Path(name).suffix[1:], "個股報告索引不符")
        stamp = date + " " + tm
        raw = _read(directory, name)
        text = present_report(row, raw.decode("utf-8"))
        if name.endswith(".md"):
            _require(text.strip() and "[DRIFT_DETECTED]" not in text, "個股報告待核")
            text = ('<!doctype html><html lang="zh-Hant"><meta charset="utf-8">'
                    '<meta name="viewport" content="width=device-width,initial-scale=1">'
                    f'<title>{html.escape(title)} · {stamp}</title><body style="margin:auto;'
                    'max-width:56rem;padding:1rem;line-height:1.7">'
                    '<pre style="white-space:pre-wrap;overflow-wrap:anywhere;font:inherit">'
                    + html.escape(text) + '</pre></body></html>')
        page = text.encode("utf-8")
    else:
        _require(category == "macro" and re.fullmatch(r"\d{4}-\d{2}-\d{2}_\d{6}\.html", name),
                 "總經報告檔名無效")
        title, date, tm = site._parse_macro(name)
        stamp = date + " " + tm
        page = raw = _read(site.SOURCES["macro"], name)
    text = page.decode("utf-8-sig").strip()
    _require(re.search(r"<html\b", text, re.I) and re.search(r"</html\s*>$", text, re.I),
             "網頁未完整")
    _require(not PRIVATE.search(unquote(html.unescape(text + title))), "公開稿含本機附件或私密欄位")
    files[href] = page
    job = dict(category=category, name=name, href=href, title=title, stamp=stamp, proof=proof,
               source=delivery.digest(raw), files={k: delivery.digest(v) for k, v in files.items()})
    return job, files


def _save(path, record):
    path.parent.mkdir(parents=True, exist_ok=True)
    _atomic_text(path, json.dumps(record, ensure_ascii=False, indent=2))


def _queue(job):
    path = STATE / "pending" / (job["category"] + "-" + job["name"] + ".json")
    if path.exists():
        _require(json.loads(path.read_text(encoding="utf-8"))["job"] == job, "待同步版本已異動")
    else:
        _save(path, {"job": job})
    return path


def queue_cta(rid, d5):
    proof = json.loads(d5.read_text(encoding="utf-8-sig"))
    row = proof.get("row", proof.get("record"))
    grade = str(proof.get("grade", ""))
    _require((proof.get("ok") is True or ("ok" not in proof and grade.startswith(("A", "B"))))
             and (not grade or grade.startswith(("A", "B"))) and proof.get("rid", rid) == rid,
             "CTA 未通過 D5")
    job, files = _prepare("cta", rid + ".html", row)
    for path in files:
        expected = job["source"] if path.endswith(".html") else job["files"][path]
        _require(proof["files"][Path(path).name] == expected, "CTA 檔案與 D5 不符")
    return _queue(job)


def _send(path):
    state = json.loads(path.read_text(encoding="utf-8"))
    job = state["job"]
    current, files = _prepare(job["category"], job["name"], job["proof"])
    _require(current == job, "待同步版本已異動")
    receipt = delivery.publish(job, files)
    if not receipt["paths"] and state.get("receipt", {}).get("commit") == receipt["commit"]:
        receipt = state["receipt"]
    state.update(receipt=receipt, verified=False, url=site.PAGES_URL + "#" + job["href"])
    _save(path, state)
    for delay in (0, 8, 15, 30, 45):
        if delay:
            time.sleep(delay)
        state["checked_at"] = datetime.now().astimezone().isoformat()
        if delivery.verify(receipt):
            state["verified"] = True
            _save(STATE / "verified" / path.name, state)
            path.unlink()
            log.info("SA REPORT 已核對 %s", state["url"])
            return True
    _save(path, state)
    log.warning("SA REPORT 已推送，待核對公開網站 %s", state["url"])
    return False


def drain(only=None):
    STATE.mkdir(parents=True, exist_ok=True)
    ok = True
    with FileLock(str(STATE / "publisher.lock")):
        paths = [only] if only else sorted((STATE / "pending").glob("*.json"))
        for path in paths:
            if not path.exists():
                continue
            try:
                if not _send(path):
                    ok = False
            except Exception as exc:
                log.error("SA REPORT 保留待同步項目 %s（%s）", path.name, type(exc).__name__)
                ok = False
    return ok


def after_save(category: str, path: Path) -> None:
    """Only live archive saves enqueue. Never scan historical files as a trigger."""
    directory = site.SOURCES[category]
    if path.parent.resolve() != directory.resolve() or directory.resolve() != directory:
        return
    job, _ = _prepare(category, path.name)
    _queue(job)
    # App reruns need not wait for GitHub Pages. CLI exits after this worker completes.
    threading.Thread(target=drain, name="sa-report", daemon=False).start()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    choice = parser.add_mutually_exclusive_group(required=True)
    choice.add_argument("--cta", metavar="REPORT_ID")
    choice.add_argument("--retry", action="store_true")
    parser.add_argument("--d5", type=Path)
    args = parser.parse_args()
    if bool(args.cta) != bool(args.d5):
        parser.error("--cta 及 --d5 須一起提供")
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    try:
        target = queue_cta(args.cta, args.d5) if args.cta else None
        return 0 if drain(target) else 1
    except Exception as exc:
        log.error("SA REPORT 未完成驗收或同步（%s）", type(exc).__name__)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
