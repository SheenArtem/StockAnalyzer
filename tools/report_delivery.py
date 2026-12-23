"""Single-version publication on top of the current SA REPORT main tree."""
import hashlib
import logging
import os
from pathlib import Path
import re
import subprocess
import tempfile
from urllib.parse import quote

import requests

from tools import publish_reports as site


def digest(data):
    return hashlib.sha256(data).hexdigest()


def _git(root, *args, data=None, index=None):
    env = dict(os.environ, GIT_TERMINAL_PROMPT="0", GCM_INTERACTIVE="never")
    if index:
        env["GIT_INDEX_FILE"] = str(index)
    result = subprocess.run(["git", *args], cwd=root, input=data, capture_output=True,
                            timeout=90, env=env)
    if result.returncode:
        # Git errors can contain credential-bearing URLs.
        raise RuntimeError("Git " + args[0] + " 失敗")
    return result.stdout


def _fetch(root):
    if not (root / ".git").exists():
        root.parent.mkdir(parents=True, exist_ok=True)
        _git(root.parent, "clone", "--branch", "main", site.PUBLISH_REPO_URL, str(root))
    allowed = {site.PUBLISH_REPO_URL.removesuffix(".git"), "git@github.com:SheenArtem/sa-reports"}
    for flags in ([], ["--push"]):
        url = _git(root, "remote", "get-url", *flags, "--all", "origin").decode().strip()
        if url.removesuffix(".git") not in allowed:
            raise ValueError("SA REPORT 遠端不符")
    _git(root, "fetch", "--no-tags", "origin", "refs/heads/main:refs/remotes/origin/main")
    return _git(root, "rev-parse", "origin/main").decode().strip()


def _read(root, ref, path):
    if _git(root, "ls-tree", ref, "--", path):
        return _git(root, "show", f"{ref}:{path}")
    return None


def _commit(root, base, changes):
    # Use a private Git index even if the user's checkout contains staged work.
    with tempfile.TemporaryDirectory(prefix="sa-report-") as tmp:
        idx = Path(tmp) / "index"
        _git(root, "read-tree", base, index=idx)
        for path, data in changes.items():
            blob = _git(root, "hash-object", "-w", "--stdin", data=data).decode().strip()
            _git(root, "update-index", "--add", "--cacheinfo", "100644", blob, path, index=idx)
        tree = _git(root, "write-tree", index=idx).decode().strip()
    paths = _git(root, "diff", "--no-renames", "--name-only", "-z", base, tree)
    if set(paths.decode().rstrip("\0").split("\0")) != set(changes):
        raise ValueError("非預期的發佈檔案")
    if any(_read(root, tree, p) != data for p, data in changes.items()):
        raise ValueError("提交前內容不符")
    return _git(root, "commit-tree", tree, "-p", base, "-m",
                "Publish " + next(iter(changes))).decode().strip()


def _insert(home, category, href, title, stamp):
    """Keep existing categories, links, viewer, line endings and unrelated cards intact."""
    text = home.decode("utf-8")
    name = "cta" if category == "cta" else "col col-" + category
    heading = "CTA 投資報告" if category == "cta" else site.CATEGORY_TITLES[category]
    section = re.search(r'<section class="' + name + r'">.*?<div class="grid">\s*'
                        r'(?P<cards>.*?)\s*</div>\s*</section>', text, re.S)
    if not section:
        raise ValueError("缺報告區塊")
    cards = section["cards"]
    sub = stamp + (" · 網頁／PDF" if category == "cta" else "")
    card = site._card(href, title, sub)
    nl = "\r\n" if "\r\n" in text else "\n"
    items = re.findall(r'<a class="card" href="[^"]+">.*?</a>', cards, re.S)
    if nl.join(items) != cards or text.count(f'href="{href}"') != int(card in items):
        raise ValueError("首頁卡片衝突")
    count = f"{heading} {len(items)} 份"
    if text.count(count) != 1:
        raise ValueError("首頁計數不符")
    if card not in items:
        # Same-minute saves and out-of-order retries use the timestamp in the filename.
        def order(item):
            when = re.search(r'class="s">([^<]+)', item)[1][:16]
            filename = re.search(r'href="([^"]+)"', item)[1]
            return when, filename
        pos = next((i for i, item in enumerate(items) if order(item) < order(card)), len(items))
        items.insert(pos, card)
        text = text[:section.start("cards")] + nl.join(items) + text[section.end("cards"):]
        text = text.replace(count, f"{heading} {len(items)} 份")
    if category == "macro" and 'class="latest" href="macro/latest.html"' not in text:
        text = text.replace(f"<h2>{heading}</h2>", f'<h2>{heading}'
                            '<a class="latest" href="macro/latest.html">📄 最新報告</a></h2>')
    return text.encode("utf-8"), items[0] == card


def _public(path):
    url = site.PAGES_URL + quote(path, safe="/.^-")
    response = requests.get(url, allow_redirects=False, timeout=(5, 15))
    if response.status_code != 200 or response.is_redirect:
        return None
    return response.content


def publish(job, files):
    root = site.DEFAULT_PUBLISH_REPO
    base = _fetch(root)
    href = job["href"]
    home = _read(root, base, "index.html")
    updated, first = _insert(home, job["category"], href, job["title"], job["stamp"])
    expected = dict(files)
    if first and job["category"] == "macro":
        expected["macro/latest.html"] = files[href]
    expected["index.html"] = updated
    changes = {}
    for path, data in expected.items():
        prior = _read(root, base, path)
        if prior == data:
            continue
        if path not in ("index.html", "macro/latest.html") and prior is not None:
            raise FileExistsError("同名版本內容不同")
        changes[path] = data
    ref = base
    if changes:
        # Check the published page before supplementing a missing remote version.
        if job["category"] == "cta":
            online = _public("")
            if online is None or (href.encode() in online and href.encode() not in home):
                raise ValueError("公開首頁與遠端待釐清")
        ref = _commit(root, base, changes)
        _git(root, "push", "origin", ref + ":refs/heads/main")
        if _fetch(root) != ref:
            raise RuntimeError("遠端已前進，須重新核對")
    for path, data in expected.items():
        if _read(root, ref, path) != data:
            raise ValueError("遠端讀回不符")
    # Only advance a clean local mirror. No checkout, reset or staging of user files.
    try:
        head = _git(root, "rev-parse", "HEAD").decode().strip()
        if (head != ref and _git(root, "branch", "--show-current").strip() == b"main"
                and not _git(root, "status", "--porcelain")
                and _git(root, "merge-base", head, ref).decode().strip() == head):
            _git(root, "merge", "--ff-only", ref)
    except (RuntimeError, subprocess.TimeoutExpired):
        logging.getLogger(__name__).warning("遠端已讀回，保留既有 sa-reports 工作區，待核對本機副本")
    return dict(commit=ref, paths=sorted(changes),
                remote={p: digest(data) for p, data in expected.items()})


def verify(receipt):
    for path, checksum in receipt["remote"].items():
        content = _public("" if path == "index.html" else path)
        if content is None or digest(content) != checksum:
            return False
    return True
