"""Rebuild offline CTA research statistics from local receipts. No model or network calls."""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
import csv
from datetime import datetime
import io
import json
from pathlib import Path
import re
import sys
import tempfile
from zoneinfo import ZoneInfo

import delivery
import journal
import metrics_view
import recovery
import slots
import worker

TW = ZoneInfo("Asia/Taipei")
RUN = re.compile(r"\d{8}T\d{6}Z-ET(?:0945|1845)", re.ASCII)
FORMAL = re.compile(r"(GOOG|AVGO|CRDO|2374)-(blind|audit-[0-9]{3})")
REASONS = dict(source="原件缺漏或錯引", truncated="送審截斷", version="版本衝突", timing="日期或時點",
               valuation="估值依據", counter="反證缺漏", data="數據口徑", other="其他")
ERRORS = set("""
provider_error unexpected_tool private_query unverified_tool_context unexpected_web_sequence
web_action_unverified unclosed_web_context quota_or_overage model_mismatch incomplete_response
missing_model incomplete_web_context empty_response private_response stdin_failed invalid_stream
write_failed interrupted evidence_or_search_missing audit_tail_unverified invalid_init missing_init
missing_query denied_actions missing_queries timeout
""".split())
FIELDS = ("batch", "role", "attempt", "start", "end", "seconds", "status", "error", "provider",
          "model", "effort", "basis", "work", "queries", "automatic", "review", "reasons",
          "blocker", "retry_gap", "seal")
SUMMARY = ("run", "ticker", "period", "start", "end", "status", "elapsed", "active", "wait", "longest",
           "attempts", "failures", "missing", "returns", "unclassified", "automatic", "issues")


def second(stamp):
    return int(journal.instant(stamp).timestamp())


def taipei(value):
    return datetime.fromtimestamp(value, TW).isoformat(timespec="seconds")


def union(intervals):
    spans = []
    for a, b in sorted(intervals):
        if a >= b:
            continue
        if spans and a <= spans[-1][1]:
            spans[-1] = (spans[-1][0], max(b, spans[-1][1]))
        else:
            spans.append((a, b))
    return spans


def timing(rows):
    busy = union((r["start"], r["end"]) for r in rows)
    previous, gaps = {}, []
    for r in rows:
        key = (r["batch"], r["role"])
        last = previous.get(key)
        if last and last["status"] != "ok" and last["attempt"] + 1 == r["attempt"]:
            last["retry_gap"] = max(0, r["start"] - last["end"])
            gaps.append((last["end"], r["start"]))
        previous[key] = r
    # A wait counts once, and only while no other role in this case is running.
    uncovered = []
    for start, end in union(gaps):
        for a, b in busy:
            if b <= start:
                continue
            if a >= end:
                break
            if start < a:
                uncovered.append((start, a))
            start = max(start, b)
        if start < end:
            uncovered.append((start, end))
    longest = max(uncovered, key=lambda x: x[1] - x[0], default=None)
    return dict(active=sum(b-a for a, b in busy), wait=sum(b-a for a, b in uncovered),
                longest=longest[1]-longest[0] if longest else 0,
                longest_span=list(map(taipei, longest)) if longest else [])


def review(folder, digest, labels):
    # The marker is descriptive only. Never use it as a stop or release decision.
    if digest in labels:
        codes = labels[digest]
        if isinstance(codes, list) and codes and all(k in REASONS for k in codes):
            return "退件（回查）", "、".join(REASONS[k] for k in dict.fromkeys(codes))
        return "待核", ""
    lines = (folder / "record.md").read_text(encoding="utf-8-sig").splitlines()
    tags = [line.strip() for line in lines if line.strip().startswith("CTA-REVIEW")]
    if tags == ["CTA-REVIEW ACCEPT"]:
        return "同意停止（待簽核）", ""
    if len(tags) == 1 and tags[0].startswith("CTA-REVIEW RETURN "):
        codes = [x.strip() for x in tags[0].removeprefix("CTA-REVIEW RETURN ").split(",")]
        if codes and all(k in REASONS for k in codes):
            return "退件（G）", "、".join(REASONS[k] for k in dict.fromkeys(codes))
    return "待核", ""


def attempt(folder, phase, labels, automatic):
    batch, role = folder.parents[1].name, folder.parent.name
    seal = journal.verified(folder)
    s = seal["start"]
    start, end = second(s["started"]), second(seal["end"])
    if (start > end or s["role"] != role or s["task"] != phase + "/" + role
            or "start.json" not in seal["hashes"]):
        raise ValueError("inconsistent receipt")
    provider = s["provider"]
    model = seal.get("observed_model") or s["model"]
    if not worker._MODEL[provider].fullmatch(model) or s["effort"] not in (
            "low", "medium", "high", "xhigh", "max", "ultra"):
        raise ValueError("unknown selection")
    basis = ("CLI 參數" if not seal.get("observed_model") else
             "CLI 初始化" if provider == "agy" else "模型回執")
    value = journal.workload(seal)
    if seal.get("usage_complete") is False or type(value) is not int or value < 0:
        value = None
    queries = seal.get("query_count")
    status = seal["status"]
    if status not in ("ok", "failed", "timeout", "limited", "mismatch"):
        raise ValueError("unknown result")
    error = seal.get("error") or status
    n = int(folder.name[4:])
    decision, reasons = "", ""
    record = seal["hashes"].get("record.md")
    if phase == "audit" and status == "ok":
        decision, reasons = review(folder, record, labels)
    return dict(batch=batch, role=role, attempt=n, start=start, end=end, seconds=end-start,
                phase=phase, status=status, error="" if status == "ok" else error if error in ERRORS else status,
                provider=provider, model=model, effort=s["effort"], basis=basis, work=value,
                queries=queries if type(queries) is int and queries >= 0 else None,
                automatic=n == 2 and role in automatic, review=decision, reasons=reasons,
                blocker=recovery.reason(seal) if status != "ok" else "", retry_gap=None,
                tracked=s.get("stats_schema") == 1, record=record, seal=journal.digest(folder / "seal.json"))


def matrix_time(base, blind):
    path = base / "matrix-seal.json"
    if not path.exists():
        return None
    proof = slots.read(path)
    hashes = {r["role"]: r["seal"] for r in blind if r["status"] == "ok"}
    if set(hashes) != set("ABCDEFGH"):
        raise ValueError("incomplete blind")
    for name in ("matrix.md", "events.md"):
        hashes[name] = journal.digest(base / name)
    if proof["hashes"] != hashes:
        raise ValueError("invalid matrix")
    return second(proof["created"])


def readbacks(run, ticker, audits, issues):
    # Match each stock independently, even with several formal cases in a single run.
    paths = defaultdict(list)
    for path in sorted(run.rglob("*.json")):
        if path.name not in ("approved.json", "D5.json", "pushed.json", "public.json"):
            continue
        if "routing" in path.relative_to(run).parts:
            continue
        if path.resolve() != path.absolute():
            issues.append("回執路徑轉向")
            continue
        paths[path.stem].append(path)

    def receipts(name):
        for path in paths[name]:
            try:
                data = slots.read(path)
                if not isinstance(data, dict):
                    raise ValueError
                yield data
            except Exception:
                issues.append(name + " 回執無法讀取")

    for a in receipts("approved"):
        if not str(a.get("batch", "")).startswith(ticker + "-audit-"):
            continue
        matches = [r for r in audits if r["status"] == "ok" and r["batch"] == a["batch"]
                   and "try-%04d" % r["attempt"] == a.get("attempt", "try-0001")
                   and r["record"] and r["record"] == a.get("sha")]
        if (len(matches) != 1 or matches[0]["review"].startswith("退件")
                or a.get("grade") not in ("A", "B") or a.get("decision") != a["grade"]):
            issues.append("裁決與簽核回執不符")
            for row in matches:
                row.update(review="待核", reasons="")
        else:
            matches[0]["review"] = "已簽核 " + a["grade"]
    result = []
    try:
        local = [d for d in receipts("D5") if d.get("row", {}).get("ticker") == ticker]
        if not local:
            return result
        if len(local) != 1:
            raise ValueError
        d5 = local[0]
        delivery.publication(d5)
        result.append(("D5 本機驗收", second(d5["checkedTW"])))
        key = "cta/" + d5["rid"] + ".html"
        pushes = [p for p in receipts("pushed") if key in p.get("remote", {})]
        if not pushes:
            return result
        if len(pushes) != 1:
            raise ValueError
        push = pushes[0]
        delivery.publication(d5, push)
        result.append(("遠端讀回", second(push["time"])))
        finals = [p for p in receipts("public") if p.get("commit") == push["commit"]]
        if (len(finals) == 1 and finals[0].get("verified") is True
                and delivery.publication(d5, push, finals[0]) == "本機、遠端及公開讀回紀錄一致"):
            result.append(("公開讀回", second(finals[0]["when"])))
        elif finals:
            issues.append("公開回執待核")
    except Exception:
        issues.append("交付回執待核")
    return result


def summarize(run, ticker, batches, labels):
    daily = ticker == "daily"
    issues, rows = [], []
    for batch in batches:
        phase = "daily" if daily else "blind" if batch.name.endswith("-blind") else "audit"
        allowed = {"LAW", "MACRO", "TW", "US"} if daily else set("ABCDEFGH" if phase == "blind" else "G")
        auto = batch / "automatic-retry.json"
        automatic = {}
        if auto.is_file():
            try:
                automatic = slots.read(auto)["reason"]
            except Exception:
                issues.append("自動重試回執待核")
        for folder in sorted(batch.glob("*/try-*")):
            if folder.parent.name not in allowed or not re.fullmatch(r"try-[0-9]{4}", folder.name):
                issues.append("組別或次序待核")
                continue
            ref = f"{batch.name}/{folder.parent.name}/{folder.name}"
            if not (folder / "seal.json").is_file():
                issues.append(ref + " 未封存")
                continue
            try:
                if folder.absolute() != folder.resolve() or any(f.is_symlink() for f in folder.iterdir()):
                    raise ValueError
                rows.append(attempt(folder, phase, labels, automatic))
            except Exception:
                issues.append(ref + " 封存或欄位待核")
    rows.sort(key=lambda r: (r["start"], r["batch"], r["role"], r["attempt"]))
    first = min((r["start"] for r in rows), default=None)
    end = max((r["end"] for r in rows), default=None)
    blind = [r for r in rows if r["phase"] == "blind"]
    audits = [r for r in rows if r["phase"] == "audit"]
    points = []
    if daily:
        done = {r["role"] for r in rows if r["status"] == "ok"}
        status = "派工完成" if done == {"US", "TW", "MACRO", "LAW"} else "派工待續"
        if rows:
            points.append(("日常派工", end))
    else:
        matrix = None
        if blind:
            points.append(("首輪盲查", max(r["end"] for r in blind)))
            try:
                matrix = matrix_time(run / "routing" / (ticker + "-blind"), blind)
            except Exception:
                issues.append("矩陣封存待核")
            if matrix:
                points.append(("矩陣封存", matrix))
        if audits:
            if not matrix:
                issues.append("稽核前缺有效矩陣")
            points.extend([("首輪送審準備", audits[0]["start"]), ("獨立稽核與補件", max(r["end"] for r in audits))])
        proofs = readbacks(run, ticker, audits, issues)
        if proofs and (not audits or not audits[-1]["review"].startswith("已簽核 ")):
            issues.append("交付前缺末輪簽核")
        points.extend(proofs)
        status = ("研究待續", "待遠端讀回", "待公開讀回", "已公開讀回")[len(proofs)]
    stages, cursor = [], first
    for name, at in points:
        if cursor is None or at < cursor:
            issues.append(name + " 順序待核")
            continue
        stages.append(dict(name=name, end=taipei(at), seconds=at-cursor))
        cursor = at
    if issues:
        status = "回執待核"
    models = defaultdict(list)
    for r in rows:
        models[(r["provider"], r["model"], r["effort"], r["basis"])].append(r)
    usage = []
    for (provider, model, effort, basis), group in sorted(models.items()):
        known = [r for r in group if r["work"] is not None]
        failed = [r for r in group if r["status"] != "ok"]
        losses = [r["work"] for r in failed if r["work"] is not None]
        usage.append(dict(provider=provider, model=model, effort=effort, basis=basis, attempts=len(group),
                          missing=len(group)-len(known), work=sum(r["work"] for r in known) if known else None,
                          failed_work=sum(losses) if losses or not failed else None,
                          failed_missing=len(failed)-len(losses)))
    tracked = sum(r["tracked"] for r in rows)
    period = "待核" if not rows else "歷史回查" if not tracked else "自動追蹤" if tracked == len(rows) else "跨期接續"
    result = dict(run=run.name, ticker=ticker, period=period, status=status, issues=issues, rows=rows, models=usage,
                  start=taipei(first) if rows else None, end=taipei(cursor) if rows else None,
                  elapsed=cursor-first if rows else None, stages=stages, attempts=len(rows),
                  failures=sum(r["status"] != "ok" for r in rows),
                  errors=dict(Counter(r["error"] for r in rows if r["error"])),
                  automatic=sum(r["automatic"] for r in rows), missing=sum(r["work"] is None for r in rows),
                  returns=sum(r["review"].startswith("退件") for r in audits),
                  unclassified=sum(r["review"] == "待核" for r in audits), **timing(rows))
    for r in rows:
        r["start"], r["end"] = taipei(r["start"]), taipei(r["end"])
    return result


def collect(runs):
    if not runs.is_dir() or runs.resolve() != runs.absolute():
        raise ValueError("missing or redirected local runs")
    path = runs.parent / "reviews/metrics/review-labels.json"
    if path.resolve() != path.absolute():
        raise ValueError("redirected review labels")
    labels = slots.read(path) if path.is_file() else {}
    if not isinstance(labels, dict):
        raise ValueError("invalid labels")
    cases = []
    for run in sorted(runs.iterdir(), reverse=True):
        routing = run / "routing"
        if not RUN.fullmatch(run.name) or not routing.is_dir():
            continue
        if routing.resolve() != routing.absolute():
            raise ValueError("redirected routing")
        groups = defaultdict(list)
        for batch in sorted(routing.iterdir()):
            if not batch.is_dir():
                continue
            match = FORMAL.fullmatch(batch.name)
            if batch.name == "daily" or match:
                groups[match[1] if match else "daily"].append(batch)
        for ticker, batches in groups.items():
            cases.append(summarize(run, ticker, batches, labels))
    return dict(generated=taipei(second(slots.now())), cases=cases)


def table(fields, records):
    stream = io.StringIO(newline="")
    writer = csv.writer(stream)
    writer.writerow(fields)
    for record in records:
        writer.writerow(record[k] if k != "issues" else " | ".join(record[k]) for k in fields)
    return stream.getvalue().encode("utf-8-sig")


def save(dest, data):
    if dest.absolute() != dest.resolve():
        raise ValueError("redirected metrics")
    dest.mkdir(parents=True, exist_ok=True)
    cases = data["cases"]
    attempts = (dict(run=c["run"], ticker=c["ticker"], **r) for c in cases for r in c["rows"])
    payload = {"cases.csv": table(SUMMARY, cases), "attempts.csv": table(("run", "ticker", *FIELDS), attempts),
               "summary.json": (json.dumps(data, ensure_ascii=False, indent=2, allow_nan=False)+"\n").encode(),
               "index.html": metrics_view.render(data).encode()}
    with tempfile.TemporaryDirectory(dir=dest) as tmp:
        for name, value in payload.items():
            path = Path(tmp) / name
            path.write_bytes(value)
            if path.read_bytes() != value:
                raise OSError("metrics failed readback")
        for name in payload:
            (Path(tmp) / name).replace(dest / name)


def refresh(runs, *, write=False):
    if write and (runs.name != "runs" or runs.parent.name != "cta-watch-us3" or runs.parent.parent.name != ".ai"):
        raise ValueError("statistics restricted to local watch")
    data = collect(runs)
    if write:
        save(runs.parent / "reviews/metrics", data)
    cases = data["cases"]
    return dict(formal=sum(c["ticker"] != "daily" for c in cases), daily=sum(c["ticker"] == "daily" for c in cases),
                attempts=sum(c["attempts"] for c in cases), issues=sum(len(c["issues"]) for c in cases),
                unclassified=sum(c["unclassified"] for c in cases), refreshed=write)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--refresh", action="store_true", help="僅更新本機研究統計")
    args = parser.parse_args()
    try:
        runs = slots.HERE.parent / "runs"
        if args.refresh:
            if runs.parent.parts[-2:] != (".ai", "cta-watch-us3"):
                raise ValueError("not a local watch workspace")
            with slots.exclusive():
                result = refresh(runs, write=True)
        else:
            result = refresh(runs)
        print(json.dumps(result, ensure_ascii=False))
        return 2 if result["issues"] or result["unclassified"] else 0
    except Exception as exc:
        print("ORCA 警示，統計待核 " + type(exc).__name__, file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
