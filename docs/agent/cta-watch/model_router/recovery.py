"""Local continuation decisions. Inventory never contacts providers or emits research content."""
import argparse
import json
import random
import re
import time
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import journal
import slots
import watchdog
from policy import Blocked

TRANSIENT = {"gateway", "gateway_timeout", "unavailable", "connection_reset", "connection_refused"}
MAX_DELAY = 30
UTC = timezone.utc


def next_check(at):
    """Next configured slot for inspection, not permission to bypass a hold."""
    eastern = ZoneInfo("America/New_York")
    local = at.astimezone(eastern)
    for day in (local, local + timedelta(days=1)):
        for hour in (9, 18):
            candidate = day.replace(hour=hour, minute=45, second=0, microsecond=0)
            if candidate > local and (hour == 18 or candidate.weekday() < 5):
                return candidate.astimezone(ZoneInfo("Asia/Taipei")).isoformat()


def eligible(seal):
    """One fresh attempt only, never replay a partially consumed or ambiguous turn."""
    return (seal.get("status") == "failed" and seal.get("error") == "provider_error"
            and seal.get("failure_kind") in TRANSIENT and seal.get("progress") == "no_work_observed"
            and type(seal.get("returncode")) is int and seal["returncode"] >= 0
            and type(seal.get("pid")) is int and seal["pid"] > 0 and not seal.get("incomplete_files")
            and (seal.get("live_limits") or {}).get("status") != "limited"
            and (seal.get("live_limits") or {}).get("overage_enabled") is not True
            and (not seal.get("observed_model") or seal["observed_model"] == seal.get("start", {}).get("model"))
            and all(m == seal.get("start", {}).get("model") for m in seal.get("observed_models", []))
            and not seal.get("query_count") and not seal.get("web_wrappers")
            and not seal.get("web_without_terms") and not seal.get("unexpected_category")
            and not any((seal.get("usage") or {}).values())
            and "record.md" not in seal.get("hashes", {})
            and 0 <= (seal.get("retry_after_seconds") or 0) <= MAX_DELAY)


def explain(seal):
    if not seal:
        return "尚未啟動，先查先前阻礙與原計畫"
    status = seal["status"]
    if status == "limited":
        return "核對限額及重置。未解除不得重送或改派"
    if status == "timeout" or seal.get("error") == "interrupted":
        return "核實原程序已結束，依原指引留下退出證明"
    if seal.get("error") == "provider_error":
        return "核對服務及額度後只續未完成組。已做查詢或原因未明不自動重送"
    return "保留原回執，核查工具、輸入及封存後再續辦"


def reason(seal):
    """Name the observed blocker, without attributing the entire gap to a provider."""
    status, error = seal.get("status"), seal.get("error")
    if status == "limited" or (seal.get("live_limits") or {}).get("overage_enabled") is True:
        return "額度或付費限制"
    if status == "timeout" or error == "interrupted":
        return "程序退出待核"
    if error == "provider_error":
        if seal.get("failure_kind") in ("authentication", "permission"):
            return "帳戶或權限待核"
        if seal.get("query_count") or seal.get("progress") in ("response", "started", "public_search"):
            return "供應商異常，已有工作待核"
        return "供應商暫時異常" if seal.get("failure_kind") in TRANSIENT else "供應商異常，原因待核"
    if error in ("audit_tail_unverified", "evidence_or_search_missing"):
        return "資料或送審缺件"
    if status == "mismatch":
        return "型號不符"
    return "工具或執行異常"


def tw(value):
    return journal.instant(value).astimezone(ZoneInfo("Asia/Taipei")).isoformat(timespec="seconds")


def alert(row, role):
    s = row["pending"][role]
    ref = f"{row['run']}/{row['batch']}/{role}"
    check = "可立即查核，重試時間待核"
    if s.get("not_before_tw"):
        check = "服務指定最早重試 " + s["not_before_tw"]
    if s.get("reset_tw"):
        check = "額度重置後另核 " + s["reset_tw"]
    elapsed = s.get("waiting_seconds", s.get("elapsed_seconds"))
    time_label = "已執行" if s["status"] == "unsealed" else "距回執"
    duration = f"{time_label} {elapsed} 秒，" if elapsed is not None else ""
    watchdog.notice(f"{ref} {s['state']}，{duration}{check}。{s['action']}。"
                    f"下場核對 {row['next_check_tw']}。")


def status(batch, data, *, at=None):
    at = at or datetime.now(UTC)
    pending = {}
    for role in data["families"]:
        if role not in set("ABCDEFGH") | {"TW", "US", "LAW", "MACRO"}:
            raise Blocked("非預期的角色代號")
        attempts = sorted((batch / role).glob("try-*"))
        last = attempts[-1] if attempts else None
        if last and not (last / "seal.json").is_file():
            pending[role] = watchdog.active(batch, last, at)
            continue
        # Use the same directory snapshot. A peer can start its next role while this one fails.
        seal = journal.verified(last) if last else None
        if seal and (seal["start"]["role"] != role or seal["start"]["input_sha256"] != data["inputs"][role]):
            raise Blocked("回執與工作範圍不符")
        if seal and seal["status"] == "ok":
            continue
        state = seal or {}
        s = dict(status=state.get("status", "pending"), attempts=len(attempts),
                 error=state.get("error"), kind=state.get("failure_kind"),
                 progress=state.get("progress"), queries=state.get("query_count"),
                 usage_known=state.get("usage_complete"), action=explain(seal),
                 state=reason(state) if seal else "待啟動")
        if state.get("end"):
            s["ended"] = state["end"]
            s["waiting_seconds"] = watchdog.seconds(at, state["end"])
            s["since_tw"] = tw(state["end"])
        if state.get("retry_after_seconds") is not None:
            s["not_before"] = (journal.instant(state["end"]) +
                               timedelta(seconds=state["retry_after_seconds"])).isoformat()
            s["not_before_tw"] = tw(s["not_before"])
        if state.get("status") == "limited":
            s["reset"] = (state.get("live_limits") or {}).get("retry_at") or "待核"
            if s["reset"] != "待核":
                s["reset_tw"] = tw(s["reset"])
        if seal and len(attempts) == 1 and retry_candidate(last, seal) and not (batch / "automatic-retry.json").exists():
            s["action"] = "可核對一次安全續辦，須重驗原派工、額度與退出回執"
        pending[role] = s
    return dict(run=batch.parents[1].name, batch=batch.name, pending=pending,
                checked=at.isoformat(), next_check_tw=next_check(at) if pending else None)


def later_revision(batch):
    if not re.fullmatch(r"(?:GOOG|AVGO|CRDO|2374)-audit-\d{3}", batch.name):
        return None
    for newer in sorted(batch.parent.glob(batch.name[:-3] + "[0-9][0-9][0-9]"), reverse=True):
        if newer.name > batch.name and (newer / "plan.json").is_file():
            return newer.name
    return None


def inventory(root):
    """List open work without reading accounts, contacting models, or editing old batches."""
    rows = []
    for batch in sorted(root.glob("*-ET*/routing/*")):
        if not re.fullmatch(r"\d{8}T\d{6}Z-ET(?:0945|1845)", batch.parents[1].name):
            continue
        if not re.fullmatch(r"daily|(?:GOOG|AVGO|CRDO|2374)-(?:blind|audit-\d{3})", batch.name):
            continue
        if not batch.is_dir() or not batch.resolve().is_relative_to(root.resolve()):
            continue
        try:
            plan = batch / "plan-astra-agy.json"
            if not plan.is_file():
                plan = batch / "plan.json"
            row = status(batch, slots.read(plan))
            if row["pending"]:
                newer = later_revision(batch)
                if newer and row["pending"].get("G", {}).get("status") == "failed":
                    # An abandoned revision does not block a later, independently sealed review.
                    _, evidence = journal.latest(batch.parent / newer, "G")
                    if evidence and evidence["status"] == "ok":
                        continue
                    row["superseded_by"] = newer
                rows.append(row)
        except (OSError, ValueError, TypeError, KeyError, Blocked):
            rows.append(dict(run=batch.parents[1].name, batch=batch.name, pending="紀錄缺漏或異動，先核原件"))
    return rows


def handoffs(root, batches):
    """Read operational stages only. Never treat a successful G execution as approval."""
    import metrics
    data = metrics.collect(root)
    pending = {(b["run"], b["batch"].split("-")[0]) for b in batches}
    at = datetime.now(UTC)
    rows = []
    for c in data["cases"]:
        run, ticker = c["run"], c["ticker"]
        if ticker == "daily" or (run, ticker) in pending or c["status"] == "已公開讀回":
            continue
        audits = [r for r in c["rows"] if r["phase"] == "audit"]
        if c["issues"]:
            state = "封存或簽核待核，禁止重派"
        elif c["status"] == "待公開讀回":
            state = "待公開驗證，只補查部署及原始網址，禁止重推"
        elif c["status"] == "待遠端讀回":
            state = "本機已驗收，先核遠端是否已有該版"
        elif audits:
            decision = audits[-1]["review"]
            if decision.startswith("退件"):
                state = "稽核退件，待補件及另開修訂"
            elif decision.startswith("已簽核 "):
                state = "已簽核，待本機交付驗收"
            else:
                state = "稽核回執待逐項核對裁決"
        elif any(s["name"] == "矩陣封存" for s in c["stages"]):
            state = "矩陣已封存，待核對送審資料"
        else:
            state = "首輪待核對矩陣與事件清單"
        rows.append(dict(run=run, ticker=ticker, state=state, since_tw=c["end"],
                         waiting_seconds=watchdog.seconds(at, c["end"]) if c["end"] else None,
                         next_check_tw=next_check(at)))
    return rows


def overview(root):
    batches = inventory(root)
    path = slots.HERE / "holds.json"
    holds = slots.read(path) if path.exists() else {}
    at = datetime.now(UTC)
    limits = []
    for provider in ("codex", "claude", "agy"):
        if provider not in holds:
            continue
        info = holds[provider]
        since, reset = info.get("observed_at"), info.get("retry_at")
        limits.append(dict(provider=provider, state="付費風險待核" if info.get("overage") else "額度待重核",
                           since_tw=tw(since) if since else None, reset_tw=tw(reset) if reset else None,
                           waiting_seconds=watchdog.seconds(at, since) if since else None,
                           next_check_tw=next_check(at)))
    return dict(batches=batches, holds=limits, handoffs=handoffs(root, batches))


def announce(report):
    for row in report["batches"]:
        if not isinstance(row["pending"], dict) or row.get("superseded_by"):
            watchdog.notice(f"{row['run']}/{row['batch']} 核對回執或較新修訂，禁止重派舊工作。")
            continue
        if all(task["status"] == "pending" for task in row["pending"].values()):
            watchdog.notice(f"{row['run']}/{row['batch']} 尚有未啟動組，請查原計畫及停派原因，"
                            f"下場 {row['next_check_tw']}。")
        for role, task in row["pending"].items():
            if task["status"] != "pending" and task["state"] not in ("執行中", "啟動中"):
                alert(row, role)
    for row in report["holds"]:
        since = row["waiting_seconds"]
        age = f"距停派紀錄 {since} 秒，" if since is not None else ""
        watchdog.notice(f"{row['provider']} {row['state']}，{age}重置 {row['reset_tw'] or '待核'}，"
                        f"下場 {row['next_check_tw']}。")
    for row in report["handoffs"]:
        elapsed = row["waiting_seconds"]
        duration = "待核" if elapsed is None else f"{elapsed} 秒"
        watchdog.notice(f"{row['run']}/{row['ticker']} {row['state']}，距末筆回執 {duration}，"
                        f"下場 {row['next_check_tw']}。")


def review_notice(batch):
    """Surface a returned audit immediately. This marker cannot sign off on any content."""
    from metrics import review
    folder, seal = journal.latest(batch, "G")
    if not seal or seal["status"] != "ok":
        raise Blocked("獨立稽核回執未完成")
    decision, reasons = review(folder, seal["hashes"]["record.md"], {})
    if decision.startswith("退件") or decision == "待核":
        note = "退件待補，" + reasons if reasons else "統計碼待核"
        watchdog.notice(f"{batch.parents[1].name}/{batch.name} {note}。立即核對原文，勿依執行結果放行。"
                        f"下場核對 {next_check(datetime.now(UTC))}。")
    return dict(decision=decision, reasons=reasons, needs_review=True)


def retry_candidate(folder, seal):
    return (folder.name == "try-0001" and eligible(seal)
            and set(seal["hashes"]) == {"start.json", "scope.txt", "queries.json"}
            and slots.read(folder / "queries.json") == [])


def interrupted_retry(batch, data):
    """Only an unused, fully eligible first failure may resume on the exact same invocation."""
    if (batch / "automatic-retry.json").exists():
        return False
    found = False
    for role in data["families"]:
        folder, seal = journal.latest(batch, role)
        if not seal or seal["status"] == "ok":
            continue
        if not retry_candidate(folder, seal):
            return False
        found = True
    return found


def continue_once(root, batch, data, work, picks, todo, snapshot):
    """Under the original exclusive lock. A partial response never qualifies."""
    candidates = {}
    for role, n in todo.items():
        folder, s = journal.latest(batch, role)
        if not s:
            continue
        if s["status"] == "ok":
            continue
        if n != 1 or not retry_candidate(folder, s):
            return {}
        candidates[role] = s
    if not candidates or (batch / "automatic-retry.json").exists():
        return {}
    wait = max([random.uniform(2, 5)] + [x.get("retry_after_seconds") or 0 for x in candidates.values()])
    time.sleep(wait)
    readings = snapshot()
    journal.limits(root, readings, save=True)
    for role, s in candidates.items():
        provider = s["start"]["provider"]
        state = readings.get(provider, {})
        fresh = state.get("observed_at")
        if (state.get("status") != "ok" or not state.get("windows") or not fresh
                or not 0 <= (datetime.now(UTC) - journal.instant(fresh)).total_seconds() <= 600
                or state.get("overage_enabled") is True
                or not any(t.get("name") == "weekly" for t in state["windows"])
                or any(t.get("reset_at") and journal.instant(t["reset_at"]) <= datetime.now(UTC)
                       for t in state["windows"])):
            return {}
        if any(s["start"][k] != v for k, v in picks[data["families"][role]].items()):
            raise Blocked("續辦選型變動，保留原任務")
        if journal.latest(batch, role)[1] != s:
            raise Blocked("續辦前回執變動")
    remaining = journal.pending(batch, data, retry=True)
    retry = {k: remaining[k] for k in candidates}
    if set(retry.values()) != {2}:
        raise Blocked("續辦次序不符")
    note = dict(checked=slots.now(), wait_seconds=round(wait, 2),
                reason={k: s["failure_kind"] for k, s in candidates.items()})
    slots.write(batch / "automatic-retry.json", note)
    watchdog.notice(f"{batch.parents[1].name}/{batch.name} 已重核退出、回執及額度，只補一次 {'、'.join(retry)}。")
    journal.execute(root, batch, data, work, picks, retry)
    # A provider-specific delay can leave untouched roles behind the retry.
    # Only continue the original queue if every retried role has actually sealed.
    if all(journal.latest(batch, role)[1]["status"] == "ok" for role in retry):
        untouched = {role: n for role, n in remaining.items() if n == 1 and role in todo}
        if untouched:
            journal.limits(root, snapshot(), save=True)
            journal.execute(root, batch, data, work, picks, untouched)
    return note


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--overview", action="store_true", help="加列等待額度、補件與交付")
    args = parser.parse_args()
    try:
        runs = slots.HERE.parent / "runs"
        result = overview(runs) if args.overview else inventory(runs)
        if args.overview:
            announce(result)
        print(json.dumps(result, ensure_ascii=False, indent=2))
    except Exception as exc:
        watchdog.notice(f"待續盤點失敗 {type(exc).__name__}，保留原件，請核對場次與回執。")
        raise SystemExit(2)
