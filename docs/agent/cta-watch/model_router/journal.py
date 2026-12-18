"""Durable attempts and local work estimates. Receipts never include private account fields."""
from __future__ import annotations

import hashlib
import statistics
import threading
from concurrent.futures import ThreadPoolExecutor, wait
from datetime import datetime, timedelta, timezone

import policy
from policy import Blocked, PROVIDERS
from slots import now, read, write, sha
import worker
import watchdog

FILES = {"scope.txt", "queries.json", "record.md", "start.json"}


def update_metrics(runs, *, locked):
    """Local diagnostics are independent of the authoritative routing and release decisions."""
    import sys
    try:
        if runs.parent.parts[-2:] != (".ai", "cta-watch-us3"):
            return
        import metrics
        import slots
        from contextlib import nullcontext
        with nullcontext() if locked else slots.exclusive():
            result = metrics.refresh(runs, write=True)
        if result["issues"] or result["unclassified"]:
            print("ORCA 警示，研究統計有回執或退件原因待核，見 reviews/metrics/index.html", file=sys.stderr)
    except Exception as exc:
        print("ORCA 警示，研究統計未更新，依原回執續查 " + type(exc).__name__, file=sys.stderr)


def instant(text):
    result = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if result.tzinfo is None:
        raise Blocked("時間須含 UTC 或時區偏移")
    return result.astimezone(timezone.utc)


def digest(file):
    return hashlib.sha256(file.read_bytes()).hexdigest()


def verified(folder):
    seal = read(folder / "seal.json")
    if not seal.get("hashes") or (seal["status"] == "ok" and set(seal["hashes"]) != FILES):
        raise Blocked("封存缺件，待核")
    for name, value in seal["hashes"].items():
        if name not in FILES or digest(folder / name) != value:
            raise Blocked("封存內容異動，待核")
    if seal["start"] != read(folder / "start.json"):
        raise Blocked("封存派工條件不一致")
    return seal


def latest(batch, role):
    attempts = sorted((batch / role).glob("try-*"))
    if not attempts:
        return None, None
    folder = attempts[-1]
    if not (folder / "seal.json").is_file():
        raise Blocked(f"{role} 進行中或缺封存，先核對原程序與進度")
    seal = verified(folder)
    if seal["start"]["role"] != role:
        raise Blocked(f"{role} 封存組別異常")
    return folder, seal


def outputs(batch, roles):
    results = {}
    for role in roles:
        folder, seal = latest(batch, role)
        if not seal or seal["status"] != "ok":
            raise Blocked(f"{role} 未完成，不開放後續工作")
        results[role] = (folder / "record.md").read_text(encoding="utf-8")
    return results


def workload(info):
    u = info.get("usage") or {}
    if all(type(u.get(k)) is int for k in ("input_tokens", "output_tokens")):
        if info.get("start", {}).get("provider") == "agy":
            # AGY reports cache reads separately. Its cumulative cached count may
            # exceed input_tokens. Avoid subtracting the same cache read twice.
            return u["input_tokens"] + u["output_tokens"]
        return u["input_tokens"] - (u.get("cached_input_tokens") or 0) + u["output_tokens"]
    return None


def history(runs, tasks, phase):
    """7-day receipts. Median per role and clipped predictions keep single outliers bounded."""
    since = datetime.now(timezone.utc) - timedelta(days=7)
    samples, consumed, rows = {}, dict.fromkeys(PROVIDERS, 0), []
    for path in runs.glob("*-ET*/routing/*/*/try-*/seal.json"):
        if path.stat().st_mtime < since.timestamp():
            continue
        info = verified(path.parent)
        if instant(info["end"]) < since:
            continue
        s = info["start"]
        value = workload(info)
        if value is not None and value > 0 and info["status"] == "ok":
            samples.setdefault(s["task"], []).append(value / s["weight"])
        if info["status"] == "ok" or value is not None:
            rows.append((s, value))
    unit = statistics.median([x for xs in samples.values() for x in xs] or [1])
    for start, v in rows:
        consumed.setdefault(start["provider"], 0)
        consumed[start["provider"]] += v if v is not None else unit * start["weight"]
    costs = {}
    for role, task in tasks.items():
        rate = statistics.median(samples.get(f"{phase}/{role}", [unit]))
        costs[role] = round(task["weight"] * max(.5, min(rate / unit, 2)), 4)
    return samples, consumed, costs


def limits(root, readings, *, save=False):
    """Hold across jobs when rejection was proven. A stale sample cannot clear an unknown reset."""
    path = root / "holds.json"
    holds = read(path) if path.exists() else {}
    prior = dict(holds)
    now_utc = datetime.now(timezone.utc)
    for provider, state in readings.items():
        if state["status"] == "limited" or state.get("overage_enabled") is True:
            holds[provider] = {"observed_at": state.get("observed_at") or now(),
                               "retry_at": state.get("retry_at"),
                               "overage": state.get("overage_enabled") is True}
            if (provider == "claude" and state.get("overage_enabled") is not True
                    and state.get("retry_at") and (state.get("rejected_window") == "fableWeekly"
                    or any(w.get("name") == "fableWeekly" and w.get("used_pct") == 100
                           and w.get("reset_at") == state["retry_at"] for w in state.get("windows", [])))):
                holds[provider]["window"] = "fableWeekly"
        elif provider in holds:
            old = holds[provider]
            reset = old["retry_at"]
            newer = (state["status"] == "ok" and state.get("observed_at")
                     and instant(state["observed_at"]) > instant(old["observed_at"]))
            if old["overage"]:
                ready = newer and state.get("overage_enabled") is False
            else:
                ready = instant(reset) <= now_utc if reset else newer
            if ready:
                del holds[provider]
    if save and prior != holds:
        write(path, holds)
    policy.check_limits(readings)
    blocked = [k for k in holds if k in readings]
    if blocked:
        p = blocked[0]
        raise Blocked(f"{p} 前次限額或付費風險未排除，重置 {holds[p].get('retry_at') or '待核'}，禁止改派")


def plan(batch, phase, tasks, picks, readings, runs, *, save, fable_week=None):
    path = batch / "plan.json"
    hashes = {k: sha(t["text"]) for k, t in tasks.items()}
    inherited = {}
    if fable_week and path.exists() and not read(path).get("fable_week"):
        original = read(path)
        if original["inputs"] != hashes or original["phase"] != phase:
            raise Blocked("舊批次輸入或階段不同，禁止轉接")
        inherited = original["families"]
        path = batch / "plan-astra-agy.json"
    if path.exists():
        data = read(path)
        if data.get("inherited", {}) != inherited or data.get("fable_week") != fable_week:
            raise Blocked("批次授權來源不符")
        if data["inputs"] != hashes or data["phase"] != phase:
            raise Blocked("既有任務範圍或截點不同，請依原計畫續辦")
        for role, item in tasks.items():
            name = data["families"][role]
            if name not in policy.TIERS[item["tier"]] or item.get("fixed") and name != item["prefer"]:
                raise Blocked("既有派工違反分級或獨立性")
        return data
    samples, consumed, costs = history(runs, tasks, phase)
    balance = policy.balance(readings, samples, consumed)
    names = policy.assign(tasks, balance["codex_share"], costs)
    codex = sum(costs[k] for k, n in names.items() if picks[n]["provider"] == "codex")
    data = dict(created=now(), phase=phase, inputs=hashes, families=names, costs=costs,
                balance=balance, codex_planned=round(codex / sum(costs.values()), 4),
                initial_models=picks, before=readings)
    if fable_week:
        data.update(fable_week=fable_week, inherited=inherited)
    if save:
        write(path, data)
    return data


def pending(batch, data, *, retry, save=False):
    todo = {}
    for role, family in data["families"].items():
        allowed = {family, data.get("inherited", {}).get(role, family)}
        attempts = sorted((batch / role).glob("try-*"))
        for previous in attempts[:-1]:
            if verified(previous)["status"] == "ok":
                raise Blocked(f"{role} 已有成功封存，後續嘗試須查明")
        if attempts and not (attempts[-1] / "seal.json").exists() and retry and save:
            last = attempts[-1]
            check = last / "exit-confirmed.json"
            if (check.is_file() and (last / "start.json").is_file()
                    and read(check) == {"start_sha256": digest(last / "start.json"), "exited": True}):
                start = read(last / "start.json")
                if start["input_sha256"] != data["inputs"][role] or start["family"] not in allowed:
                    raise Blocked(f"{role} 中斷的工作範圍不同")
                files = {n: digest(last / n) for n in sorted(FILES) if (last / n).is_file()}
                write(last / "seal.json", dict(status="failed", error="interrupted", end=now(),
                                               start=start, hashes=files))
        folder, seal = latest(batch, role)
        if seal:
            start = seal["start"]
            if start["input_sha256"] != data["inputs"][role] or start["family"] not in allowed:
                raise Blocked(f"{role} 封存與任務不符")
            if seal["status"] == "ok":
                continue
            if not retry:
                raise Blocked(f"{role} 上次受阻，須先查原因再以 --retry 續辦")
            delay = seal.get("retry_after_seconds")
            if delay and instant(seal["end"]) + timedelta(seconds=delay) > datetime.now(timezone.utc):
                raise Blocked(f"{role} 尚未到服務指定的重試時間")
            if seal["status"] == "timeout":
                confirmation = folder / "exit-confirmed.json"
                if (not confirmation.exists() or not seal.get("pid")
                        or read(confirmation) != {"pid": seal["pid"], "exited": True}):
                    raise Blocked(f"{role} 原程序逾時，尚待核實結束")
        todo[role] = 1 if not folder else int(folder.name.split("-")[-1]) + 1
    return todo


def execute(root, batch, data, tasks, picks, todo):
    stop = threading.Event()
    update = threading.Lock()
    monitor = watchdog.Monitor(batch, update)

    def queue(provider):
        consecutive = 0
        for role, number in todo.items():
            family = data["families"][role]
            model = picks[family]
            if model["provider"] != provider or stop.is_set():
                continue
            task = tasks[role]
            folder = batch / role / f"try-{number:04}"
            start = dict(started=now(), stats_schema=1, role=role, task=data["phase"] + "/" + role,
                         family=family, weight=task["weight"], input_sha256=sha(task["text"]),
                         web=task["web"], timeout=worker.TIMEOUT, **model)
            with update:
                folder.mkdir(parents=True, exist_ok=False)
                write(folder / "start.json", start)
            progress = monitor.start(folder, start["started"])
            try:
                info = worker.run_worker(**model, prompt=task["text"], web=task["web"],
                                         directory=folder, progress=progress)
            except Exception as exc:
                stop.set()
                watchdog.notice(f"{monitor.label}/{role} 缺回執，保留未封存工作，請核實原程序。")
                raise Blocked(f"{role} 未取得回執，先查程序狀態 {type(exc).__name__}") from None
            finally:
                monitor.finish(role)
            files = {n: digest(folder / n) for n in sorted(FILES) if (folder / n).is_file()}
            if info["status"] == "ok":
                if set(files) != FILES or task["web"] and not info["query_count"]:
                    info.update(status="failed", error="evidence_or_search_missing")
            if info["status"] == "ok" and task.get("receipt_check"):
                import preflight
                if not preflight.check_return(folder, task["receipt_check"]):
                    info.update(status="failed", error="audit_tail_unverified")
            isolated_failure = (info["status"] == "failed" and info.get("error") == "provider_error"
                                and type(info.get("returncode")) is int and info["returncode"] >= 0
                                and info.get("failure_kind") not in ("permission", "authentication", "quota")
                                and not info.get("incomplete_files") and not info.get("unexpected_category")
                                and (info.get("live_limits") or {}).get("status") != "limited"
                                and (info.get("live_limits") or {}).get("overage_enabled") is not True)
            if info["status"] != "ok" and not isolated_failure:
                stop.set()
            consecutive = consecutive + 1 if isolated_failure else 0
            info.update(end=now(), start=start, hashes=files)
            with update:
                write(folder / "seal.json", info)
            if info["status"] != "ok":
                # Write progress before another provider's potentially long turn finishes.
                import recovery
                with update:
                    checkpoint = recovery.status(batch, data)
                    write(batch / "recovery.json", checkpoint)
                    recovery.alert(checkpoint, role)
            if consecutive >= 2 or (isolated_failure and info.get("retry_after_seconds")):
                break  # Do not drain a failing provider. The other queue may finish.
            if info["status"] == "limited":
                reading = dict(info.get("live_limits") or {})
                reading["status"] = "limited"
                with update:
                    try:
                        limits(root, {provider: reading}, save=True)
                    except Blocked:
                        pass

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(queue, p) for p in dict.fromkeys(picks[data["families"][k]]["provider"] for k in todo)]
        remaining = set(futures)
        while remaining:
            _, remaining = wait(remaining, timeout=watchdog.POLL)
            if remaining:
                monitor.publish()
        for future in futures:
            future.result()


def report(batch, data):
    items, estimates = {}, dict.fromkeys(("codex","agy") if data.get("fable_week") else PROVIDERS, 0)
    for role in data["families"]:
        _, seal = latest(batch, role)
        if not seal:
            items[role] = {"status": "pending"}
            continue
        start = seal["start"]
        items[role] = {k: seal.get(k) for k in ("status", "error", "model_evidence", "observed_model",
                                                "usage", "query_count", "live_limits", "failure_kind",
                                                "progress", "retry_after_seconds", "returncode", "usage_complete")}
        items[role].update({k: start[k] for k in ("provider", "model", "effort")})
        if seal["status"] == "ok":
            estimates.setdefault(start["provider"], 0)
            estimates[start["provider"]] += data["costs"][role]
    return dict(roles=items, completed_weight=estimates,
                pending=[k for k, v in items.items() if v["status"] != "ok"],
                coverage="只統計本批子任務。統籌用量未取得，token 及權重不可視為兩家實際扣額。")
