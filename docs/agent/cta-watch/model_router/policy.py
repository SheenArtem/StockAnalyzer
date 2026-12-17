"""Pure model selection and workload planning for the two CTA sessions."""
from __future__ import annotations

import itertools
import re

PROVIDERS = ("codex", "claude")
# Initial verified lower bounds, never a fallback for an unreadable catalog.
BASE = {
    "astra": ("codex", "gpt-6.3-astra", "ultra"),
    "sol": ("codex", "gpt-6.2-sol", "high"),
    "fable": ("claude", "claude-fable-5-2", "max"),
    "opus": ("claude", "claude-opus-5-5", "max"),
    "sonnet": ("claude", "claude-sonnet-5-5", "xhigh"),
}
TIERS = {"pair": ("astra", "neon"), "lead": ("astra", "fable"), "research": ("sol", "opus"),
         "extract": ("sol", "sonnet")}


class Blocked(RuntimeError):
    """Only pass operator-safe text."""


def version(family, model):
    if family not in BASE or not isinstance(model, str):
        return ()
    if BASE[family][0] == "codex":
        match = re.fullmatch(r"gpt-(\d{1,3}(?:\.\d{1,3}){0,2})-" + family, model, re.ASCII)
    else:
        match = re.fullmatch(r"claude-" + family + r"-(\d{1,3}(?:-\d{1,3}){0,2})", model, re.ASCII)
    if not match:
        return ()
    return tuple(map(int, re.split(r"[.-]", match[1])))


def catalog(rows, previous=None):
    picks, notes = {}, []
    for family, (provider, base, effort) in BASE.items():
        candidates = {}
        for row in rows.get(provider, []):
            name = row.get("id", "")
            target = row.get("resolvedModel") or name
            if name != target and name != family:
                continue
            key = version(family, target)
            if key:
                levels = {e.get("value") for e in row.get("efforts") or []}
                if key in candidates and candidates[key] != (target, levels):
                    raise Blocked(f"{family} 型號或推理級別清單衝突")
                candidates[key] = target, levels
        last = version(family, (previous or {}).get(family, base))
        if not last or not candidates or max(candidates) < max(last, version(family, base)):
            raise Blocked(f"{family} 最新型號缺失或版本倒退，待核")
        name, levels = candidates[max(candidates)]
        if effort not in levels:
            raise Blocked(f"{name} 未提供 {effort}，停止派工")
        if family == "fable" and "ultra" in levels:
            raise Blocked("Fable 出現 ultra，須先核實本機 Claude CLI 支援")
        if family in ("astra", "fable") and any(
            v not in {"low", "medium", "high", "xhigh", "max", "ultra", "persistent", "minimal", "none"}
            for v in levels
        ):
            raise Blocked(f"{family} 出現待核對的推理級別")
        picks[family] = dict(provider=provider, model=name, effort=effort)
        if max(candidates) > last:
            notes.append(f"{family} 升版至 {name}")
    for provider in PROVIDERS:
        for row in rows[provider]:
            name = row["id"]
            if name in BASE or any(version(f, name) for f in BASE):
                continue
            if re.match(r"^(gpt-[0-9.]+-(luna|terra)$|claude-haiku-|haiku$)", name):
                continue
            if re.fullmatch("[A-Za-z0-9.-]{1,60}", name):
                notes.append(f"{name} 不屬已核准的正式版本，待辨識")
    return picks, notes


def check_limits(snapshot):
    for provider in (*PROVIDERS, "agy"):
        state = snapshot.get(provider, {})
        if state.get("overage_enabled") is True:
            raise Blocked(f"{provider} 偵測到額外付費用量，停派待核")
        if state.get("status") == "limited" or any(
            w["used_pct"] >= 100 for w in state.get("windows", []) if state.get("status") == "ok"
        ):
            raise Blocked(f"{provider} 限額，等重置 {state.get('retry_at') or '時間待核'}，禁止改派")


def balance(snapshot, history, consumed):
    """Prefer the same plan window on both providers. Never subtract stale readings."""
    check_limits(snapshot)
    current = {}
    other = "agy" if "agy" in snapshot else "claude"
    active = ("codex", other)
    for provider in active:
        state = snapshot.get(provider, {})
        current[provider] = {w["name"]: w["used_pct"] for w in state.get("windows", [])
                             if state.get("status") == "ok"
                             and (w["name"], w["minutes"]) in {("weekly", 10080), ("session", 300)}}
    common = current["codex"].keys() & current[other].keys()
    basis = "weekly" if "weekly" in common else "session" if "session" in common else "estimated"
    if "session" in common and max(v["session"] for v in current.values()) >= 85:
        basis = "session"
    if basis == "estimated":
        total = sum(consumed.get(k, 0) for k in active)
        used = {p: 100 * consumed.get(p, 0) / total for p in active} if total else {}
    else:
        used = {p: current[p][basis] for p in active}
    gap = used.get("codex", 0) - used.get(other, 0)
    correction = 0
    if abs(gap) > 10:
        correction = (1 if gap > 0 else -1) * min(.25, max(.125, abs(gap) / 150))
    return dict(basis=basis, used_pct=used if basis != "estimated" else {},
                estimated_work_pct=used if basis == "estimated" else {},
                history_samples=sum(len(x) for x in history.values()), gap_points=round(gap, 3),
                codex_share=round(.5 - correction, 4), **{other + "_share": round(.5 + correction, 4)})


def assign(tasks, share, weights):
    """Exhaustively fit at most eight indivisible roles, with deterministic tie-breaking."""
    options = []
    for task in tasks.values():
        tier = TIERS[task["tier"]]
        if task["prefer"] not in tier:
            raise Blocked("角色與分級不一致")
        options.append([task["prefer"]] if task.get("fixed") else tier)
    costs = [weights.get(k, t["weight"]) for k, t in tasks.items()]
    best = None
    for choice in itertools.product(*options):
        c = sum(cost for cost, name in zip(costs, choice) if name != "neon" and BASE[name][0] == "codex")
        if len(tasks) > 1 and c in (0, sum(costs)):
            continue
        distance = abs(c / sum(costs) - share)
        changes = sum(name != task["prefer"] for name, task in zip(choice, tasks.values()))
        score = (round(distance, 4) + changes * .012, changes, choice)
        if best is None or score < best:
            best = score
    if not best:
        raise Blocked("無法滿足分工及隔離條件")
    return dict(zip(tasks, best[-1]))
