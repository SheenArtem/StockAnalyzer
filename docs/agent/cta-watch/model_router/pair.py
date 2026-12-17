"""The two CTA slots may use Astra + AGY during an exhausted Fable week."""
from __future__ import annotations

from datetime import datetime, timezone
import os
import re
import shutil
import subprocess
import sys

from policy import Blocked, version
import slots

UTC = timezone.utc
LEVELS = ("low", "medium", "high", "xhigh", "max", "ultra")
MODEL = re.compile(r"gemini-(\d{1,3}(?:\.\d{1,3}){0,2})-neon-([a-z]+)")
MINIMUM = "gemini-4-neon-xhigh"


def _dt(text):
    value = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if value.tzinfo is None:
        raise Blocked("額度時區不明")
    return value.astimezone(UTC)


def fable_window(state):
    """Only a measured Fable weekly exhaustion qualifies, not a generic rate limit."""
    if state.get("status") != "limited" or state.get("overage_enabled") is True:
        return None
    for w in state.get("windows", []):
        if (w.get("name") == "fableWeekly" and w.get("minutes") == 10080
                and w.get("used_pct") == 100 and w.get("reset_at")
                and _dt(w["reset_at"]) > datetime.now(UTC)):
            return dict(observed_at=state["observed_at"], until=w["reset_at"],
                        source=state["source"], window="fableWeekly", used_pct=100)
    return None


def select(batch, state, *, save):
    path = slots.HERE / "fable-week.json"
    window = fable_window(state)
    if window and save:
        slots.write(path, window)
    if not window and path.exists():
        old = slots.read(path)
        if (old.get("window") == "fableWeekly" and old.get("used_pct") == 100
                and _dt(old["observed_at"]) <= datetime.now(UTC) < _dt(old["until"])):
            window = old
    for name in ("plan-astra-agy.json", "plan.json"):
        if (batch / name).exists():
            data = slots.read(batch / name)
            if data.get("fable_week"):
                return data["fable_week"]
    if not window:
        # A weekly rejection with a usable timestamp is stronger than a stale account poll.
        holds = slots.HERE / "holds.json"
        saved = slots.read(holds).get("claude", {}) if holds.is_file() else {}
        if saved.get("window") == "fableWeekly" and saved.get("retry_at") and not saved.get("overage"):
            if _dt(saved["retry_at"]) > datetime.now(UTC):
                window = dict(observed_at=saved["observed_at"], until=saved["retry_at"],
                              source="sealed weekly rejection", window="fableWeekly", used_pct=100)
    return window


def _cli(action):
    from pathlib import Path
    native = Path.home() / "AppData/Local/agy/bin/agy.exe"
    exe = str(native) if os.name == "nt" and native.is_file() else shutil.which("agy")
    if not exe or action not in {"models", "usage"}:
        raise Blocked("AGY CLI 不可用")
    from worker import _ENV
    ctx = {k:v for k,v in os.environ.items() if k.upper() in _ENV}
    p = subprocess.Popen([exe, action], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                         stderr=subprocess.DEVNULL, env=ctx, cwd=os.environ.get("PUBLIC"),
                         creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    try:
        out = p.communicate(timeout=45)[0].decode("utf-8")
    except (subprocess.TimeoutExpired, UnicodeError):
        raise Blocked("AGY 型號或用量查詢逾時或不可讀，待核") from None
    if p.returncode:
        raise Blocked("AGY 型號或用量查詢失敗，待核")
    return out.splitlines()


def usage():
    dates = []
    rows = {}
    names = {"Weekly Limit Remaining": ("weekly", 10080),
             "Five Hour Limit Remaining": ("session", 300)}
    for line in _cli("usage"):
        a = line.split("\t")
        if len(a) != 4 or a[0] != "Gemini Models" or a[1] not in names:
            continue
        key, minutes = names[a[1]]
        if key in rows or not re.fullmatch(r"\d{1,3}(?:\.\d+)?%", a[2]):
            raise Blocked("AGY 用量資料衝突")
        pct = 100 - float(a[2][:-1])
        reset = _dt(a[3]) if a[3] else None
        if not 0 <= pct <= 100 or (reset and reset <= datetime.now(UTC)):
            raise Blocked("AGY 用量資料已過期或無效")
        rows[key] = dict(name=key, used_pct=pct, minutes=minutes,
                         reset_at=reset.isoformat() if reset else None)
        if pct == 100:
            dates.append(reset)
    if len(rows) != 2:
        raise Blocked("AGY 未回報 Gemini 週額及五小時用量，待核")
    if rows["weekly"]["used_pct"] == 100 and rows["weekly"]["reset_at"]:
        print("ORCA 警示，AGY 週額用滿，重置 " + rows["weekly"]["reset_at"]
              + "。保留原批次。先核是否需要協作，再依派工指引評估 Opus 可用額度、隔離和適用性。"
                "不得自動替補旗艦或獨立 G。", file=sys.stderr)
    return dict(source="agy usage / Gemini Models", status="limited" if dates else "ok",
                reason="limit_reached" if dates else "reported", observed_at=slots.now(),
                windows=list(rows.values()), overage_enabled=None,
                retry_at=max(dates).isoformat() if dates and all(dates) else None)


def _rank(name):
    m = MODEL.fullmatch(name)
    if not m or m[2] not in LEVELS:
        raise Blocked("AGY 旗艦版本或強度不明，待核")
    return tuple(map(int, m[1].split("."))), LEVELS.index(m[2])


def discover():
    path = slots.HERE / "versions.json"
    prev = slots.read(path) if path.exists() else {}
    rows = slots.orca("agent", "models", "--agent", "codex")["models"]
    astra = [(version("astra", r["id"]),r) for r in rows
             if version("astra",r["id"]) and r.get("resolvedModel",r["id"]) in (r["id"],None)]
    if not astra:
        raise Blocked("無法取得 Astra 旗艦")
    ver, row = max(astra, key=lambda p:p[0])
    last = version("astra", prev.get("astra", "gpt-6.3-astra"))
    if (not last or ver < max(last,(6,3)) or "ultra" not in {q["value"] for q in row["efforts"]}):
        raise Blocked("Astra 版本或 ultra 不符")
    names = {line.split("\t")[0] for line in _cli("models") if "\t" in line}
    valid = [k for k in names if MODEL.fullmatch(k)]
    if not valid:
        raise Blocked("AGY 未提供可核實的 Gemini Neon 旗艦")
    neon = max(valid,key=_rank)
    rank, level = _rank(neon)
    old = _rank(prev.get("neon",MINIMUM))
    if rank < max(old[0],(4,)) or level < max(old[1], LEVELS.index("xhigh")):
        raise Blocked("AGY 型號或最高推理強度倒退")
    if any(re.fullmatch(r"gemini-[\d.]+-[a-z]+-(?:high|xhigh|max|ultra)", k)
           and (tuple(map(int,k.split("-")[1].split("."))) > rank or
                k.split("-")[2] not in {"hydrogen","neon","carbon"}) for k in names):
        raise Blocked("AGY 出現未知新旗艦，先核實等級")
    picks = dict(astra=dict(provider="codex",model=row["id"],effort="ultra"),
                 neon=dict(provider="agy",model=neon,effort=LEVELS[level]))
    notes = ["Fable 週額已滿，依兩場授權使用 Astra 與 AGY 最高強度，保留原查核截點。"]
    for k,v in picks.items():
        if k in prev and v["model"] != prev[k]:
            notes.append(k+" 升版至 "+v["model"])
    return picks, notes


def tasks(work):
    return {k:dict(spec,tier="pair",prefer="neon" if k in ("G","MACRO","B","F","TW","C") else "astra")
            for k,spec in work.items()}
