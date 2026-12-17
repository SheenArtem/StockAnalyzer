"""Allowlisted ORCA launcher edits. Other jobs and schedule fields never enter edit argv."""
from __future__ import annotations

import copy
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
from datetime import datetime, timezone
from contextlib import contextmanager

from policy import Blocked, PROVIDERS, catalog, version

HERE = Path(__file__).resolve().parent
# Job identifiers and prompt digests are private. Load only the local activation receipt.
TRIGGERS = {"ET0945": "45 9 * * 1-5", "ET1845": "45 18 * * *"}
SLOTS = {key: (None, cron, None) for key, cron in TRIGGERS.items()}


def restored_slots(path):
    try:
        if path.is_symlink() or not path.is_file():
            raise ValueError()
        jobs = read(path)["jobs"]
        if set(jobs) != set(TRIGGERS):
            raise ValueError()
        result = {}
        for key, cron in TRIGGERS.items():
            row = jobs[key]
            ident, digest = row["id"], row["original_sha256"]
            if (not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{1,127}", ident)
                    or not re.fullmatch("[0-9a-f]{64}", digest)
                    or not re.fullmatch("[0-9a-f]{64}", row["active_sha256"])
                    or row["timezone"] != "America/New_York" or row["rrule"] != cron
                    or row["other_fields_unchanged"] is not True):
                raise ValueError()
            result[key] = (ident, cron, digest)
        if len({v[0] for v in result.values()}) != len(TRIGGERS):
            raise ValueError()
        return result
    except (OSError, ValueError, KeyError, TypeError):
        raise Blocked("未還原或無法核實本機 activation.json，禁止派工或編輯排程") from None


def restore():
    if HERE.parent.name != "cta-watch-us3" or HERE.parent.parent.name != ".ai":
        raise Blocked("只能從還原後的本機追蹤目錄派工")
    base = HERE.parent
    for name in ("calendar.csv", "tw2374.csv", "latest.md"):
        source = base / name
        if not source.is_file() or source.is_symlink():
            raise Blocked("缺追蹤狀態，先依 RESTORE.md 核對")
        data = source.read_text(encoding="utf-8-sig")
        if len(data.strip().splitlines()) < 2 or "尚未還原追蹤狀態" in data:
            raise Blocked("空白追蹤結構不可派工")
    SLOTS.update(restored_slots(HERE / "activation.json"))


OLD = "依 docs/agent/llm-usage.md 採 Astra ultra，重大觸發可並行 Fable max，遵守盲查隔離及額度。"
NEW = (
    "使用者僅授權這兩場依 .ai/cta-watch-us3/model_router/README.md 分級派工，"
    "優先於 docs/agent/llm-usage.md 的固定型號與分工，其他規範照舊。"
    "本場 {slot} 先查漏同步、進行中與未決，讀該指引，用同一場次代號實際執行 "
    "python -B .ai/cta-watch-us3/model_router/route.py daily --run <本場UTC戳記>-{slot} --execute ，"
    "依回執續辦。正式觸發逐檔另跑 blind、matrix、audit，隔離封存，旗艦重核判斷。"
    "禁止子任務再委派。限額留待重置，不改派。回報雙方實際型號、用量依據、缺口、升版及未完成項。"
)
BAN = "改規範、改排程及在 StockAnalyzer"
SCOPED = "改規範、改排程（僅允許派工器驗證新版後同步這兩場後續啟動的旗艦參數）及在 StockAnalyzer"


def now():
    return datetime.now(timezone.utc).isoformat()


def sha(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def read(path):
    return json.loads(path.read_text(encoding="utf-8"))


def write(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name(path.name + f".{os.getpid()}.tmp")
    with temp.open("x", encoding="utf-8", newline="\n") as f:
        json.dump(value, f, ensure_ascii=False, indent=2, allow_nan=False)
        f.write("\n")
    temp.replace(path)


@contextmanager
def exclusive():
    import msvcrt
    with (HERE / "active.lock").open("a+b") as file:
        file.seek(0)
        try:
            msvcrt.locking(file.fileno(), msvcrt.LK_NBLCK, 1)
        except OSError:
            raise Blocked("派工器執行中，查既有進度，禁止重複啟動") from None
        yield  # close releases lock even if the parent exits unexpectedly


def orca(*args):
    if args[:2] == ("automations", "edit"):
        if (len(args) != 4 or args[2] not in {x[0] for x in SLOTS.values()} or not args[2]
                or not re.fullmatch(r"--extra-agent-args=--model gpt-[0-9.]+-astra -c model_reasoning_effort=ultra", args[3])):
            raise Blocked("僅可同步經驗證的後續 Astra 啟動參數")
    exe = shutil.which("orca.exe")
    if not exe:
        raise Blocked("本機 ORCA CLI 不可用")
    try:
        result = subprocess.run([exe, *args, "--environment", "local", "--json"],
                                capture_output=True, stdin=subprocess.DEVNULL,
                                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        payload = json.loads(result.stdout)
        if result.returncode == 0 and payload.get("ok") is True:
            return payload["result"]
    except (OSError, ValueError, AttributeError, KeyError):
        pass
    raise Blocked("ORCA 未確認操作成功，重讀兩場狀態，勿重複送出")


def discover():
    path = HERE / "versions.json"
    previous = read(path) if path.exists() else {}
    rows = {p: orca("agent", "models", "--agent", p)["models"] for p in PROVIDERS}
    return catalog(rows, previous)


def remember(picks):
    path = HERE / "versions.json"
    values = read(path) if path.exists() else {}
    values.update({f: p["model"] for f, p in picks.items()})
    write(path, values)


def jobs():
    if any(not v[0] for v in SLOTS.values()):
        raise Blocked("缺既有兩場綁定")
    items = orca("automations", "list")["automations"]
    found = {}
    for slot, (ident, _, _) in SLOTS.items():
        matches = [item for item in items if item["id"] == ident]
        if len(matches) != 1:
            raise Blocked(f"{slot} 場次 ID 缺失或重複")
        found[slot] = matches[0]
    return found


def validate(slot, job, *, install=False):
    ident, trigger, digest = SLOTS[slot]
    prompt = job["prompt"]
    clause = NEW.format(slot=slot)
    if (job["id"] != ident or job["rrule"] != trigger or job["timezone"] != "America/New_York"
            or job["enabled"] is not True or job["agentId"] != "codex"
            or job["workspaceMode"] != "existing" or job["reuseSession"] is not False
            or job["precheck"] is not None or job["launchSetup"] != {"extraAgentArgs": job["extraAgentArgs"]}):
        raise Blocked(f"{slot} 原排程或啟動條件有變，保留現況待核")
    if prompt.count(clause) == 1 and prompt.count(SCOPED) == 1:
        original = prompt.replace(clause, OLD).replace(SCOPED, BAN)
    elif install and prompt.count(OLD) == 1 and prompt.count(BAN) == 1:
        original = prompt
    else:
        raise Blocked(f"{slot} 尚未啟用或指示有變，禁止覆寫")
    if sha(original) != digest:
        raise Blocked(f"{slot} 與授權時的指示不同，禁止覆寫")
    args = re.fullmatch(r"--model (\S+) -c model_reasoning_effort=ultra", job["extraAgentArgs"])
    if not args or not version("astra", args[1]):
        raise Blocked(f"{slot} 旗艦參數不符")
    return args[1]


def state(job):
    return {k: v for k, v in job.items() if k != "updatedAt"}


def proposed(slot, job, lead, *, install):
    model = validate(slot, job, install=install)
    after = copy.deepcopy(job)
    edit = []
    if install and OLD in job["prompt"]:
        after["prompt"] = job["prompt"].replace(OLD, NEW.format(slot=slot)).replace(BAN, SCOPED)
        edit += ["--prompt", after["prompt"]]
    if (lead["effort"] != "ultra" or not version("astra", lead["model"])
            or version("astra", lead["model"]) < version("astra", model)):
        raise Blocked(f"{slot} 無法安全同步旗艦")
    if model != lead["model"] and not install:
        value = f"--model {lead['model']} -c model_reasoning_effort=ultra"
        after["extraAgentArgs"] = after["launchSetup"]["extraAgentArgs"] = value
        edit.append("--extra-agent-args=" + value)
    validate(slot, after)
    return after, edit


def sync(lead, *, install=False):
    before = jobs()
    plan = {k: proposed(k, v, lead, install=install) for k, v in before.items()}
    for key, (after, args) in plan.items():
        if args:
            if state(jobs()[key]) != state(before[key]):
                raise Blocked(f"{key} 同步前狀態變更，停止寫入")
            orca("automations", "edit", SLOTS[key][0], *args)
            if state(jobs()[key]) != state(after):
                raise Blocked(f"{key} 啟動指示讀回有差異，停止並待核")
    actual = jobs()
    audit = {}
    for k, job in actual.items():
        if state(job) != state(plan[k][0]):
            raise Blocked(f"{k} 最終讀回有差異，請查兩場")
        audit[k] = dict(id=job["id"], timezone=job["timezone"], rrule=job["rrule"],
                        nextRunAt=job["nextRunAt"], model=validate(k, job),
                        original_sha256=SLOTS[k][2], active_sha256=sha(job["prompt"]),
                        previous_args=before[k]["extraAgentArgs"], active_args=job["extraAgentArgs"],
                        edited=bool(plan[k][1]), other_fields_unchanged=True)
    if any(item["edited"] for item in audit.values()):
        name = "activation" if install else "upgrade-" + lead["model"]
        write(HERE / (name + ".json"), {"verified_at": now(), "jobs": audit})
    return audit


if __name__ == "__main__":
    raise SystemExit("換機僅還原兩場既有綁定，禁止啟用或修改指示")
