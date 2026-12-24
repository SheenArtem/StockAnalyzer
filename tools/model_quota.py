"""唯讀訂閱額度與可調工作量。只查用量，不選型、不派工、不保存帳戶回應。"""

import argparse
from datetime import datetime, timedelta, timezone
import json
import math
import os
from pathlib import Path
import re
import shutil
import subprocess


UTC = timezone.utc
WEEK_LIMIT = 85
PROVIDERS = ("codex", "claude", "gemini")
WEEK, SESSION = 10080, 300
MAX_AGE = timedelta(minutes=10)


def _query(program, *args):
    """只執行用量查詢。逾時不終止程序，原始輸出與錯誤不寫入紀錄。"""
    if os.name == "nt":
        # Windows 可能先搜尋工作目錄。只接受主機已安裝的查詢工具。
        base = Path(os.environ["LOCALAPPDATA"])
        exe = base / {"orca": "Programs/orca/resources/bin/orca.exe", "agy": "agy/bin/agy.exe"}[program]
        if not exe.is_file():
            exe = shutil.which(program + ".exe", path=os.environ.get("PATH", ""))
            if exe and Path(exe).parent.resolve() == Path.cwd():
                raise OSError
    else:
        exe = shutil.which(program)
    if not exe or not Path(exe).is_absolute():
        raise OSError
    allowed = {"PATH", "HOME", "USERPROFILE", "APPDATA", "LOCALAPPDATA", "TEMP", "TMP",
               "SYSTEMROOT", "WINDIR", "HOMEDRIVE", "HOMEPATH", "PROGRAMDATA", "LANG"}
    child = subprocess.Popen(
        [exe, *args], cwd=Path.home(), stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL, env={k: v for k, v in os.environ.items() if k.upper() in allowed},
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
    )
    out, _ = child.communicate(timeout=30)
    if child.returncode:
        raise OSError
    return out.decode("utf-8")


def _ms(value):
    if type(value) not in (float, int) or not 0 < value < 253402300799000:
        raise ValueError
    return datetime.fromtimestamp(value / 1000, UTC)


def _window(used, reset, minutes, now):
    if type(used) not in (float, int) or not 0 <= used <= 100 or not math.isfinite(used):
        raise ValueError
    if reset is not None:
        if reset.tzinfo is None or not now < reset <= now + timedelta(minutes=minutes, seconds=60):
            raise ValueError
        reset = reset.astimezone(UTC).isoformat()
    return {"used_pct": used, "reset_at": reset}


def _orca_window(raw, minutes, now):
    if raw["windowMinutes"] != minutes:
        raise ValueError
    reset = raw.get("resetsAt")
    return _window(raw["usedPercent"], _ms(reset) if reset is not None else None, minutes, now)


def _orca(row, provider, pool, now):
    meta = row["usageMetadata"]
    origin = meta["readingAccount"]
    observed = _ms(row["updatedAt"])
    if (row["provider"] != provider or origin["runtime"] != "host" or origin["accountId"] is not None
            or meta.get("attemptedAccount", origin) != origin or meta.get("failureKind")
            or row["status"] != "ok" or row.get("error")
            or not -timedelta(seconds=60) <= now - observed <= MAX_AGE):
        raise ValueError
    result = {"observed_at": observed.isoformat()}
    # Codex 部分方案明列 session=null。欄位遺失或其他服務缺短窗仍待核。
    short = row["session"]
    if short is not None or provider != "codex":
        result["session"] = _orca_window(short, SESSION, now)
    else:
        result["session"] = None
    if result["session"] and result["session"]["used_pct"] == 100:
        return result  # 短窗已滿時不依賴週額或重置時刻。
    extra = row.get("extraUsage")
    if extra is not None and extra.get("isEnabled", extra.get("enabled")) is not False:
        raise ValueError
    result["weekly"] = _orca_window(row["weekly"], WEEK, now)
    if pool and result["weekly"]["used_pct"] < WEEK_LIMIT:
        result[pool] = _orca_window(row[pool], WEEK, now)
    return result


def _gemini(raw, now):
    names = {"Weekly Limit Remaining": "weekly", "Five Hour Limit Remaining": "session"}
    fields = {}
    for line in raw.splitlines():
        cells = line.split("\t")
        if len(cells) < 2 or cells[0] != "Gemini Models" or cells[1] not in names:
            continue
        fields.setdefault(names[cells[1]], []).append(cells)
    result = {"observed_at": now.isoformat()}
    for key, minutes in (("session", SESSION), ("weekly", WEEK)):
        if len(fields[key]) != 1:
            raise ValueError
        cells = fields[key][0]
        if len(cells) != 4 or not re.fullmatch(r"\d{1,3}(?:\.\d+)?%", cells[2]):
            raise ValueError
        reset = datetime.fromisoformat(cells[3].replace("Z", "+00:00")) if cells[3] else None
        result[key] = _window(100 - float(cells[2][:-1]), reset, minutes, now)
        if key == "session" and result[key]["used_pct"] == 100:
            break
    return result


def _budget(result, now, pool=None):
    short = result["session"]
    if short and short["used_pct"] == 100:
        return "session_takeover", 0
    weeks = [result["weekly"]]
    if pool and weeks[0]["used_pct"] < WEEK_LIMIT:
        weeks.append(result[pool])
    if any(w["used_pct"] >= WEEK_LIMIT for w in weeks):
        return "weekly_stop", 0
    if short and not short["reset_at"]:
        raise ValueError

    # 最後一天只剩當期的餘裕，不能將幾分鐘的餘額放大成一天的額度。
    def per_day(w):
        days = (datetime.fromisoformat(w["reset_at"]) - now).total_seconds() / 86400
        return (WEEK_LIMIT - w["used_pct"]) / max(1, days)

    return "available", min(per_day(w) for w in weeks)


def snapshot(providers, claude_pool=None):
    """每次重新查詢。只在同次、同級、已獲授權的候選集合內換算相對比重。"""
    rows = {}
    limits = {}
    if set(providers) & {"codex", "claude"}:
        try:
            limits = json.loads(_query("orca", "account", "list", "--json"))["result"]["rateLimits"]
        except (OSError, ValueError, KeyError, TypeError, subprocess.TimeoutExpired):
            limits = {}
    agy = ""
    if "gemini" in providers:
        try:
            agy = _query("agy", "usage")
        except (OSError, KeyError, UnicodeError, subprocess.TimeoutExpired):
            agy = ""
    now = datetime.now(UTC)
    weights = {}
    for name in providers:
        pool = claude_pool if name == "claude" else None
        try:
            data = _gemini(agy, now) if name == "gemini" else _orca(limits[name], name, pool, now)
            status, daily = _budget(data, now, pool)
            short = data["session"]
            weights[name] = daily * (1 - short["used_pct"] / 100 if short else 1)
            rows[name] = dict(data, status=status, daily_points=round(daily, 4))
        except (KeyError, TypeError, ValueError, AttributeError, OverflowError, OSError):
            rows[name] = {"status": "unknown", "daily_points": None}
            weights[name] = 0
    total = sum(weights.values())
    for name, weight in weights.items():
        rows[name]["share_pct"] = round(100 * weight / total, 2) if total else 0
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("providers", nargs="+", choices=PROVIDERS, help="只列已獲授權的候選供應商")
    parser.add_argument("--claude-pool", choices=("fableWeekly", "opusWeekly", "sonnetWeekly"),
                        help="另檢查已確認適用的模型週窗。缺值時該候選待核")
    args = parser.parse_args()
    rows = snapshot(args.providers, args.claude_pool)
    print(json.dumps(rows, ensure_ascii=False))
    return 2 if any(r["status"] == "unknown" for r in rows.values()) else 0


if __name__ == "__main__":
    raise SystemExit(main())
