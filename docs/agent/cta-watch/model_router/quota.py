"""唯讀額度。僅傳回可歸屬本機 CLI 的視窗，不寫入原始回應或帳戶資料。"""

from __future__ import annotations

import json
import math
import os
from pathlib import Path
import queue
import shutil
import subprocess
import threading
from contextlib import suppress
from datetime import datetime, timezone


UTC = timezone.utc
ORCA = "orca.account.list"
CODEX = "codex.account/rateLimits/read"
CLAUDE = "claude.rate_limit_event"
MAX_AGE_SECONDS = 600
WINDOWS = {"session": 300, "weekly": 10080, "monthly": None,
           "fableWeekly": 10080, "opusWeekly": 10080, "sonnetWeekly": 10080}
EVENT_WINDOWS = {"five_hour": "session", "seven_day": "weekly",
                 "seven_day_fable": "fableWeekly", "seven_day_opus": "opusWeekly",
                 "seven_day_sonnet": "sonnetWeekly"}


def resolve_codex() -> Path | None:
    """給工作及額度查詢共用。Windows 不經 cmd / PowerShell 啟動 npm shim。"""
    if os.name != "nt":
        path = shutil.which("codex")
        return Path(path).resolve() if path else None
    for folder in os.get_exec_path():
        root = Path(folder.strip('"'))
        if not root.is_absolute():
            continue
        native = root / "codex.exe"
        if native.is_file():
            return native.resolve()
        if not (root / "codex.cmd").is_file():
            continue
        package = root / "node_modules" / "@openai" / "codex"
        matches = list(package.glob("node_modules/@openai/codex-win32-*/vendor/*/bin/codex.exe"))
        if len(matches) == 1 and matches[0].is_file():
            return matches[0].resolve()
    return None


def _time(value, scale=1):
    if type(value) not in (int, float) or not 0 < value < 253402300799 * scale:
        return None
    try:
        return datetime.fromtimestamp(value / scale, UTC)
    except (ValueError, OverflowError, OSError):
        return None


def _percent(value, maximum=100):
    return type(value) in (int, float) and 0 <= value <= maximum and math.isfinite(value)


def _reading(source, status, reason, at, windows=(), *, enabled=None, retry=None):
    return {"source": source, "status": status, "reason": reason,
            "observed_at": at.isoformat(), "windows": list(windows),
            "overage_enabled": enabled if type(enabled) is bool else None,
            "retry_at": retry.isoformat() if retry else None}


def _window(name, percent, minutes, reset):
    return {"name": name, "used_pct": float(percent), "minutes": minutes,
            "reset_at": reset.isoformat() if reset else None}


def _windows(source, values, at, now, *, enabled=None, rejected=False):
    # ORCA 儲存毫秒，兩個 CLI 使用秒。過期資料不可假設新窗口從 0% 開始。
    windows = []
    retry = []
    invalid = expired = False
    for name, value in values:
        if value is None:
            continue
        if not isinstance(value, dict) or not _percent(value.get("usedPercent")):
            invalid = True
            continue
        minutes = value.get("windowMinutes" if source == ORCA else "windowDurationMins")
        if minutes is not None and (type(minutes) is not int or minutes <= 0):
            invalid = True
            continue
        if source == CODEX:
            name = {300: "session", 10080: "weekly"}.get(minutes, name)
        reset = _time(value.get("resetsAt"), 1000 if source == ORCA else 1)
        if value.get("resetsAt") is not None and reset is None:
            invalid = True
            continue
        if reset and reset <= now:
            expired = True
            continue
        pct = value["usedPercent"]
        windows.append(_window(name, pct, minutes or WINDOWS.get(name), reset))
        if pct >= 100:
            rejected = True
            if reset:
                retry.append(reset)
    if rejected:
        return _reading(source, "limited", "limit_reached", at, windows,
                        enabled=enabled, retry=max(retry, default=None))
    if invalid or expired or not windows:
        return _reading(source, "stale" if expired else "unknown",
                        "expired_window" if expired else "missing_or_invalid_window", at,
                        enabled=enabled)
    return _reading(source, "ok", "reported", at, windows, enabled=enabled)


def _orca(value, provider, now):
    if not isinstance(value, dict) or value.get("provider") != provider:
        return _reading(ORCA, "unknown", "provider_missing", now)
    info = value.get("usageMetadata")
    origin = info.get("readingAccount") if isinstance(info, dict) else None
    # 只接受路由程式直接啟動的 host 系統預設來源，不取受管帳戶資訊。
    if (not isinstance(origin, dict) or origin.get("runtime") != "host"
            or "accountId" not in origin or origin["accountId"] is not None):
        return _reading(ORCA, "unknown", "source_unverified", now)
    at = _time(value.get("updatedAt"), 1000)
    if info.get("failureKind") == "stale-token":
        return _reading(ORCA, "stale", "stale_auth", at or now)
    if not at or (at - now).total_seconds() > 60:
        return _reading(ORCA, "unknown", "invalid_timestamp", now)
    if (now - at).total_seconds() > MAX_AGE_SECONDS:
        return _reading(ORCA, "stale", "old_sample", at)
    if value.get("status") != "ok" or value.get("error") or info.get("failureKind"):
        return _reading(ORCA, "unknown", "unavailable", at)
    extra = value.get("extraUsage")
    enabled = extra.get("isEnabled", extra.get("enabled")) if isinstance(extra, dict) else None
    return _windows(ORCA, [(name, value.get(name)) for name in WINDOWS], at, now,
                    enabled=enabled)


def _codex(response, now):
    data = response.get("rateLimits")
    by_id = response.get("rateLimitsByLimitId")
    if isinstance(by_id, dict) and "codex" in by_id:
        data = by_id["codex"]
    if not isinstance(data, dict) or data.get("limitId") not in ("codex", None):
        return _reading(CODEX, "unknown", "provider_missing", now)
    return _windows(CODEX, [(k, data.get(k)) for k in ("primary", "secondary")],
                    now, now, rejected=bool(data.get("rateLimitReachedType")))


def normalize_claude_event(event):
    """只接收已授權工作的回報，不發出額外推論。利用率為 0..1，缺欄不補零。"""
    if not isinstance(event, dict) or event.get("type") != "rate_limit_event":
        return None
    at = datetime.now(UTC)
    info = event.get("rate_limit_info")
    if not isinstance(info, dict):
        return _reading(CLAUDE, "unknown", "invalid_event", at)
    status = info.get("status")
    code = info.get("errorCode", info.get("error_code"))
    kind = info.get("rateLimitType", info.get("rate_limit_type"))
    key = EVENT_WINDOWS.get(kind, "unspecified") if isinstance(kind, str) else "unspecified"
    enabled = info.get("overageEnabled", info.get("overage_enabled"))
    active = info.get("isUsingOverage") is True or info.get("is_using_overage") is True
    if active or info.get("overageStatus", info.get("overage_status")) in ("allowed", "allowed_warning"):
        enabled = True
    use = info.get("utilization")
    raw_reset = info.get("resetsAt", info.get("resets_at"))
    reset = _time(raw_reset)
    windows = []
    if _percent(use, 1) and kind != "overage" and (raw_reset is None or (reset and reset > at)):
        windows.append(_window(key, use * 100, WINDOWS.get(key), reset))
    if active or status == "rejected" or code == "credits_required" or kind == "overage":
        reason = "overage_active" if active else "limit_reached"
        if code == "credits_required":
            reason = "credits_required"
        record = _reading(CLAUDE, "limited", reason, at, windows, enabled=enabled,
                          retry=reset if reset and reset > at else None)
        if (status == "rejected" and key == "fableWeekly" and reason == "limit_reached"
                and enabled is not True and record["retry_at"]):
            record["rejected_window"] = key
        return record
    if reset and reset <= at:
        return _reading(CLAUDE, "stale", "expired_window", at, enabled=enabled)
    if not windows or status not in ("allowed", "allowed_warning"):
        return _reading(CLAUDE, "unknown", "missing_or_invalid_window", at, enabled=enabled)
    if use == 1:
        return _reading(CLAUDE, "limited", "limit_reached", at, windows,
                        enabled=enabled, retry=reset)
    return _reading(CLAUDE, "ok", status, at, windows, enabled=enabled)


def _rpc(child):
    def send(method, ident, params):
        message = {"method": method, "params": params}
        if ident is not None:
            message["id"] = ident
        child.stdin.write(json.dumps(message).encode() + b"\n")
        child.stdin.flush()

    send("initialize", 1, {"clientInfo": {"name": "cta_router", "title": "CTA", "version": "1.0"},
                           "capabilities": {}})
    for line in child.stdout:
        response = json.loads(line)
        if not isinstance(response, dict):
            continue
        if response.get("id") == 1 and "result" in response:
            send("initialized", None, {})
            send("account/rateLimits/read", 2, {})
        elif response.get("id") in (1, 2):
            return response.get("result")
    return None


def _read(argv, *, rpc=False):
    """限時唯讀，絕不記錄原始 JSON、stderr 或包含輸出的例外。關閉 stdin 讓服務自行退出。"""
    if not argv[0]:
        return {}
    try:
        # account list is local-only and rejects --environment, unlike automations list.
        env = {k: v for k, v in os.environ.items()
               if k.upper() not in {"ORCA_ENVIRONMENT", "ORCA_PAIRING_CODE", "OPENAI_API_KEY",
                                    "ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "CODEX_API_KEY"}}
        child = subprocess.Popen(
            argv, stdin=subprocess.PIPE if rpc else subprocess.DEVNULL,
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            cwd=Path(os.environ.get("PUBLIC", Path.home())), env=env,
        )
    except OSError:
        return {}
    result = queue.Queue(maxsize=1)

    def close_input():
        if child.stdin:
            with suppress(OSError, ValueError):
                child.stdin.close()

    def collect():
        payload = None
        try:
            if rpc:
                payload = _rpc(child)
            else:
                raw = child.communicate()[0]
                if child.returncode == 0:
                    payload = json.loads(raw).get("result", {}).get("rateLimits")
        except (OSError, ValueError, TypeError, AttributeError, RecursionError):
            payload = None
        finally:
            result.put(payload if isinstance(payload, dict) else {})
            close_input()
            child.stdout.close()
            child.wait()

    threading.Thread(target=collect, daemon=True).start()
    try:
        return result.get(timeout=15)
    except queue.Empty:
        close_input()
        return {}


def snapshot() -> dict:
    """優先讀 Codex 原生即時值。ORCA 僅提供足夠新的主機用量，故障不視為額度充足。"""
    orca = _read([shutil.which("orca"), "account", "list", "--json"])
    live = _read([resolve_codex(), "app-server", "--listen", "stdio://"], rpc=True)
    now = datetime.now(UTC)
    codex = _codex(live, now)
    if not live:
        codex = _orca(orca.get("codex"), "codex", now)
    return {"codex": codex, "claude": _orca(orca.get("claude"), "claude", now)}
