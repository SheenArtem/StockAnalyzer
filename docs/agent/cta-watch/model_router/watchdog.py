"""In-process progress for the two CTA queues. A heartbeat never implies permission to retry."""
from datetime import datetime, timezone
import sys
import threading

import slots

POLL = 30
SILENT = 15 * 60
STALE = 3 * POLL
UTC = timezone.utc


def notice(message):
    # Keep stdout a single JSON document even when the two queues fail together.
    try:
        print("ORCA 警示，" + message, file=sys.stderr, flush=True)
    except (OSError, UnicodeError):
        # A disconnected parent must not prevent the child from sealing its result.
        pass


def stamp(value):
    date = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if date.tzinfo is None:
        raise ValueError("missing offset")
    return date.astimezone(UTC)


def seconds(at, value):
    return max(0, int((at - stamp(value)).total_seconds()))


def active(batch, folder, at):
    """Read only. Distinguish an obsolete heartbeat, quiet CLI, and unsealed attempt."""
    start = folder / "start.json"
    since = slots.read(start)["started"] if start.is_file() else None
    result = dict(status="unsealed", state="未封存，程序待核", started=since,
                  elapsed_seconds=seconds(at, since) if since else None,
                  action="核實原程序及退出證明，禁止自動重送")
    path = batch / "monitor.json"
    if not since or not path.is_file():
        return result
    monitor = slots.read(path)
    row = monitor["roles"].get(folder.parent.name)
    if not row or row["attempt"] != folder.name or row["started"] != since:
        return result
    checked, event = monitor["checked"], row["last_event"]
    if not stamp(since) <= stamp(event) <= stamp(checked) <= at:
        return result
    age = seconds(at, checked)
    quiet = seconds(at, event)
    result.update(heartbeat_seconds=age, quiet_seconds=quiet, queries=row["queries"], pid=row["pid"])
    if age >= STALE:
        result["state"] = "監測中斷，程序待核"
    elif quiet >= SILENT:
        result.update(state="長時間無新輸出", action="先核程序與輸出，保留原時限，禁止重派")
    else:
        result.update(state="執行中" if row["pid"] else "啟動中", action="保留原程序，禁止重派")
    return result


class Monitor:
    """Keep disk writes off the stream thread. Serialize snapshots with receipt checkpoints."""
    def __init__(self, batch, publication_lock=None):
        self.batch = batch
        self.label = f"{batch.parents[1].name}/{batch.name}"
        self.lock = threading.Lock()
        self.publication = publication_lock or threading.Lock()
        self.rows = {}
        self.warned = set()
        self.write_failed = False

    def start(self, folder, when):
        role = folder.parent.name
        row = dict(attempt=folder.name, started=when, last_event=when, pid=None, queries=0)
        with self.lock:
            self.rows[role] = row
        self.publish()

        def progress(pid, queries):
            # No file I/O, provider text, account fields or query contents on the stream thread.
            with self.lock:
                row.update(last_event=slots.now(), pid=pid, queries=queries)
        return progress

    def finish(self, role):
        with self.lock:
            self.rows.pop(role, None)
        self.publish()

    def publish(self):
        alerts = []
        with self.publication:
            with self.lock:
                checked = slots.now()
                rows = {k: v.copy() for k, v in self.rows.items()}
            at = stamp(checked)
            for role, row in rows.items():
                age = seconds(at, row["last_event"])
                if age < SILENT:
                    self.warned.discard(role)
                elif role not in self.warned:
                    alerts.append(f"{self.label}/{role} 已 {age} 秒無新輸出，已見 {row['queries']} 筆查詢。"
                                  f"請查原程序，{POLL} 秒後再核狀態，未證實退出不可重送。")
                    self.warned.add(role)
            try:
                slots.write(self.batch / "monitor.json", dict(checked=checked, roles=rows))
                self.write_failed = False
            except OSError as exc:
                if not self.write_failed:
                    alerts.append(f"{self.label}/monitor.json 寫入失敗 {type(exc).__name__}，請核對原回執。")
                self.write_failed = True
        for message in alerts:
            notice(message)
