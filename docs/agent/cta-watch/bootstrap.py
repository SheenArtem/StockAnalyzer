"""Create a new local CTA workspace from the repository. No network or scheduler operations."""
import argparse
import hashlib
from pathlib import Path
import tempfile

SOURCE = Path(__file__).resolve().parent
ROOT = SOURCE.parents[2]
WATCH = Path(".ai/cta-watch-us3")
GUIDES = ("README.md", "RESTORE.md", "reporting.md", "model_router/README.md", "model_router/preflight.md")
BLANKS = ("calendar.csv", "tw2374.csv", "events.csv", "valuation.csv", "latest.md")
MODULES = ("agy_worker", "journal", "pair", "policy", "quota", "route", "slots", "worker",
           "delivery", "evidence", "preflight", "recovery", "metrics", "metrics_view", "watchdog")


def files():
    for name in GUIDES:
        yield SOURCE / name, name
    for name in BLANKS:
        yield SOURCE / "templates" / name, name
    for stem in MODULES:
        name = f"model_router/{stem}.py"
        yield SOURCE / name, name


def prepare(root, create=False):
    dest = root / WATCH
    if not (root / "AGENTS.md").is_file() or not (root / "docs/agent/cta-research.md").is_file():
        raise ValueError("缺專案指引")
    if dest.resolve() != root.resolve() / WATCH or dest.is_symlink() or dest.parent.is_symlink():
        raise ValueError("拒絕轉向目錄")
    if dest.exists():
        raise FileExistsError("本機目錄已存在，請依 RESTORE.md 比對，不覆寫")
    payload = {}
    for p, name in files():
        if not p.resolve().is_relative_to(SOURCE) or not p.is_file() or p.is_symlink():
            raise ValueError("缺少可信範本 " + name)
        payload[name] = p.read_bytes()
    if not create:
        return len(payload)
    dest.parent.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=dest.parent) as temp:
        staged = Path(temp) / dest.name
        for name, body in payload.items():
            output = staged / name
            output.parent.mkdir(parents=True, exist_ok=True)
            with output.open("xb") as f:
                f.write(body)
            if hashlib.sha256(output.read_bytes()).digest() != hashlib.sha256(body).digest():
                raise OSError("讀回不符 " + name)
        (staged / "runs").mkdir()
        if dest.exists() or dest.is_symlink():
            raise FileExistsError("已有同名工作區")
        staged.rename(dest)
    return len(payload)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--create", action="store_true", help="建立空白本機追蹤結構")
    args = parser.parse_args()
    try:
        count = prepare(ROOT, args.create)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    print(f"{count} 件，" + ("只建立空白結構，待還原及核實" if args.create else "預覽，未寫入"))
