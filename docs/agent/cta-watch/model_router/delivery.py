"""Offline evidence and publication checks. No network calls, commits, uploads or extraction."""
import argparse
import csv
import hashlib
import io
import json
from pathlib import Path, PurePosixPath
import re
import zipfile

import slots
import worker
from policy import Blocked
from evidence import require

SESSION = re.compile(rb"(?i)(?:%3b|;)jsessionid(?:=|%3d)[\w.-]+")
PRIVATE = re.compile(rb"(?i)jsessionid|[?&](?:email|auth|token|signature|sig|session|access_token|api_key)=")
HOST = "https://sheenartem.github.io/sa-reports/"


def sha(data):
    return hashlib.sha256(data).hexdigest()


def clean_manifest(raw):
    """Preserve bytes including BOM and CRLF. Permit only a URL-local session suffix removal."""
    clean = SESSION.sub(b"", raw)
    require(not PRIVATE.search(clean) and not worker._PRIVATE.search(clean.decode("utf-8-sig")),
            "來源清單含待人工核對的私有欄位")

    def table(data):
        return list(csv.reader(io.StringIO(data.decode("utf-8-sig"), newline=""), strict=True))

    original, filtered = table(raw), table(clean)
    require(len(original) == len(filtered) >= 2 and original[0] == filtered[0],
            "來源表頭或筆數異動")
    changed = []
    for i, (row, out) in enumerate(zip(original[1:], filtered[1:]), 2):
        require(len(row) == len(out) == len(original[0]), "來源欄數異動")
        for key, x, y in zip(original[0], row, out):
            if x == y:
                continue
            require(key.strip().lower() in ("url", "網址", "原件網址") and x.startswith(("https://", "http://"))
                    and SESSION.sub(b"", x.encode()).decode() == y, "清單出現非預期差異")
            changed.append(i)
    return clean, dict(raw=sha(raw), packaged=sha(clean), rows=len(filtered)-1, changed=changed)


def bundle(archive, source):
    cleaned, info = clean_manifest(source.read_bytes())
    with zipfile.ZipFile(archive) as z:
        names = z.namelist()
        require(len(names) == len({n.casefold() for n in names}), "證據包重名")
        require("SHA256SUMS.txt" in names and "sources.csv" in names, "缺封裝清單")
        signed = {}
        for line in z.read("SHA256SUMS.txt").decode("utf-8-sig").splitlines():
            m = re.fullmatch(r"([0-9a-f]{64})  (.+)", line)
            require(m and m[2] not in signed and not PurePosixPath(m[2]).is_absolute()
                    and ".." not in PurePosixPath(m[2]).parts and not re.search(r"[:\\]", m[2]),
                    "校驗清單格式或路徑不符")
            signed[m[2]] = m[1]
        require(set(signed) == set(names)-{"SHA256SUMS.txt"}, "封裝缺件或多件")
        for name, digest in signed.items():
            with z.open(name) as f:
                require(hashlib.file_digest(f, "sha256").hexdigest() == digest, "封裝內容雜湊異動")
        require(cleaned == z.read("sources.csv"), "封裝來源清單與預期去識別版本不符")
        if "manifest-check.json" in signed:
            proof = json.loads(z.read("manifest-check.json"))
            require(all(proof[k] == info[k] for k in ("raw", "packaged")), "清單回執不符")
    return dict(entries=len(names), manifest=info)


def publication(d5, pushed=None, public=None):
    """Verify matching readback receipts. A missing public proof never warrants re-pushing."""
    require(d5.get("ok") is True and d5["row"]["report_id"] == d5["rid"]
            and isinstance(d5["row"].get("ticker"), str) and d5["row"]["ticker"].strip()
            and re.fullmatch(r"[a-zA-Z0-9_-]+", d5["rid"]), "缺有效本機 D5")
    if not pushed:
        return "本機已驗收，先查遠端"
    rid = d5["rid"]
    expected = {"cta/" + rid + ext: d5["files"][rid+ext] for ext in (".html", ".pdf")}
    require(re.fullmatch(r"[0-9a-f]{40}", pushed["commit"]) and pushed["remote"] == expected
            and set(pushed["paths"]) <= set(expected) | {"index.html"}
            and all(re.fullmatch("[0-9a-f]{64}", x) for x in [*expected.values(), pushed["index"]]),
            "遠端版次、雜湊或路徑有衝突，禁止覆蓋")
    waiting = "已推送，待驗證。只查原始網址與部署，不重推"
    if not public or not public.get("verified") or public.get("commit") != pushed["commit"]:
        return waiting
    expected[""] = pushed["index"]
    rows = public["rows"]
    if len(rows) != 3 or {x["path"] for x in rows} != set(expected):
        return waiting
    for row in rows:
        key = row["path"]
        if (row["url"] != HOST + key or row.get("redirect") or row["status"] != 200
                or not row["ok"] or row["h"] != expected[key] or (not key and not row.get("correct"))):
            return waiting
    return "本機、遠端及公開讀回紀錄一致"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ["source", "archive", "d5", "pushed", "public"]:
        parser.add_argument("--" + name, type=Path)
    args = parser.parse_args()
    out = {}
    try:
        if args.archive or args.source:
            require(args.archive and args.source, "應成對提供 --source 與 --archive")
            out["evidence"] = bundle(args.archive, args.source)
        if args.d5 or args.pushed or args.public:
            require(args.d5 and (not args.public or args.pushed), "須按本機、遠端、公開順序核對回執")
            out["sync"] = publication(*(slots.read(p) if p else None for p in (args.d5, args.pushed, args.public)))
        require(out, "請提供驗證材料")
        print(json.dumps(out, ensure_ascii=False, indent=2))
        return 2 if "sync" in out and out["sync"] != "本機、遠端及公開讀回紀錄一致" else 0
    except Blocked as error:
        print("ORCA 警示，" + str(error))
    except Exception as error:
        print("ORCA 警示，讀回失敗，保留待核 " + type(error).__name__)
    finally:
        runs = slots.HERE.parent / "runs"
        if args.d5 and args.d5.absolute().is_relative_to(runs):
            import journal
            journal.update_metrics(runs, locked=False)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
