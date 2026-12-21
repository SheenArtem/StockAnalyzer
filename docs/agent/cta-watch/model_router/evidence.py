"""Offline review of the local evidence inventory and independent valuation arithmetic."""
from __future__ import annotations

import csv
import hashlib
import json
import math
from datetime import datetime
from zoneinfo import ZoneInfo

from policy import Blocked


def require(ok, why):
    if not ok:
        raise Blocked(why)


def text(row, key):
    value = row.get(key)
    require(isinstance(value, str) and value.strip() and value.strip() not in ("-", "?", "TBD"),
            f"缺有效欄位 {key}")
    return value.strip()


def number(value):
    require(type(value) in (float, int) and math.isfinite(value), "數值必須有限且不可留空")
    return value


def match(value, expected, field):
    require(math.isclose(number(value), number(expected), rel_tol=1e-9, abs_tol=1e-5),
            f"估值覆算不合，請查 {field} 的未捨入數字")


def check_value(v):
    """Rebuild enterprise value and solve backwards from the observed share price."""
    for label in ("unit", "cash_source", "reserve_basis", "share_basis", "tax_basis", "terminal_basis"):
        text(v, label)
    spot, shares, cash, reserve, debt, other = [
        number(v[k]) for k in ("spot", "shares", "cash", "reserve", "debt", "other_net")]
    require(spot > 0 and shares > 0 and cash >= reserve >= 0 and debt >= 0, "現金預留、股數、債務或收盤無效")
    match(v["available_cash"], cash - reserve, "現金減預留")
    equity_delta = cash - reserve + other - debt
    pe = v.get("earnings")
    if pe is not None:
        count = number(pe["shares"])
        require(count > 0, "EPS 股數須大於零")
        eps = number(pe["profit"]) / count
        match(pe["eps"], eps, "淨利與稀釋股數")
        match(pe["price"], eps * number(pe["multiple"]), "EPS 與倍數")
    else:
        text(v, "earnings_exception")
    cells = valid = 0
    cases = set()
    for case in v["scenarios"]:
        name = text(case, "name")
        require(name not in cases, "情境名稱重複")
        cases.add(name)
        flows = [(number(t), number(f)) for t, f in case["flows"]]
        require(len(flows) >= 5 and all(a < b for a, b in zip([0] + [t for t, _ in flows], [t for t, _ in flows])),
                "須列逐年折現期間及 FCFF，期間應遞增")
        wacc, growth, pairs = set(), set(), set()
        case_valid = 0
        for item in case["grid"]:
            w, g = number(item["wacc"]), number(item["growth"])
            require((w, g) not in pairs and min(w, g) > -1, "折現格重複或不合理")
            pairs.add((w, g))
            wacc.add(w)
            growth.add(g)
            cells += 1
            if w <= g:
                require(item.get("invalid") is True and not any(
                    item.get(k) is not None for k in ("terminal", "ev", "price", "required")),
                    "折現率不高於永續成長率時不得計價")
                continue
            require(not item.get("invalid"), "有效折現格不可略過")
            normalized = number(case["normalized"])
            terminal = normalized * (1 + g) - number(case["working_capital"]) * g
            scale = (w - g) * (1 + w) ** flows[-1][0]
            pv = math.fsum(f / (1 + w) ** t for t, f in flows)
            ev = pv + terminal / scale
            required = (spot * shares - equity_delta - pv) * scale
            match(item["terminal"], terminal, "終期 FCFF")
            match(item["ev"], ev, "企業價值")
            match(item["price"], (ev + equity_delta) / shares, "現金、債務及每股價值")
            match(item["required"], required, "現價反推")
            match((pv + item["required"] / scale + equity_delta) / shares, spot, "現價回代")
            case_valid += 1
        require(min(len(wacc), len(growth)) >= 3 and len(pairs) == len(wacc) * len(growth)
                and case_valid, "缺折現率與永續率低中高完整交叉表或無有效格")
        valid += case_valid
    require(cases and valid, "缺獨立估值重算")
    return dict(cases=len(cases), cells=cells, valid=valid)


def check_sources(folder, control, facts, cutoff):
    """Compare source IDs to dispositions; never pass local inventory contents to the model."""
    ids, files = set(), {}
    for item in control["sources"]:
        path = (folder / text(item, "file")).resolve()
        require(path.is_relative_to(folder.resolve()) and path.suffix.lower() == ".csv"
                and path.is_file(), "來源清單須為本場的 CSV")
        raw = path.read_bytes()
        digest = hashlib.sha256(raw).hexdigest()
        require(digest not in files, "重複來源清單")
        files[digest] = len(raw)
        key = text(item, "id")
        dataset = list(csv.DictReader(raw.decode("utf-8-sig").splitlines(keepends=True)))
        require(dataset, "空來源清單")
        for row in dataset:
            ident = item.get("prefix", "") + text(row, key)
            require(ident not in ids, "來源代號重複，請按清單加前綴")
            ids.add(ident)
    require(ids, "缺來源清單")
    covered, material, events = set(), set(), set()
    for row in control["decisions"]:
        refs = row["ids"]
        require(isinstance(refs, list) and refs and set(refs) <= ids, "處置列缺對應原件")
        covered.update(refs)
        reason = text(row, "reason")
        if row.get("kind") == "exclude":
            require(len(reason) >= 4, "未採用或同源需具體理由")
            continue
        require(row.get("kind") == "event", "處置須為 event 或 exclude")
        for key in ("issue", "before", "after", "decision", "next"):
            text(row, key)
        issue = row["issue"]
        require(issue not in events, "事件代號重複")
        events.add(issue)
        impact = row.get("impact")
        require(type(impact) is int and 1 <= impact <= 5, "事件影響須為 1 至 5")
        moment = row.get("public_at")
        if moment:
            local = datetime.fromisoformat(moment)
            tw = datetime.fromisoformat(text(row, "taipei"))
            require(local.tzinfo and tw.tzinfo and local == tw
                    and tw.utcoffset() == local.astimezone(ZoneInfo("Asia/Taipei")).utcoffset(),
                    "來源時間缺時區或台北換算不合")
            require(local <= cutoff or row.get("post_cutoff") is True,
                    "截點後資訊須標註，不能當期採計")
        else:
            text(row, "time_note")
            require(not row.get("taipei"), "缺公開時間不可臆填台北分秒")
        if impact >= 3:
            anchor = text(row, "anchor" if "anchor" in row else "after")
            require(len(anchor) >= 8 and anchor in facts and anchor not in material,
                    "重大事件缺獨立公開判讀，請逐件對回正文")
            material.add(anchor)
    missing = ids - covered
    if missing:
        raise Blocked(f"尚有 {len(missing)} 項來源未判讀，請逐件補入處置或列排除依據")
    require(events, "缺本場事件判斷")
    return dict(sources=len(ids), events=len(events), material=len(material), hashes=sorted(files))


def verify(path, facts, cutoff):
    try:
        require(path.is_file() and not path.is_symlink(), "缺本機送審核對表 .checks.json")
        raw = path.read_bytes()
        control = json.loads(raw)
        sources = check_sources(path.parent.parent, control, facts, datetime.fromisoformat(cutoff))
        computed = check_value(control["valuation"])
        return dict(sources=sources, valuation=computed, controls=hashlib.sha256(raw).hexdigest()), control["valuation"]
    except (KeyError, IndexError, ValueError, TypeError, AttributeError, ArithmeticError, OSError, csv.Error):
        raise Blocked("送審核對表缺欄、時間、原件或數值無效，見 preflight 指引") from None
