"""Self-contained local report. Render only the allowlisted statistics, never research text."""
from html import escape

CSS = """
:root{color-scheme:light;--ink:#152f40;--muted:#536a78;--line:#dae4e7;--green:#007666;--amber:#ab491f}
*{box-sizing:border-box}
body{margin:0;background:#f0f4f5;color:var(--ink);font:15px/1.6 "Segoe UI","Microsoft JhengHei",sans-serif;font-variant-numeric:tabular-nums}
main{width:min(1120px,94%);margin:28px auto 60px}
header,.spread,nav,.tabs{display:flex;justify-content:space-between;align-items:center;gap:10px;flex-wrap:wrap}
header{padding:5px 0 21px}h1,h2,h3,p{margin:0}h1{font-size:29px;letter-spacing:1px}h2{font-size:23px}h3{font-size:16px;margin:4px 0 10px}
small,.muted,footer{font-size:13px;color:var(--muted)}.eyebrow{font-weight:700;font-size:12px;color:var(--green);letter-spacing:2px}
a{color:#056653;text-underline-offset:3px}nav{gap:15px}
.tabs{justify-content:flex-start;margin-bottom:12px}button,select{color:inherit;background:white;border:1px solid #bbccd3;border-radius:8px;padding:7px 14px;font:inherit;cursor:pointer}
button[aria-pressed=true]{color:white;background:var(--ink);border-color:var(--ink)}button:focus-visible,summary:focus-visible,select:focus-visible{outline:3px solid #06a582}
.card{border:1px solid var(--line);background:white;border-radius:15px;margin-bottom:16px;padding:21px 24px}
.chip{border-radius:6px;background:#def4ec;color:#006852;padding:4px 10px;font-size:13px;font-weight:600}
.warn{color:var(--amber)}.warn.chip{background:#fff0dc}strong{font-weight:650}
.kpis{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:12px;margin:18px 0}
.kpis>div{padding:12px 15px;background:#f2f6f8;border-radius:10px}.kpis b{display:block;font:600 26px/1.45 "Segoe UI",sans-serif}
.kpis .attention{background:#fff3e4;color:#943f19}
.flow{display:flex;height:14px;overflow:hidden;border-radius:5px;margin:10px 0 7px;background:#e4eaef}
.legend{display:flex;gap:6px 22px;flex-wrap:wrap;color:var(--muted);font-size:13px}
.dot{display:inline-block;width:10px;height:10px;border-radius:3px;margin-right:6px}
.note{margin:12px 0 0;padding:8px 13px;border-left:3px solid #e69343;background:#fff8ef;font-size:14px}
.grid{display:grid;grid-template-columns:1fr 1fr;gap:25px;margin-top:22px;padding-top:15px;border-top:1px solid var(--line)}
.grid>div,.scroll{min-width:0;overflow:auto}table{font-size:14px;width:100%;border-collapse:collapse;white-space:nowrap}
td,th{text-align:right;padding:8px 12px;border-bottom:1px solid #e7edef}th{font-size:13px;font-weight:500;background:#f5f8f9;color:var(--muted)}
td:first-child,th:first-child,.left{text-align:left}tr:last-child td{border-bottom:none}
li{margin-bottom:6px}ul{padding-left:20px;margin:7px 0 14px}.rows{display:grid;gap:7px;margin-bottom:14px}
.item{background:#f6f8f9;border-radius:6px;padding:7px 10px;font-size:14px}.item small{display:block}
summary{cursor:pointer;font-weight:650;padding:12px 0;color:#006b5a}details{margin-top:13px;border-top:1px solid var(--line)}
.foot{font-size:13px;color:var(--muted);margin-top:10px}footer{padding:0 4px}
@media(max-width:760px){main{margin-top:12px}.kpis{grid-template-columns:1fr 1fr;gap:8px}.kpis b{font-size:21px}.kpis>div{padding:10px}
.grid{grid-template-columns:1fr;gap:14px}.card{padding:16px}td,th{padding:7px}select{max-width:100%;width:100%}h1{font-size:24px}}
@media print{body{background:white}nav,.tabs,select{display:none}.card{break-inside:avoid}.scroll{overflow:visible}main{width:100%}}
"""
SCRIPT = """
const groups=[...document.querySelectorAll('[data-group]')];
function showGroup(name) {
  groups.forEach(el => el.hidden=el.dataset.group!==name);
  document.querySelectorAll('[data-tab]').forEach(b=>b.setAttribute('aria-pressed',String(b.dataset.tab===name)));
}
document.querySelectorAll('[data-tab]').forEach(b=>b.onclick=()=>showGroup(b.dataset.tab));
groups.forEach(el=>{
  const menu=el.querySelector('select');
  if(menu) menu.onchange=()=>el.querySelectorAll('article').forEach((a,i)=>a.hidden=i!==menu.selectedIndex);
});
"""
ERRORS = dict(provider_error="供應商回報錯誤", unexpected_tool="非預期工具呼叫", quota_or_overage="額度或付費限制",
              interrupted="中斷", timeout="逾時", audit_tail_unverified="送審末筆未通過", model_mismatch="型號不符",
              evidence_or_search_missing="缺查詢或封存證據")


def hms(seconds):
    if seconds is None:
        return "待核"
    return f"{seconds//3600:02}:{seconds//60%60:02}:{seconds%60:02}"


def num(value):
    return f"{value:,}" if value is not None else "未知"


def stamp(t):
    return t[5:19].replace("T", " ") if t else "待核"


def table(columns, rows):
    header = "".join(f"<th>{escape(x)}</th>" for x in columns.split())
    body = "".join("<tr>" + "".join(f"<td>{escape(str(x))}</td>" for x in row) + "</tr>" for row in rows)
    return f'<div class="scroll"><table><thead><tr>{header}</tr></thead><tbody>{body}</tbody></table></div>'


def batch_name(r):
    name = "稽核 " + r["batch"][-3:] if r["phase"] == "audit" else r["role"]
    return name + " · " + str(r["attempt"]) + (" 自動" if r["automatic"] else "")


def timeline(c):
    if not c["elapsed"] or c["issues"]:
        return ""
    other = c["elapsed"] - c["active"] - c["wait"]
    bands = (("研究程序執行", c["active"], "#087f73"), ("等待同組重試", c["wait"], "#e79b44"),
             ("其他處理與間隔", other, "#9bafc0"))
    bar = legend = ""
    for name, n, color in bands:
        bar += f'<span style="flex:{n};background:{color}"></span>'
        legend += f'<span><i class="dot" style="background:{color}"></i>{name}　{hms(n)}</span>'
    note = ""
    if c["longest_span"]:
        a, b = map(stamp, c["longest_span"])
        note = (f'<p class="note">最長一次等候重試為 <strong>{hms(c["longest"])}</strong>，'
                f'{a} 至 {b}，占本案耗時 {c["longest"]/c["elapsed"]:.2%}。期間未見同案其他組執行。</p>')
    return f'<div class="flow" aria-hidden="true">{bar}</div><div class="legend">{legend}</div>{note}'


def article(c, hidden):
    daily = c["ticker"] == "daily"
    title = "四檔日常派工" if daily else c["ticker"] + " 正式研究"
    flag = "" if c["status"] in ("已公開讀回", "派工完成") else "warn"
    problems = "、".join(c["issues"])
    if c["unclassified"]:
        problems += f'　{c["unclassified"]} 份稽核未分類，需核對裁決'
    n = c["attempts"]
    kpis = [
        ("至末筆可核回執", hms(c["elapsed"]), c["period"], False),
        ("等待同組重試", hms(c["wait"]) if n and not c["issues"] else "待核",
         f'自動重試 {c["automatic"]} 次' if c["period"] != "歷史回查" else "已扣除平行執行", bool(c["wait"])),
        ("執行未通過", f'{c["failures"]} / {n}' if n else "待核",
         f'占嘗試次數 {c["failures"]/n:.2%}' if n else "缺回執", False),
        (("用量缺漏", str(c["missing"]), "份回執", False) if daily else
         ("內容退件", str(c["returns"]), f'另有 {c["unclassified"]} 份待分類' if c["unclassified"] else "只計有明確裁決者", False))]
    cards = "".join(f'<div class="{"attention" if warn else ""}">{name}<b>{v}</b><small>{hint}</small></div>'
                    for name, v, hint, warn in kpis)
    stages = table("階段 末筆時間 相隔", [(s["name"], stamp(s["end"]), hms(s["seconds"])) for s in c["stages"]])
    errors = "　".join(f"{ERRORS.get(k,k)} × {v}" for k, v in c["errors"].items()) or ("無執行失敗" if n else "尚無封存")
    decisions = ""
    for r in c["rows"]:
        if r["review"]:
            note = "　" + r["reasons"] if r["reasons"] else ""
            decisions += (f'<div class="item"><strong>{batch_name(r)}　{r["review"]}</strong>'
                          f'<small>{stamp(r["end"])}{note}</small></div>')
    usage = table("型號 強度 型號依據 嘗試 已知工作量 其中未通過 缺用量",
                  [(m["model"], m["effort"], m["basis"], m["attempts"], num(m["work"]),
                    num(m["failed_work"]) + (" 部分" if m["failed_missing"] and m["failed_work"] is not None else ""),
                    m["missing"]) for m in c["models"]])
    tries = table("組別與次序 開始 結束 耗時 型號 查詢 工作量 結果 受阻時的狀態 至同組重試",
                  [(batch_name(r), stamp(r["start"]), stamp(r["end"]), hms(r["seconds"]), r["model"],
                    num(r["queries"]), num(r["work"]), ERRORS.get(r["error"], r["error"]) or r["review"] or "已封存",
                    r["blocker"] or "—", hms(r["retry_gap"]) if r["retry_gap"] is not None else "—")
                   for r in c["rows"]])
    return f"""<article class="card" {'hidden' if hidden else ''}>
    <div class="spread"><div><h2>{title}</h2><div class="muted">{c["run"]}　{stamp(c["start"])} 至 {stamp(c["end"])}</div></div>
    <span class="chip {flag}">{c["status"]}</span></div>
    {('<p class="note">'+escape(problems)+'</p>') if problems else ''}
    <div class="kpis">{cards}</div>{timeline(c)}
    <div class="grid"><div><h3>各階段耗時</h3>{stages}</div>
    <div><h3>執行異常{"與稽核裁決" if not daily else ""}</h3><p class="warn">{errors}</p>
    <div class="rows">{decisions}</div></div></div>
    <h3>模型用量</h3>{usage}
    <p class="foot">只加總有回執的工作量。AGY 採輸入加輸出，其餘扣除快取讀取後加輸出。不同供應商分開看，無法換算費用或剩餘額度。CLI 僅能確認選型。</p>
    <details><summary>查看 {n} 次執行明細</summary>{tries}
    <p class="foot">逐次重試間隔含並行工作，不可相加。受阻時的狀態只描述當次回執，無法推定服務中斷多久。空白或橫線表示未見同組同版重試。</p></details></article>"""


def render(data):
    groups = [("formal", "正式研究", [c for c in data["cases"] if c["ticker"] != "daily"]),
              ("daily", "日常派工", [c for c in data["cases"] if c["ticker"] == "daily"])]
    tabs, sections = "", ""
    for key, name, cases in groups:
        if not cases:
            continue
        hidden = bool(tabs)
        tabs += f'<button data-tab="{key}" aria-pressed="{str(not hidden).lower()}">{name}　{len(cases)}</button>'
        options = "".join(f'<option>{c["run"]}　{c["ticker"] if key == "formal" else "四檔"}</option>' for c in cases)
        articles = "".join(article(c, i > 0) for i, c in enumerate(cases))
        history = table("場次 基準 狀態 耗時 等待 未通過／嘗試 退件 缺用量",
                        [(c["run"] + (" · " + c["ticker"] if key == "formal" else ""), c["period"], c["status"],
                          hms(c["elapsed"]), hms(c["wait"]) if c["rows"] and not c["issues"] else "待核",
                          f'{c["failures"]} / {c["attempts"]}', c["returns"] if key == "formal" else "—",
                          c["missing"]) for c in cases])
        sections += f"""<section data-group="{key}" {'hidden' if hidden else ''}>
        <div class="spread" style="margin-bottom:12px"><strong>選擇{name}場次</strong>
        <select aria-label="{name}場次">{options}</select></div>{articles}
        <div class="card"><h3>{name}歷次比較</h3>{history}
        <p class="foot">歷史回查用於建立基準。自動追蹤起算後，仍要考慮各案範圍、用量缺漏及研究長度。</p></div></section>"""
    return f"""<!doctype html><html lang="zh-Hant"><head><meta charset="utf-8">
    <meta name="viewport" content="width=device-width,initial-scale=1">
    <meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; base-uri 'none'; form-action 'none'">
    <title>CTA 研究耗時與退件紀錄</title><style>{CSS}</style></head><body><main>
    <header><div><div class="eyebrow">CTA　/　本機統計</div><h1>研究耗時與退件紀錄</h1>
    <p class="muted">台北時間　更新於 {data["generated"][:19].replace("T"," ")}</p></div>
    <nav><a href="cases.csv">場次 CSV</a><a href="attempts.csv">執行明細 CSV</a><a href="summary.json">JSON</a></nav></header>
    <div class="tabs">{tabs}</div>{sections or '<p>尚無可核對的派工資料。</p>'}
    <footer>耗時以首筆派工到末筆可核回執計算，顯示時、分、秒。各組重疊時間只計一次。等待僅計同一修訂、同一組失敗後至下一次嘗試的間隔，扣除同案其他組執行時間。未接續的時間尚無法估計。其他間隔可能包含人工查核。公開狀態取自本機回執。統計不參與簽核。</footer>
    </main><script>{SCRIPT}</script></body></html>"""
