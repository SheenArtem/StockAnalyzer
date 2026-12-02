"""News theme discovery (2026-05-01)

抓 UDN money RSS direct + 鉅亨 cnyes JSON API（純專業財經媒體），餵 Claude
Sonnet 自由萃 (theme, ticker_mentions, sentiment, tone, confidence) 結構化輸出。

LLM 規範 (docs/agent/llm-usage.md): Claude Sonnet `--model sonnet` + 600s timeout

Storage 三層架構 (News Initiative 2026-05 Phase 0 Commit 1, dual-write 過渡期):
1. **Archive (cold, 永久 SoT)**: `data_cache/news_archive/YYYY-MM/articles.parquet`
   - partition key = article publish_date (BLOCKER #4)
   - append-only with atomic swap (.tmp → os.replace + retry, BLOCKER #3)
   - schema 加 extract_version=1 (BLOCKER #2 prerequisite)
2. **Legacy parquet (永久 dual-write 當 backup + reader fallback)**: `data/news_themes.parquet`
   - 5 處 reader 已 cutover 到新 hot view, legacy 仍 dual-write 保留供 fallback
   - 30 天 TTL 維持 (backup 不需要永久, 新 hot view 才是 SoT)
   - 不刪 — Robustness > cleanliness (見 feedback_keep_backup_dual_write.md)
3. **Daily JSON debug**: `data_cache/news_theme_pop/YYYYMMDD.json` (永久保留, 第四輪)

Pipeline:
1a. 抓 UDN money RSS direct 3 categories (證券/產業/要聞)
1b. 抓 cnyes JSON API 2 categories (tw_stock_news / headline)
2. dedupe by title across sources (Commit 4 後改 archive 不 dedupe)
3. N=20 batch split → 多次 LLM call (fault-isolated)
4. 寫 daily JSON debug
5. append 進 archive (新 SoT) + legacy parquet (dual write)

CLI:
    python tools/news_theme_extract.py             # 完整跑 + dual-write
    python tools/news_theme_extract.py --dry-run   # 只抓不解析 (debug)
    python tools/news_theme_extract.py --no-aggregate  # 解析但不寫 parquet
    python tools/news_theme_extract.py --migrate-legacy  # 一次性 backfill legacy parquet 進 archive
"""
from __future__ import annotations

import argparse
import json
import logging
import subprocess
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path
from xml.etree import ElementTree as ET

import requests

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
)
logger = logging.getLogger(__name__)

REPO = Path(__file__).resolve().parent.parent
OUT_DIR = REPO / 'data_cache' / 'news_theme_pop'
AGG_PATH = REPO / 'data' / 'news_themes.parquet'  # legacy backup + reader fallback (永久 dual-write)
ARCHIVE_DIR = REPO / 'data_cache' / 'news_archive'  # 新 SoT (永久, 按月 partition)
NEW_NEWS_DIR = REPO / 'data' / 'news'  # 新 hot view + derived parquet 目錄 (Commit 5+)
OUT_DIR.mkdir(parents=True, exist_ok=True)
AGG_PATH.parent.mkdir(parents=True, exist_ok=True)
ARCHIVE_DIR.mkdir(parents=True, exist_ok=True)
NEW_NEWS_DIR.mkdir(parents=True, exist_ok=True)
NEWS_TTL_DAYS = 30  # legacy parquet 仍 30 天 TTL；archive 永久不 trim
EXTRACT_VERSION = 5  # v5: 個股事件和目標價依當事股票歸屬，保留原幣別
                     # v4 (2026-05-02): 加 material_event_type 欄 (Phase 1 #6 重大事件)
                     # v3 (2026-05-02): 加 target_prices_json (Phase 1 #3 券商目標價)
                     # v2 (2026-05-01): forward_eps_change / forward_revenue_guidance /
                     #                  forward_gross_margin / key_capacity_event / q_period
                     # v1 (2026-05-01): base schema; 舊 row 新欄 default null/'[]' per BLOCKER #2

# Commit 5: hot view + derived rebuild constants
HOT_VIEW_DAYS = 90  # articles_recent.parquet rolling window
THEMES_CORE_LOOKBACK_DAYS = 365  # 1y rolling for sticky theme晉升
THEMES_CORE_MIN_COUNT = 3  # BLOCKER #1 spec: ≥3 次同 (ticker, theme) 才晉升 core
HOT_VIEW_PATH = NEW_NEWS_DIR / 'articles_recent.parquet'
THEMES_CORE_PATH = NEW_NEWS_DIR / 'themes_core.parquet'
EARNINGS_SCHEMA_PATH = NEW_NEWS_DIR / 'earnings_schema.parquet'  # Phase 1 #1b
ANALYST_TARGETS_PATH = NEW_NEWS_DIR / 'analyst_targets.parquet'   # Phase 1 #3
MATERIAL_EVENTS_PATH = NEW_NEWS_DIR / 'material_events.parquet'   # Phase 1 #6

# 經濟日報 (udn money) RSS direct
UDN_RSS_CATS = [
    ('udn_證券', 'https://money.udn.com/rssfeed/news/1001/5590'),
    ('udn_產業', 'https://money.udn.com/rssfeed/news/1001/5591'),
    ('udn_要聞', 'https://money.udn.com/rssfeed/news/1001/5589'),
]

# 鉅亨網 cnyes 公開 JSON API (2026-05-01 探到，無公開 doc 但無 auth)
# tw_stock_news: 520 篇 archive / headline: 1554 篇 archive
CNYES_API_CATS = [
    ('cnyes_台股新聞', 'tw_stock_news'),
    ('cnyes_頭條', 'headline'),
]
CNYES_API_LIMIT = 30  # 每 category 抓 30 篇

# BLOCKER #8 (Commit 6) — cnyes graceful degradation state file
# 連續失敗 N 次 → 自動退到 RSS-only mode + log WARN
CNYES_FAIL_STATE_PATH = REPO / 'data_cache' / 'news_theme_pop' / '_cnyes_fail_state.json'
CNYES_FAIL_THRESHOLD = 5  # 連續 5 次 403/429/timeout → degraded mode

# Claude CLI
import shutil
_CLAUDE_CLI = shutil.which("claude") or "claude"
CLAUDE_TIMEOUT = 600  # 10 min per LLM 規範


# BLOCKER #1 (Commit 2): dedupe key + event_id helpers
def normalize_title_hash(title: str) -> str:
    """md5(strip_punct(lower(title)))[:16]. Empty title → ''.

    Strips all whitespace + punctuation + 全形/半形 標點 + lowercase before
    hashing，使 cnyes / UDN 同事件不同標點變體歸為同一 hash.
    """
    import hashlib
    import re
    if not title:
        return ''
    # \W matches non-word; _ explicit; CJK chars are word chars (kept)
    norm = re.sub(r'[\s\W_]+', '', title.lower())
    if not norm:
        return ''
    return hashlib.md5(norm.encode('utf-8')).hexdigest()[:16]


def compute_event_id(title_hash: str, date_str: str) -> str:
    """event_id = '{title_hash}_{YYYY-MM-DD}' for clustering same-event reposts.

    同 hash + 同日 → 同 event_id（cnyes + UDN 同事件不同 source 歸為同一 event）。
    限制：跨午夜 < 24h 但跨日的 repost 會被當作不同 event（trade-off for batch
    processing 簡單性，之後若需要可改 sliding window）。
    """
    if not title_hash or not date_str:
        return ''
    return f"{title_hash}_{date_str[:10]}"


def normalize_theme_key(s) -> str:
    """Theme groupby canonical key — strip 所有內部 whitespace + lowercase.

    Phase 1 #7+ known issue: LLM 對「ABF 載板」vs「ABF載板」這種「英文+中文」
    題材偶爾輸出 variant，導致 themes_core / theme_momentum groupby 時被視
    為兩個獨立 theme 灌票。這個 helper 提供 canonical key 給 groupby 用,
    Display 仍保留 variant 文字（pick_canonical_theme 選最常見）。

    Examples:
        normalize_theme_key('ABF 載板') == normalize_theme_key('ABF載板') == 'abf載板'
        normalize_theme_key('CoWoS 先進封裝') == 'cowos先進封裝'
        normalize_theme_key('') == ''
    """
    import re
    if not s:
        return ''
    return re.sub(r'\s+', '', str(s)).lower()


def pick_canonical_theme(variants) -> str:
    """從 variants 挑顯示用 canonical name — most common, tiebreak first-seen.

    用於 rebuild_themes_core / theme_momentum 的 display 欄。
    """
    if not variants:
        return ''
    from collections import Counter
    cnt = Counter(v for v in variants if v)
    if not cnt:
        return ''
    # most_common returns sorted by count desc, then insertion order (Python 3.7+)
    return cnt.most_common(1)[0][0]


def dedupe_by_event_id(df, keep: str = 'first'):
    """Dedupe rows with same (event_id, ticker, theme), keep first source.

    給 themes_core rebuild 用 — 保留多 theme 維度（一篇文章可 attach 多 theme，
    每個 theme 都該各自 count）。Empty event_id rows 不 dedupe（legacy 兼容）。
    """
    import pandas as pd
    if df is None or len(df) == 0 or 'event_id' not in df.columns:
        return df
    has_id = df['event_id'].astype(str).str.len() > 0
    if not has_id.any():
        return df
    deduped = df[has_id].drop_duplicates(
        subset=['event_id', 'ticker', 'theme'], keep=keep
    )
    no_id = df[~has_id]
    return pd.concat([deduped, no_id], ignore_index=True)


def dedupe_by_event_ticker(df, keep: str = 'first'):
    """Dedupe rows with same (event_id, ticker), keep first source.

    給 earnings_schema / material_events / analyst_targets 等「同事件 1 ticker
    1 筆」derived 用 — forward guidance / 重大事件 / 升降評不關 theme 維度，
    一篇法說會新聞被 attach N theme 應 collapse 成 1 row。
    Empty event_id rows 不 dedupe（legacy 兼容）。
    """
    import pandas as pd
    if df is None or len(df) == 0 or 'event_id' not in df.columns:
        return df
    has_id = df['event_id'].astype(str).str.len() > 0
    if not has_id.any():
        return df
    deduped = df[has_id].drop_duplicates(
        subset=['event_id', 'ticker'], keep=keep
    )
    no_id = df[~has_id]
    return pd.concat([deduped, no_id], ignore_index=True)


def _clean_html(text: str) -> str:
    import re
    from html import unescape
    if not text:
        return ''
    text = unescape(text)
    text = re.sub(r'<[^>]+>', '', text)
    return text.strip()


# Commit 4 (BLOCKER #5 archive 全文存): truncate cap
BODY_FULL_MAX_CHARS = 1500  # Legal F2 fair use 邊界 + Quant re-extract 需求平衡


def _truncate_body(text: str, max_chars: int = BODY_FULL_MAX_CHARS) -> str:
    """Strip HTML + unescape entities + truncate to max_chars."""
    if not text:
        return ''
    cleaned = _clean_html(text)
    if len(cleaned) <= max_chars:
        return cleaned
    return cleaned[:max_chars]


UDN_HTML_TIMEOUT = 8           # GET 單篇 timeout 秒
UDN_HTML_THROTTLE = 0.4        # call 間隔（避免被 ban）
UDN_HTML_MIN_BODY_FROM_RSS = 200  # body_full 短於 N chars 才 GET HTML 補
UDN_BODY_SELECTORS = (         # ordered fallback
    'section.article-body__editor',
    'div.article-body',
    'div[itemprop="articleBody"]',
    'article',
)


def _fetch_udn_html_body(url: str) -> tuple[str, str]:
    """GET UDN money article URL, extract body text from `section.article-body__editor`.

    Returns (body_text, status) where status='udn_html' on success, 'summary_only' on fail.
    Failure = 403/timeout/no selector match → caller 保留 RSS description body 即可。
    """
    if not url or 'money.udn.com' not in url:
        return '', 'summary_only'
    try:
        from bs4 import BeautifulSoup
    except ImportError:
        return '', 'summary_only'
    try:
        resp = requests.get(url, timeout=UDN_HTML_TIMEOUT,
                            headers={'User-Agent': 'Mozilla/5.0'})
        resp.raise_for_status()
    except Exception as e:
        logger.debug("UDN HTML fetch %s failed: %s", url, e)
        return '', 'summary_only'
    try:
        soup = BeautifulSoup(resp.text, 'html.parser')
    except Exception as e:
        logger.debug("UDN HTML parse %s failed: %s", url, e)
        return '', 'summary_only'
    for sel in UDN_BODY_SELECTORS:
        el = soup.select_one(sel)
        if el:
            text = el.get_text(separator=' ', strip=True)
            if len(text) >= UDN_HTML_MIN_BODY_FROM_RSS:
                return _truncate_body(text), 'udn_html'
    return '', 'summary_only'


def fetch_udn_rss(label: str, url: str, days: int = 7, max_items: int = 30,
                  enrich_html: bool = True) -> list[dict]:
    """經濟日報 (udn money) RSS direct.

    enrich_html=True: 對每篇 RSS item GET HTML page extract 全文 body
    (~1s/article, throttled 0.4s; RSS description ~100 chars 太短 LLM 不夠抽).
    enrich_html=False: 純 RSS（debug / fast path）。
    """
    try:
        resp = requests.get(url, timeout=15, headers={'User-Agent': 'Mozilla/5.0'})
        resp.raise_for_status()
    except Exception as e:
        logger.warning("UDN RSS %s 失敗: %s", url, e)
        return []
    try:
        root = ET.fromstring(resp.text)
    except ET.ParseError as e:
        logger.warning("UDN RSS parse failed %s: %s", url, e)
        return []

    cutoff = datetime.now() - timedelta(days=days)
    out = []
    for item in root.findall('.//item')[:max_items]:
        title = _clean_html(item.findtext('title', ''))
        pub_date_raw = item.findtext('pubDate', '')
        link = item.findtext('link', '')
        desc = _clean_html(item.findtext('description', ''))
        # parse date
        dt = None
        for fmt in ['%a, %d %b %Y %H:%M:%S %Z', '%a, %d %b %Y %H:%M:%S %z',
                    '%a, %d %b %Y %H:%M:%S GMT']:
            try:
                dt = datetime.strptime(pub_date_raw.strip(), fmt)
                break
            except ValueError:
                continue
        if dt and dt.replace(tzinfo=None) < cutoff:
            continue
        # Phase 1+ I: GET HTML 補全文 body (RSS description ~100 chars 太短)
        body_full = _truncate_body(desc)
        body_status = 'summary_only'
        if enrich_html and link and len(body_full) < UDN_HTML_MIN_BODY_FROM_RSS:
            html_body, html_status = _fetch_udn_html_body(link)
            if html_status == 'udn_html' and html_body:
                body_full = html_body
                body_status = html_status
            time.sleep(UDN_HTML_THROTTLE)
        out.append({
            'query': label,
            'title': title,
            'source': '經濟日報',
            'date': dt.strftime('%Y-%m-%d') if dt else pub_date_raw[:16],
            # Phase 1 #7 intraday: ISO timestamp for 30-min window filter (additive,
            # _build_rows 不寫進 archive)
            'published_at': dt.replace(tzinfo=None).isoformat() if dt else '',
            'summary': desc[:300],
            'link': link,
            'body_full': body_full,
            'body_status': body_status,
        })
    return out


def _load_cnyes_fail_state() -> dict:
    """Load cnyes consecutive failure state (BLOCKER #8 graceful degradation)."""
    if not CNYES_FAIL_STATE_PATH.exists():
        return {'consecutive_fails': 0, 'last_fail_ts': 0, 'degraded_notified': False}
    try:
        return json.loads(CNYES_FAIL_STATE_PATH.read_text(encoding='utf-8'))
    except Exception:
        return {'consecutive_fails': 0, 'last_fail_ts': 0, 'degraded_notified': False}


def _save_cnyes_fail_state(state: dict) -> None:
    try:
        CNYES_FAIL_STATE_PATH.write_text(json.dumps(state), encoding='utf-8')
    except Exception as e:
        logger.debug("save cnyes fail state failed: %s", e)


def _notify_cnyes_degraded(state: dict) -> None:
    """Log WARN when cnyes API hits degraded mode (Phase 0 Commit 6).

    Only warn once per degradation episode (degraded_notified flag).
    Reset flag when service recovers. (Discord webhook removed 2026-07-06.)
    """
    if state.get('degraded_notified'):
        return
    logger.warning("cnyes API degraded mode triggered after %d consecutive fails; "
                   "fallback to UDN + Google News only", state['consecutive_fails'])
    state['degraded_notified'] = True
    _save_cnyes_fail_state(state)


def fetch_cnyes_api(label: str, category: str, limit: int = 30, days: int = 7) -> list[dict]:
    """鉅亨 cnyes JSON API (非官方 endpoint，public 可訪)。

    返回 article 帶 cnyes editor pre-tagged stock + keyword fields，
    當作 LLM 萃 ticker 的 hint。
    """
    # BLOCKER #8: env-var kill switch + consecutive fail counter
    import os as _os
    if 'cnyes' in _os.environ.get('NEWS_SOURCES_DISABLED', '').lower():
        logger.info("cnyes disabled by NEWS_SOURCES_DISABLED env var, skip")
        return []
    state = _load_cnyes_fail_state()

    url = f'https://api.cnyes.com/media/api/v1/newslist/category/{category}'
    try:
        resp = requests.get(url, headers={'User-Agent': 'Mozilla/5.0'},
                            params={'limit': limit}, timeout=15)
        resp.raise_for_status()
        data = resp.json()
        # Success: reset fail counter + clear degraded notification flag
        if state['consecutive_fails'] > 0:
            logger.info("cnyes API recovered after %d consecutive fails",
                        state['consecutive_fails'])
            state = {'consecutive_fails': 0, 'last_fail_ts': 0,
                     'degraded_notified': False}
            _save_cnyes_fail_state(state)
    except Exception as e:
        # Failure: increment counter, trigger degraded mode if threshold hit
        state['consecutive_fails'] = state.get('consecutive_fails', 0) + 1
        state['last_fail_ts'] = int(time.time())
        _save_cnyes_fail_state(state)
        if state['consecutive_fails'] >= CNYES_FAIL_THRESHOLD:
            _notify_cnyes_degraded(state)
        logger.warning("cnyes API %s 失敗 (consecutive=%d): %s",
                       category, state['consecutive_fails'], e)
        return []
    items = data.get('items', {}).get('data', [])
    cutoff = datetime.now() - timedelta(days=days)
    out = []
    for it in items:
        ts = it.get('publishAt')
        dt = datetime.fromtimestamp(ts) if ts else None
        if dt and dt < cutoff:
            continue
        title = (it.get('title') or '').strip()
        summary = (it.get('summary') or '').strip()
        content = (it.get('content') or '').strip()  # Commit 4: 全文 (HTML escaped)
        keywords = it.get('keyword') or []
        stock_hints = it.get('stock') or []
        if not title:
            continue
        # build summary 擴展含 cnyes pre-tagged keyword + stock 提示
        summary_aug = summary[:200]
        if stock_hints:
            summary_aug += f"\n[cnyes stock tags: {','.join(stock_hints)}]"
        if keywords:
            summary_aug += f"\n[cnyes keywords: {','.join(keywords[:8])}]"
        # Commit 4 (BLOCKER #5): body_full from cnyes content field (≤1500 chars)
        # cnyes 'content' is HTML-escaped (e.g. &lt;p&gt;), needs unescape + strip
        if content:
            body_full = _truncate_body(content)
            body_status = 'cnyes_content'
        else:
            body_full = _truncate_body(summary)
            body_status = 'summary_only'
        out.append({
            'query': label,
            'title': title,
            'source': '鉅亨網 cnyes',
            'date': dt.strftime('%Y-%m-%d') if dt else '',
            # Phase 1 #7 intraday: ISO timestamp for 30-min window filter (additive,
            # _build_rows 不寫進 archive)
            'published_at': dt.isoformat() if dt else '',
            'summary': summary_aug[:400],
            'link': f'https://news.cnyes.com/news/id/{it.get("newsId", "")}',
            'body_full': body_full,
            'body_status': body_status,
        })
    return out


def fetch_news_for_query(query: str, days: int = 7, max_items: int = 8) -> list[dict]:
    """Google News RSS query (zh-TW)."""
    url = f'https://news.google.com/rss/search?q={query}&hl=zh-TW&gl=TW&ceid=TW:zh-Hant'
    try:
        resp = requests.get(url, timeout=15, headers={
            'User-Agent': 'Mozilla/5.0',
        })
        resp.raise_for_status()
    except Exception as e:
        logger.warning("Fetch %s 失敗: %s", query, e)
        return []
    try:
        root = ET.fromstring(resp.text)
    except ET.ParseError as e:
        logger.warning("RSS parse failed for %s: %s", query, e)
        return []

    cutoff = datetime.now() - timedelta(days=days)
    out = []
    for item in root.findall('.//item')[:max_items]:
        title = _clean_html(item.findtext('title', ''))
        pub_date_raw = item.findtext('pubDate', '')
        link = item.findtext('link', '')
        desc = _clean_html(item.findtext('description', ''))
        source = item.findtext('source', '')
        # parse date
        dt = None
        for fmt in ['%a, %d %b %Y %H:%M:%S %Z', '%a, %d %b %Y %H:%M:%S %z']:
            try:
                dt = datetime.strptime(pub_date_raw.strip(), fmt)
                break
            except ValueError:
                continue
        if dt and dt.replace(tzinfo=None) < cutoff:
            continue
        out.append({
            'query': query,
            'title': title,
            'source': source,
            'date': dt.strftime('%Y-%m-%d') if dt else pub_date_raw[:16],
            'summary': desc[:300],
            'link': link,
        })
    return out


def build_extraction_prompt(articles: list[dict]) -> str:
    """組 batch prompt 給 Claude Sonnet (4 類分流, Phase 0 Commit 3)。

    BLOCKER #3 macro/sector/price_only 不再丟棄；Council AIA F1 警告 single-prompt
    4-class accuracy 降，先 baseline + dry-run 驗 confusion matrix 再決定要不要拆兩階段。
    """
    article_blocks = []
    for i, a in enumerate(articles, 1):
        article_blocks.append(
            f"=== Article {i} ===\n"
            f"Query: {a['query']}\n"
            f"Date: {a['date']}\n"
            f"Source: {a['source']}\n"
            f"Title: {a['title']}\n"
            f"Summary: {a['summary']}\n"
        )
    articles_text = "\n".join(article_blocks)

    return f"""你是台股新聞分析員。我給你 {len(articles)} 篇 unfiltered 台股新聞 stream，
你需要**先分類** article_type，再依類別抽相應欄位。

## 第一步：classify article_type 為下列 4 類之一

- **individual**: 有具體個股 catalyst（公司動態 / 法說會 / 新合作 / 擴產 / 砍單 /
  CoWoS / ABF / EV 供應鏈 等明確題材 + 文章字面提到 4 位數字 ticker）
- **sector**: 產業整體動向（半導體類股集體 / 金融類股走強 / 航運運價 / 觀光復甦
  等 sector-level 描述，**沒指名特定個股**）
- **macro**: 大盤總經（CPI / 利率決議 / 匯率 / 美股道瓊 / 地緣政治 / 政府政策 /
  油價 / 黃金 等大環境議題）
- **price_only**: 個股單純漲跌**無 catalyst**（如 "台股早盤上漲" / "XX 上漲 5%" 純報價文，
  未提具體理由 / 訂單 / 法說會 / 政策）

## 第二步：依 article_type 抽相應欄位

### 共通必填
- id: 文章編號 (1, 2, ...)
- article_type: 上述 4 選 1
- sentiment: float -1.0 ~ +1.0
- tone: "bullish" / "bearish" / "neutral"
- confidence: int 0-100（你對 article_type 分類的信心）

### 若 article_type='individual'（個股 catalyst 必填）
- themes: list[str]，**1-3 個** catalyst-driven 題材中文標籤
  範例（不限於此清單，看到什麼新題材就抽什麼）：
    "AI 伺服器 ODM", "CoWoS 先進封裝", "ABF 載板", "矽光子", "CPO 共封裝光學",
    "AI 散熱", "AI PC SoC", "EV 供應鏈", "低軌衛星", "機器人", "高速傳輸",
    "ASIC 設計服務", "HBM", "Apple 蘋果供應鏈", "矽晶圓", "PCB 硬板",
    "量子運算", "AI 眼鏡", "車用功率半導體", "電動巴士", "工業機器人" 等
  **禁止**寫太泛 "AI" / "半導體" / "電子股" / "其他" / "權值股"。
- tickers: list[str]，4 位數字台股 ticker（**只**從文章字面明確提到的）
  **禁止**從題材推測（例如看到 ABF 不要自己補 8046/3037）

#### individual 額外（Phase 1 #1 法說會 schema, 文章涉及法說會/財報展望時才填）
- 以下 5 欄**只在文章是該公司「法說會 / 財報 / 公司展望」相關時填**，否則 null:
- forward_eps_change: str，公司對下季 / 全年 **EPS / 獲利 / 業績** 展望方向（前瞻語句即算）
  - 取值: "上修" / "下修" / "持平" / null
  - 例: 「公司上修全年 EPS 至 X 元」→ "上修"
  - 例: 「下調 Q4 展望」→ "下修"
  - 例: 「Q2 業績雙位數成長」/「獲利續揚」/「成長動能續揚」→ "上修"（隱含也算）
  - 例: 「Q3 起獲利顯著貢獻」/「明年將大幅成長」→ "上修"
  - 例: 「明年衰退」/「Q4 EPS 將下滑」→ "下修"
  - ⚠️ 純實績披露（如「Q1 EPS 4.61 元」）若**無前瞻語句**應 null；必須有
    「下季 / 明年 / 未來 / 持續 / 看好 / 動能 / 雙位數成長」等明顯前瞻字眼才算
- forward_revenue_guidance: str，**營收**展望方向（注意：和 forward_eps_change 區分 —
  若文章只談「營收」而沒談獲利/EPS，才填這欄；若同時談獲利成長也填 forward_eps_change）
  - 取值: "上修" / "下修" / "持平" / null
- forward_gross_margin: str，**毛利率**展望方向
  - 取值: "上修" / "下修" / "持平" / null
  - 例: 「明年毛利率衝 40%」/「毛利率優於去年」→ "上修"
- key_capacity_event: str，重大產能事件（**含「量產 / 放量 / 投產」paraphrase**）
  - 取值: "擴產" / "減產" / "新廠" / "砍單" / "量產" / null
  - 例: 「擴建 X 廠」/「資本支出加大」/「產能加倍」→ "擴產"
  - 例: 「設備年底量產」/「明年放大量」/「Q3 起放量」/「投產」→ "量產"
  - 例: 「新廠落成」/「新工廠啟用」→ "新廠"
  - 例: 「客戶砍單」/「下修訂單」→ "砍單"
  - 例: 「縮減產能」/「停產線」→ "減產"
- q_period: str，文章對應的季度 (若文章明確提及)
  - 例: "2026Q1" / "2025Q4" / null
- **禁止**從題材推測（沒明確提到展望方向就 null，不要瞎猜）

#### individual 額外（Phase 1 #6 重大事件，文章涉及併購/減資/訴訟/庫藏/裁罰時才填）
- material_event_tickers: 文章明確提到的事件當事公司代號清單，排除只做同業比較或背景提及的股票；無當事公司填 []。
- material_event_type: str，重大事件類型（**只填 6 類之一或 ""**）
  - "merger": 併購 / 收購 / 換股
  - "buyback": 庫藏股 / 股票回購
  - "lawsuit": 訴訟 / 仲裁 / 法律糾紛
  - "capital_reduction": 減資 / 現金減資 / 彌補虧損減資
  - "penalty": 政府裁罰 / 證交所處置 / 警示股
  - "major_contract": 重大合約 / 大訂單 / 標案得標（金額顯著）
  - "" (空): 純題材新聞 / 法說會 / 升降評 / 一般動態
  - **禁止**僅因「業務新聞」就填 (e.g. 「擴廠公告」非 major_contract, 屬 forward 欄位)
  - **禁止**從題材推測（沒明確事件描述就填 ""）

#### individual 額外（Phase 1 #3 券商目標價，文章涉及分析師升降評時才填）
- target_prices: list[dict]，文章提到的券商目標價清單
  - 每筆 dict: {{"broker": str, "price": float, "rating": str, "ticker": str, "currency": str}}
  - ticker: 被評等股票代號；currency: 原目標價的幣別（TWD 或 USD；不能辨識填 ""）
  - broker: 券商名稱（中文）「凱基/富邦/美林/摩根/野村/瑞銀/...」
  - price: 目標價數字（純數字, e.g. 1500.0, **單位元/USD 看文章上下文，不要轉換**）
  - rating: 「買進/Buy/加碼/Outperform/中立/Hold/減碼/Underperform/賣出/Sell」或 ""
  - 例: [{{"broker":"凱基","price":1500.0,"rating":"買進"}}, {{"broker":"美林","price":1450.0,"rating":"Buy"}}]
  - 文章沒提到券商目標價 → []
  - **同一篇若多家券商各給目標價要全列**，不要只列一家
  - **禁止**自己換算 / 推測（沒明確數字就 ""）

### 若 article_type='sector'（產業類）
- sector_tag: str，**1 個**主要影響的產業
  範例: "半導體", "金融", "航運", "電子下游", "傳產", "生技醫療", "觀光餐飲",
        "塑化", "鋼鐵", "電動車", "綠能", "AI 應用", "光電" 等
- themes: []（不抽）
- tickers: []（不抽）

### 若 article_type='macro'（大盤總經）
- macro_topic: str，**1 個**之中：
  "rate" (利率) / "inflation" (通膨/CPI) / "currency" (匯率) /
  "fiscal" (財政/政策) / "geopolitical" (地緣政治) / "policy" (法規) /
  "commodity" (原物料/油金) / "global_market" (美股/國際盤) / "labor" (就業)
- themes: []（不抽）
- tickers: []（不抽）

### 若 article_type='price_only'（純漲跌報價）
- themes: [] / tickers: []（不抽）
- 仍給 sentiment / tone / confidence

輸出格式：JSON array
`[{{"id": 1, "article_type": "...", "themes": [...], "forward_eps_change": null, ...}}, ...]`
**只輸出 JSON**，不要加 markdown fence、不要加說明文字。
未填欄位用 null，不要省略。

新聞清單：

{articles_text}
"""


def call_claude_sonnet(prompt: str) -> tuple[str, str | None]:
    """呼叫 Claude CLI（per LLM 規範用 sonnet + 10 min timeout）。

    Windows 平台用 stdin pipe 傳長 prompt (26KB+) 在 shell=True 時會被截
    （symptom: 開頭 5-10KB 的 model output 不見）。改用 stdin direct + shell=False。
    用 --output-format json 拿包含 result field 的 envelope，更可靠的 parse。
    """
    # 2026-05-21: --effort xhigh (claude -p 不繼承 settings.json effortLevel,必須 CLI 帶)
    cmd = [_CLAUDE_CLI, '-p', '--model', 'sonnet', '--effort', 'xhigh', '--output-format', 'json']
    try:
        result = subprocess.run(
            cmd,
            input=prompt,
            capture_output=True, text=True, timeout=CLAUDE_TIMEOUT,
            encoding='utf-8', errors='replace',
            shell=False,
        )
    except subprocess.TimeoutExpired:
        return '', f'claude CLI timeout after {CLAUDE_TIMEOUT}s'
    except FileNotFoundError:
        return '', 'claude CLI not found'
    if result.returncode != 0:
        return result.stdout or '', f'claude exit {result.returncode}: {result.stderr[:300]}'

    # 解外層 envelope 拿 result field
    raw = result.stdout
    try:
        envelope = json.loads(raw)
        text = envelope.get('result', '')
        if envelope.get('is_error'):
            return text, f'claude is_error=true (api_error_status={envelope.get("api_error_status")})'
        return text, None
    except json.JSONDecodeError as e:
        logger.warning("Claude JSON envelope parse failed: %s, returning raw", e)
        return raw, None


def _find_matching_bracket(s: str, start: int) -> int:
    """從 s[start] 是 '[' 開始找匹配的 ']' (字串中 [] 不算 depth)。

    回傳匹配的 ] 位置，找不到回 -1。處理 string literal 內的 [] 不增減 depth。
    """
    if start >= len(s) or s[start] != '[':
        return -1
    depth = 0
    in_string = False
    escape_next = False
    for i in range(start, len(s)):
        c = s[i]
        if escape_next:
            escape_next = False
            continue
        if c == '\\':
            escape_next = True
            continue
        if c == '"':
            in_string = not in_string
            continue
        if in_string:
            continue
        if c == '[':
            depth += 1
        elif c == ']':
            depth -= 1
            if depth == 0:
                return i
    return -1


def parse_json_response(output: str) -> list[dict] | None:
    """容錯 JSON parse (markdown fence / 前後文字 / 開頭被截掉)。"""
    s = output.strip()
    # strip markdown fences
    if s.startswith('```'):
        lines = s.split('\n')
        s = '\n'.join(lines[1:-1] if len(lines) >= 3 else lines)
        if s.startswith('json'):
            s = s[4:].lstrip()

    # 1) 正常 case: [{...}, {...}] — 用 bracket-matching 找正確結尾
    # (avoid rfind(']') misfiring on `[]` literals in trailing markdown)
    start = s.find('[')
    if start >= 0:
        end = _find_matching_bracket(s, start)
        if end > start:
            try:
                return json.loads(s[start:end + 1])
            except json.JSONDecodeError:
                pass

    # 2) 開頭截斷 case: 直接是 {"id":N,...},{"id":N+1,...},...]
    # 也處理 trailing comma / missing 開頭 [
    if s.startswith('{'):
        # 補開頭 [，若結尾沒 ] 也補上
        candidate = s
        if not candidate.endswith(']'):
            candidate = candidate.rstrip(', \n\t') + ']'
        candidate = '[' + candidate
        try:
            return json.loads(candidate)
        except json.JSONDecodeError as e:
            logger.warning("JSON parse failed (recovery attempt): %s", e)

    logger.warning("JSON parse failed: 找不到 valid array")
    return None


def merge_extracted_batch(batch, extracted):
    """Keep original article identity and map the classified fields by batch-local ID."""
    merged = []
    # Map id (1..N) back to article
    for local_i, a in enumerate(batch, 1):
        match = next((e for e in extracted
                      if e.get('id') in (local_i, str(local_i),
                                         f'Article {local_i}')), None)
        if not match:
            continue
        merged.append({
            **a,
            'article_type': match.get('article_type', 'individual'),
            'themes': match.get('themes', []),
            'tickers': match.get('tickers', []),
            'sector_tag': match.get('sector_tag', ''),
            'macro_topic': match.get('macro_topic', ''),
            'sentiment': match.get('sentiment', 0.0),
            'tone': match.get('tone', 'neutral'),
            'confidence': match.get('confidence', 0),
            'forward_eps_change': match.get('forward_eps_change', '') or '',
            'forward_revenue_guidance': match.get('forward_revenue_guidance', '') or '',
            'forward_gross_margin': match.get('forward_gross_margin', '') or '',
            'key_capacity_event': match.get('key_capacity_event', '') or '',
            'q_period': match.get('q_period', '') or '',
            'target_prices': match.get('target_prices', []) or [],
            'material_event_type': match.get('material_event_type', '') or '',
            'material_event_tickers': match.get('material_event_tickers'),
        })
    return merged


def material_event_subjects(article):
    """Use named participants; older single-stock articles have one unambiguous subject."""
    tickers = [str(t) for t in (article.get('tickers') or []) if t]
    subjects = article.get('material_event_tickers')
    if subjects is None:
        return tickers if len(set(tickers)) == 1 else []
    if not isinstance(subjects, list):
        return []
    return [str(t) for t in subjects if str(t) in tickers]


def _build_rows(merged: list[dict]) -> list[dict]:
    """Expand merged articles into archive rows (Phase 0 Commit 3: 4-class).

    依 article_type 行為：
    - individual: ticker × theme expand (沿用舊邏輯)，必填 themes + tickers
    - sector: 1 row, theme/ticker 留空，填 sector_tag
    - macro: 1 row, theme/ticker 留空，填 macro_topic
    - price_only: 1 row, 全留空（archive 保留為未來研究, derived 不讀）

    Backward compat: article_type 缺失 (legacy 第三輪前) → default 'individual',
    與舊行為一致（必須有 themes + tickers 才寫）。

    Schema (Commit 3 後 14 欄):
    date / source / ticker / theme / sentiment / tone / confidence /
    title / link / extract_version / normalized_title_hash / event_id /
    article_type / sector_tag / macro_topic
    """
    rows = []
    for a in merged:
        article_type = (a.get('article_type') or 'individual').strip().lower()
        title = str(a.get('title', ''))[:200]
        title_hash = normalize_title_hash(title)
        date_str = str(a.get('date', ''))
        event_id = compute_event_id(title_hash, date_str)

        if article_type not in {'individual', 'sector', 'macro', 'price_only'}:
            logger.warning("Unknown article_type=%r, fallback to individual", article_type)
            article_type = 'individual'

        # 共通 base row template
        base = {
            'date': a.get('date'),
            'source': a.get('source', ''),
            'sentiment': float(a.get('sentiment', 0.0) or 0.0),
            'tone': str(a.get('tone', 'neutral')),
            'confidence': int(a.get('confidence', 0) or 0),
            'title': title,
            'link': str(a.get('link', '')),
            'extract_version': EXTRACT_VERSION,
            'normalized_title_hash': title_hash,
            'event_id': event_id,
            'article_type': article_type,
            'sector_tag': str(a.get('sector_tag', '') or ''),
            'macro_topic': str(a.get('macro_topic', '') or ''),
            # Commit 4 (BLOCKER #5): full body archive (≤1500 chars) for re-extract
            'body_full': str(a.get('body_full', '') or '')[:BODY_FULL_MAX_CHARS],
            'body_status': str(a.get('body_status', 'summary_only') or 'summary_only'),
            # Phase 1 #1: earnings call schema (default '' = null/not 法說會)
            'forward_eps_change': str(a.get('forward_eps_change', '') or ''),
            'forward_revenue_guidance': str(a.get('forward_revenue_guidance', '') or ''),
            'forward_gross_margin': str(a.get('forward_gross_margin', '') or ''),
            'key_capacity_event': str(a.get('key_capacity_event', '') or ''),
            'q_period': str(a.get('q_period', '') or ''),
            'target_prices_json': '[]',
            'material_event_type': '',
        }

        if article_type != 'individual':
            rows.append({**base, 'ticker': '', 'theme': ''})
            continue

        themes = a.get('themes') or []
        if not themes:
            rows.append({**base, 'ticker': '', 'theme': '', 'article_type': 'price_only'})
            continue

        tickers = list(dict.fromkeys(str(t) for t in (a.get('tickers') or []) if t))
        subjects = material_event_subjects(a)
        targets = a.get('target_prices') or []
        for ticker in tickers or ['']:
            assigned = [p for p in targets if isinstance(p, dict) and ticker and
                        (str(p.get('ticker') or '') == ticker or (len(tickers) == 1 and not p.get('ticker')))]
            stock_row = {**base, 'ticker': ticker, 'target_prices_json': json.dumps(assigned, ensure_ascii=False)}
            if ticker in subjects:
                stock_row['material_event_type'] = str(a.get('material_event_type') or '')
            rows.extend({**stock_row, 'theme': str(theme)} for theme in themes)

    return rows


def _atomic_write_parquet(df, path: Path) -> None:
    """Atomic parquet write with .tmp → os.replace + retry (BLOCKER #3).

    Windows os.replace 對被讀取中的檔 raise PermissionError，加 3× retry。
    """
    import os
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix('.tmp')
    df.to_parquet(tmp, index=False)
    last_err = None
    for attempt in range(3):
        try:
            os.replace(tmp, path)
            return
        except PermissionError as e:
            last_err = e
            time.sleep(0.2 * (attempt + 1))
    raise IOError(f"atomic swap failed after 3 retries: {path}: {last_err}")


def news_detection_dates(end_date=None, start_date=None):
    """The midnight run summarizes the last completed Taiwan calendar day."""
    import pandas as pd
    end = (pd.Timestamp(end_date).normalize() if end_date else
           pd.Timestamp.now(tz='Asia/Taipei').tz_localize(None).normalize() - pd.Timedelta(days=1))
    start = pd.Timestamp(start_date).normalize() if start_date else end
    if start > end:
        raise ValueError('--since 必須早於或等於 --date')
    return pd.date_range(start, end, freq='D')


def write_news_detections(path, day, signals):
    """Replace one observed date's signals. Keep other dates when replaying an archive."""
    import pandas as pd
    from filelock import FileLock
    path.parent.mkdir(parents=True, exist_ok=True)
    with FileLock(str(path) + '.lock'):
        old = pd.read_parquet(path) if path.exists() else pd.DataFrame()
        if old.empty and signals.empty and path.exists():
            return
        if not old.empty:
            keep = pd.to_datetime(old['detection_date']).dt.normalize().ne(day)
            if signals.empty and keep.all():
                return
            old = old[keep]
        combined = pd.concat([old, signals], ignore_index=True)
        if not combined.empty:
            combined = combined.sort_values('detection_date', ascending=False, kind='stable')
        _atomic_write_parquet(combined, path)


def _partition_for_article(article_date: str) -> str:
    """Map article publish_date 'YYYY-MM-DD' to partition 'YYYY-MM' (BLOCKER #4).

    Fallback to current month if publish_date 解析失敗（避免 lose article）。
    """
    if article_date and len(article_date) >= 7:
        # 'YYYY-MM-DD' or 'YYYY-MM' prefix
        candidate = article_date[:7]
        if len(candidate) == 7 and candidate[4] == '-':
            return candidate
    # Fallback: today's YYYY-MM
    return datetime.now().strftime('%Y-%m')


def append_to_archive(rows: list[dict]) -> dict:
    """Append rows into monthly-partitioned archive (新 SoT, 永久, append-only).

    Path: data_cache/news_archive/YYYY-MM/articles.parquet
    Partition key = article.date (publish_date), NOT now() — BLOCKER #4
    Atomic swap on write — BLOCKER #3
    No dedupe, no TTL — archive 是永久 SoT (Commit 4 後 + Commit 2 加 dedupe key)
    """
    import pandas as pd
    if not rows:
        return {'rows_added': 0, 'partitions': []}

    # Group rows by partition (publish_date YYYY-MM)
    by_partition: dict[str, list[dict]] = {}
    for r in rows:
        part = _partition_for_article(r.get('date', ''))
        by_partition.setdefault(part, []).append(r)

    partitions_written = []
    rows_added = 0
    for part, part_rows in by_partition.items():
        path = ARCHIVE_DIR / part / 'articles.parquet'
        new_df = pd.DataFrame(part_rows)
        if path.exists():
            try:
                existing = pd.read_parquet(path)
                combined = pd.concat([existing, new_df], ignore_index=True)
            except Exception as e:
                logger.warning("讀 archive %s 失敗，重建: %s", path, e)
                combined = new_df
        else:
            combined = new_df
        _atomic_write_parquet(combined, path)
        partitions_written.append({'partition': part, 'rows': len(part_rows),
                                   'total': len(combined)})
        rows_added += len(part_rows)

    return {'rows_added': rows_added, 'partitions': partitions_written}


def aggregate_to_parquet(merged: list[dict]) -> dict:
    """Dual-write: append into archive (new SoT) + legacy parquet (backup + fallback).

    News Initiative Phase 0:
    - Archive (新): data_cache/news_archive/YYYY-MM/articles.parquet 永久 append (SoT)
    - Legacy (舊): data/news_themes.parquet 30d TTL, dual-write 永久保留供 reader
      fallback 與 backup (Robustness > cleanliness, see
      feedback_keep_backup_dual_write.md)
    """
    import pandas as pd

    rows = _build_rows(merged)
    if not rows:
        return {'rows_added': 0, 'rows_total': 0, 'archive': {}}

    # 1. Write to archive (新 SoT, 永久, partition by publish_date)
    archive_stats = append_to_archive(rows)
    logger.info("Archive write: +%d rows, partitions=%s",
                archive_stats['rows_added'],
                [p['partition'] for p in archive_stats['partitions']])

    # 2. Dual-write to legacy parquet (永久保留: backup + reader fallback graceful degradation)
    new_df = pd.DataFrame(rows)
    if AGG_PATH.exists():
        try:
            existing = pd.read_parquet(AGG_PATH)
            combined = pd.concat([existing, new_df], ignore_index=True)
        except Exception as e:
            logger.warning("讀 legacy %s 失敗，重建: %s", AGG_PATH, e)
            combined = new_df
    else:
        combined = new_df

    # legacy: dedupe + 30 天 TTL (與舊行為一致)
    # 注意 extract_version 不進 dedupe key (避免新欄位破壞 dedupe)
    combined = combined.drop_duplicates(
        subset=['date', 'ticker', 'theme', 'title'], keep='last'
    )
    combined['date'] = pd.to_datetime(combined['date'], errors='coerce')
    cutoff = pd.Timestamp.now().normalize() - pd.Timedelta(days=NEWS_TTL_DAYS)
    combined = combined[combined['date'] >= cutoff].copy()
    combined['date'] = combined['date'].dt.strftime('%Y-%m-%d')

    _atomic_write_parquet(combined, AGG_PATH)
    return {
        'rows_added': len(new_df),
        'rows_total': len(combined),
        'tickers_total': combined['ticker'].nunique(),
        'themes_total': combined['theme'].nunique(),
        'archive': archive_stats,
    }


def migrate_legacy_to_archive() -> dict:
    """One-shot: backfill existing data/news_themes.parquet rows into archive.

    Run via `python tools/news_theme_extract.py --migrate-legacy`.
    Only run once at News Initiative Phase 0 Commit 1 setup.
    Idempotent: 若 archive partition 已有同 (date, ticker, theme, title) 不重複加。
    """
    import pandas as pd

    if not AGG_PATH.exists():
        logger.error("Legacy parquet not found: %s", AGG_PATH)
        return {'rows_migrated': 0, 'partitions': []}

    legacy = pd.read_parquet(AGG_PATH)
    if legacy.empty:
        logger.info("Legacy parquet empty, nothing to migrate")
        return {'rows_migrated': 0, 'partitions': []}

    # 補 extract_version 欄位 (legacy 沒有)
    if 'extract_version' not in legacy.columns:
        legacy['extract_version'] = EXTRACT_VERSION

    # BLOCKER #1 (Commit 2): backfill normalized_title_hash + event_id
    if 'normalized_title_hash' not in legacy.columns:
        legacy['normalized_title_hash'] = legacy['title'].astype(str).map(
            normalize_title_hash
        )
    if 'event_id' not in legacy.columns:
        legacy['event_id'] = [
            compute_event_id(h, d)
            for h, d in zip(legacy['normalized_title_hash'].astype(str),
                            legacy['date'].astype(str))
        ]
    # Commit 3: backfill article_type + sector_tag + macro_topic (BLOCKER #2 default rule)
    # legacy 全是 individual (有 ticker + theme 才進 archive)
    if 'article_type' not in legacy.columns:
        legacy['article_type'] = 'individual'
    if 'sector_tag' not in legacy.columns:
        legacy['sector_tag'] = ''
    if 'macro_topic' not in legacy.columns:
        legacy['macro_topic'] = ''
    # Commit 4: backfill body_full + body_status (BLOCKER #5; legacy 沒抓全文)
    if 'body_full' not in legacy.columns:
        legacy['body_full'] = ''  # legacy 無全文; future re-extract 失敗
    if 'body_status' not in legacy.columns:
        legacy['body_status'] = 'legacy_no_body'
    # Phase 1 #1: earnings call schema (legacy/v1 default '' = null)
    for col in ('forward_eps_change', 'forward_revenue_guidance',
                'forward_gross_margin', 'key_capacity_event', 'q_period'):
        if col not in legacy.columns:
            legacy[col] = ''

    logger.info("Legacy parquet: %d rows, dates %s..%s",
                len(legacy), legacy['date'].min(), legacy['date'].max())

    # Group by partition
    legacy['_partition'] = legacy['date'].astype(str).str[:7]
    parts_summary = []
    total_added = 0
    for part, sub in legacy.groupby('_partition'):
        sub = sub.drop(columns=['_partition'])
        path = ARCHIVE_DIR / part / 'articles.parquet'
        if path.exists():
            existing = pd.read_parquet(path)
            # Schema bump backfill (idempotent across re-runs after schema changes)
            if 'extract_version' not in existing.columns:
                existing['extract_version'] = EXTRACT_VERSION
            if 'normalized_title_hash' not in existing.columns:
                existing['normalized_title_hash'] = existing['title'].astype(str).map(
                    normalize_title_hash
                )
            if 'event_id' not in existing.columns:
                existing['event_id'] = [
                    compute_event_id(h, d)
                    for h, d in zip(existing['normalized_title_hash'].astype(str),
                                    existing['date'].astype(str))
                ]
            if 'article_type' not in existing.columns:
                existing['article_type'] = 'individual'
            if 'sector_tag' not in existing.columns:
                existing['sector_tag'] = ''
            if 'macro_topic' not in existing.columns:
                existing['macro_topic'] = ''
            if 'body_full' not in existing.columns:
                existing['body_full'] = ''
            if 'body_status' not in existing.columns:
                existing['body_status'] = 'legacy_no_body'
            for col in ('forward_eps_change', 'forward_revenue_guidance',
                        'forward_gross_margin', 'key_capacity_event', 'q_period'):
                if col not in existing.columns:
                    existing[col] = ''
            # idempotent: dedupe by (date, ticker, theme, title)
            combined = pd.concat([existing, sub], ignore_index=True)
            before = len(existing)
            combined = combined.drop_duplicates(
                subset=['date', 'ticker', 'theme', 'title'], keep='first'
            )
            added = len(combined) - before
        else:
            combined = sub
            added = len(sub)
        _atomic_write_parquet(combined, path)
        parts_summary.append({'partition': part, 'rows_in_legacy': len(sub),
                              'rows_added': added, 'total_after': len(combined)})
        total_added += added
        logger.info("  Partition %s: +%d rows (legacy had %d, archive total now %d)",
                    part, added, len(sub), len(combined))

    return {'rows_migrated': total_added, 'partitions': parts_summary}


def _read_archive_partitions(cutoff_partition: str):
    """Read archive partitions >= cutoff_partition (YYYY-MM format).

    Returns concatenated DataFrame, or empty DataFrame if no partitions found.
    """
    import pandas as pd
    dfs = []
    if not ARCHIVE_DIR.exists():
        return pd.DataFrame(), 0
    for part_dir in sorted(ARCHIVE_DIR.iterdir()):
        if not part_dir.is_dir():
            continue
        if part_dir.name < cutoff_partition:
            continue
        path = part_dir / 'articles.parquet'
        if path.exists():
            try:
                dfs.append(pd.read_parquet(path))
            except Exception as e:
                logger.warning("Read archive %s failed: %s", path, e)
    if not dfs:
        return pd.DataFrame(), 0
    combined = pd.concat(dfs, ignore_index=True)
    return combined, len(dfs)


def rebuild_hot_view() -> dict:
    """Rebuild data/news/articles_recent.parquet from archive last 90 days.

    Idempotent: 完全 rebuild from archive，atomic swap (BLOCKER #3)。
    Source: archive partitions touching last 90d window.
    Filter: keep rows where date >= today-90d (some old rows may be in
            newer partitions if articles backfilled cross-month).
    """
    import pandas as pd
    cutoff_dt = datetime.now() - timedelta(days=HOT_VIEW_DAYS)
    cutoff_date = cutoff_dt.strftime('%Y-%m-%d')
    cutoff_partition = cutoff_dt.strftime('%Y-%m')

    df, n_parts = _read_archive_partitions(cutoff_partition)
    if df.empty:
        logger.warning("No archive partitions for hot view rebuild (cutoff=%s)",
                       cutoff_partition)
        # Write empty parquet so reader doesn't fail
        empty = pd.DataFrame(columns=[
            'date', 'source', 'ticker', 'theme', 'sentiment', 'tone',
            'confidence', 'title', 'link', 'extract_version',
            'normalized_title_hash', 'event_id', 'article_type',
            'sector_tag', 'macro_topic', 'body_full', 'body_status',
        ])
        _atomic_write_parquet(empty, HOT_VIEW_PATH)
        return {'rows': 0, 'partitions_read': 0}

    df = df[df['date'].astype(str) >= cutoff_date].copy()
    _atomic_write_parquet(df, HOT_VIEW_PATH)
    return {'rows': len(df), 'partitions_read': n_parts}


def rebuild_themes_core() -> dict:
    """Rebuild data/news/themes_core.parquet — sticky themes (≥ N counts in 1y).

    Logic per BLOCKER #1:
    1. Read archive last 1y, filter article_type='individual' + non-empty
       ticker + theme (sector/macro/price_only 不入 themes_core)
    2. Dedupe by event_id (count 灌水防護 — cnyes + UDN 同事件不重複計分)
    3. Group by (ticker, theme), count event_id; keep count >= MIN_COUNT
    4. Output schema: ticker / theme / count / first_seen / last_seen / sentiment_avg

    Idempotent: from-scratch rebuild from archive, atomic swap.
    """
    import pandas as pd
    cutoff_dt = datetime.now() - timedelta(days=THEMES_CORE_LOOKBACK_DAYS)
    cutoff_partition = cutoff_dt.strftime('%Y-%m')

    df, _ = _read_archive_partitions(cutoff_partition)
    empty_schema = pd.DataFrame(columns=[
        'ticker', 'theme', 'count', 'first_seen', 'last_seen', 'sentiment_avg',
    ])

    if df.empty:
        _atomic_write_parquet(empty_schema, THEMES_CORE_PATH)
        return {'tickers': 0, 'themes': 0, 'rows': 0}

    # Filter individual articles with ticker + theme
    if 'article_type' in df.columns:
        df = df[df['article_type'] == 'individual']
    df = df[(df['ticker'].astype(str) != '') &
            (df['theme'].astype(str) != '')].copy()

    if df.empty:
        _atomic_write_parquet(empty_schema, THEMES_CORE_PATH)
        return {'tickers': 0, 'themes': 0, 'rows': 0}

    # BLOCKER #1: dedupe by event_id 防同事件灌水 themes_core 晉升門檻
    df = dedupe_by_event_id(df)

    # Phase 1+ theme variant normalize: 「ABF 載板」「ABF載板」合併計票
    # (canonical_key 用於 groupby, display theme 用最常見 variant)
    df['theme_key'] = df['theme'].astype(str).map(normalize_theme_key)
    agg = df.groupby(['ticker', 'theme_key'], as_index=False).agg(
        theme=('theme', lambda s: pick_canonical_theme(s.tolist())),
        count=('event_id', 'count'),
        first_seen=('date', 'min'),
        last_seen=('date', 'max'),
        sentiment_avg=('sentiment', 'mean'),
    )
    agg = agg.drop(columns=['theme_key'])

    sticky = agg[agg['count'] >= THEMES_CORE_MIN_COUNT].copy()
    _atomic_write_parquet(sticky, THEMES_CORE_PATH)
    return {
        'tickers': int(sticky['ticker'].nunique()) if not sticky.empty else 0,
        'themes': int(sticky['theme'].nunique()) if not sticky.empty else 0,
        'rows': len(sticky),
    }


def rebuild_earnings_schema() -> dict:
    """Rebuild data/news/earnings_schema.parquet — 法說會 forward guidance (Phase 1 #1b).

    Logic:
    1. Read archive last 1y (法說會 sample 稀疏，不限 90d hot view)
    2. Filter article_type='individual' + 非空 ticker
    3. Filter rows with ANY non-empty earnings field (forward_*/key_capacity_event/q_period)
    4. Dedupe by event_id (BLOCKER #1) — 同事件 cnyes+UDN 不灌水
    5. Output schema: ticker / date / source / q_period / forward_eps_change /
       forward_revenue_guidance / forward_gross_margin / key_capacity_event /
       sentiment / confidence / event_id / title

    Council BLOCKER #7: 此 derived 僅進 AI 報告 [FORWARD_GUIDANCE] (informational),
    不入 scanner 排序 (validation_spec 過閘門才考慮)。
    """
    import pandas as pd
    cutoff_dt = datetime.now() - timedelta(days=THEMES_CORE_LOOKBACK_DAYS)
    cutoff_partition = cutoff_dt.strftime('%Y-%m')
    earn_cols = ['forward_eps_change', 'forward_revenue_guidance',
                 'forward_gross_margin', 'key_capacity_event', 'q_period']
    out_cols = ['ticker', 'date', 'source', 'title', 'sentiment', 'confidence',
                'event_id'] + earn_cols
    empty_schema = pd.DataFrame(columns=out_cols)

    df, _ = _read_archive_partitions(cutoff_partition)
    if df.empty:
        _atomic_write_parquet(empty_schema, EARNINGS_SCHEMA_PATH)
        return {'rows': 0, 'tickers': 0, 'q_periods': 0}

    # Filter individual articles with ticker + earnings fields
    if 'article_type' in df.columns:
        df = df[df['article_type'] == 'individual']
    df = df[df['ticker'].astype(str) != ''].copy()

    # Filter: 至少一個 earnings 欄位非空
    earn_present = [col for col in earn_cols if col in df.columns]
    if not earn_present:
        _atomic_write_parquet(empty_schema, EARNINGS_SCHEMA_PATH)
        return {'rows': 0, 'tickers': 0, 'q_periods': 0}
    has_earn = pd.Series(False, index=df.index)
    for col in earn_present:
        has_earn = has_earn | (df[col].astype(str) != '')
    df = df[has_earn].copy()

    if df.empty:
        _atomic_write_parquet(empty_schema, EARNINGS_SCHEMA_PATH)
        return {'rows': 0, 'tickers': 0, 'q_periods': 0}

    # BLOCKER #1: dedupe by (event_id, ticker) — forward guidance 不關 theme 維度
    # (一篇法說會新聞 LLM attach N themes 不該變 N row 灌水)
    df = dedupe_by_event_ticker(df)

    # Output subset (only relevant columns)
    avail_cols = [c for c in out_cols if c in df.columns]
    out_df = df[avail_cols].copy()

    _atomic_write_parquet(out_df, EARNINGS_SCHEMA_PATH)
    return {
        'rows': len(out_df),
        'tickers': int(out_df['ticker'].nunique()),
        'q_periods': int((out_df['q_period'].astype(str) != '').sum()) if 'q_period' in out_df.columns else 0,
    }


def rebuild_analyst_targets() -> dict:
    """Rebuild data/news/analyst_targets.parquet — 券商目標價歷史 (Phase 1 #3).

    Logic:
    1. Read archive last 1y (升降評稀疏不限 90d hot view)
    2. Filter article_type='individual' + 非空 ticker + target_prices_json != '[]'
    3. Explode target_prices JSON → 1 row per (event, ticker, broker)
    4. Deduplicate the same quote across themes; retain distinct prices from unnamed sources.
    5. Output schema: ticker / date / source / event_id / broker / target_price /
       rating / sentiment / confidence / title

    Council BLOCKER #7: informational only, 不入 scanner 排序。
    """
    import pandas as pd
    cutoff_dt = datetime.now() - timedelta(days=THEMES_CORE_LOOKBACK_DAYS)
    cutoff_partition = cutoff_dt.strftime('%Y-%m')
    out_cols = ['ticker', 'date', 'source', 'event_id', 'broker', 'target_price', 'currency',
                'rating', 'sentiment', 'confidence', 'title']
    empty_schema = pd.DataFrame(columns=out_cols)

    df, _ = _read_archive_partitions(cutoff_partition)
    if df.empty or 'target_prices_json' not in df.columns:
        _atomic_write_parquet(empty_schema, ANALYST_TARGETS_PATH)
        return {'rows': 0, 'tickers': 0, 'brokers': 0}

    if 'article_type' in df.columns:
        df = df[df['article_type'] == 'individual']
    df = df[df['ticker'].astype(str) != ''].copy()
    df = df[df['target_prices_json'].astype(str).str.strip().isin(['', '[]']) == False].copy()

    if df.empty:
        _atomic_write_parquet(empty_schema, ANALYST_TARGETS_PATH)
        return {'rows': 0, 'tickers': 0, 'brokers': 0}

    # explode JSON
    rows = []
    for _, r in df.iterrows():
        try:
            targets = json.loads(r['target_prices_json'])
        except (json.JSONDecodeError, TypeError):
            continue
        if not isinstance(targets, list):
            continue
        for t in targets:
            if not isinstance(t, dict):
                continue
            broker = str(t.get('broker', '') or '').strip()
            try:
                price = float(t.get('price', 0) or 0)
            except (TypeError, ValueError):
                continue
            if not 0 < price < float('inf'):
                continue
            rating = str(t.get('rating', '') or '').strip()[:20]
            rows.append({
                'ticker': str(r['ticker']),
                'date': str(r['date']),
                'source': str(r.get('source', '')),
                'event_id': str(r.get('event_id', '')),
                'broker': broker[:30],
                'target_price': price,
                'currency': str(t.get('currency') or '').strip().upper(),
                'rating': rating,
                'sentiment': float(r.get('sentiment', 0.0) or 0.0),
                'confidence': int(r.get('confidence', 0) or 0),
                'title': str(r.get('title', ''))[:100],
            })
    if not rows:
        _atomic_write_parquet(empty_schema, ANALYST_TARGETS_PATH)
        return {'rows': 0, 'tickers': 0, 'brokers': 0}

    out_df = pd.DataFrame(rows)
    # Multiple quotes, including unnamed sources, can occur in the same article.
    out_df = out_df.sort_values('confidence', ascending=False)
    out_df = out_df.drop_duplicates(
        subset=['event_id', 'ticker', 'broker', 'target_price', 'currency'], keep='first')
    out_df = out_df.sort_values('date', ascending=False).reset_index(drop=True)

    _atomic_write_parquet(out_df, ANALYST_TARGETS_PATH)
    return {
        'rows': len(out_df),
        'tickers': int(out_df['ticker'].nunique()),
        'brokers': int(out_df.loc[out_df['broker'].ne(''), 'broker'].nunique()),
    }


def rebuild_material_events() -> dict:
    """Rebuild data/news/material_events.parquet — 重大事件 (Phase 1 #6).

    Logic:
    1. Read archive last 1y (重大事件稀疏)
    2. Filter article_type='individual' + 非空 ticker + material_event_type 非空
    3. Dedupe by (event_id, ticker, material_event_type) keep first
    4. Output schema: ticker / date / source / event_id / material_event_type /
       event_source ('news_inferred' / future 'mops_official') / sentiment /
       confidence / title / link

    Council BLOCKER #7: informational only, 不入 scanner ranking.
    場景 D (data_integration.md): MOPS 解禁時切 dual source, keep 'mops_official'。
    """
    import pandas as pd
    cutoff_dt = datetime.now() - timedelta(days=THEMES_CORE_LOOKBACK_DAYS)
    cutoff_partition = cutoff_dt.strftime('%Y-%m')
    out_cols = ['ticker', 'date', 'source', 'event_id', 'material_event_type',
                'event_source', 'sentiment', 'confidence', 'title', 'link']
    empty_schema = pd.DataFrame(columns=out_cols)

    df, _ = _read_archive_partitions(cutoff_partition)
    if df.empty or 'material_event_type' not in df.columns:
        _atomic_write_parquet(empty_schema, MATERIAL_EVENTS_PATH)
        return {'rows': 0, 'tickers': 0, 'event_types': 0}

    if 'article_type' in df.columns:
        df = df[df['article_type'] == 'individual']
    df = df[df['ticker'].astype(str) != ''].copy()
    # 排除 LLM 沒抽到 (legacy v1/v2 default = None / NaN) — astype(str) 會把
    # None 變成 'None'，必須過濾，否則 79 row noise 全進 panel
    valid_types = {'merger', 'buyback', 'lawsuit', 'capital_reduction',
                   'penalty', 'major_contract'}
    df = df[df['material_event_type'].astype(str).isin(valid_types)].copy()

    if df.empty:
        _atomic_write_parquet(empty_schema, MATERIAL_EVENTS_PATH)
        return {'rows': 0, 'tickers': 0, 'event_types': 0}

    # Dedupe by (event_id, ticker, material_event_type) keep first
    df = df.sort_values('confidence', ascending=False)
    df = df.drop_duplicates(
        subset=['event_id', 'ticker', 'material_event_type'], keep='first')

    out_df = pd.DataFrame({
        'ticker': df['ticker'].astype(str),
        'date': df['date'].astype(str),
        'source': df.get('source', '').astype(str),
        'event_id': df['event_id'].astype(str),
        'material_event_type': df['material_event_type'].astype(str),
        'event_source': 'news_inferred',  # 場景 D: 未來 MOPS 加 'mops_official'
        'sentiment': df['sentiment'].astype(float),
        'confidence': df['confidence'].astype(int),
        'title': df['title'].astype(str).str.slice(0, 100),
        'link': df.get('link', '').astype(str),
    }).sort_values('date', ascending=False).reset_index(drop=True)

    _atomic_write_parquet(out_df, MATERIAL_EVENTS_PATH)
    return {
        'rows': len(out_df),
        'tickers': int(out_df['ticker'].nunique()),
        'event_types': int(out_df['material_event_type'].nunique()),
    }


def rebuild_all_derived() -> dict:
    """Rebuild hot view + all derived parquets from archive.

    Phase 0: hot view + themes_core.
    Phase 1 #1b: + earnings_schema.
    Phase 1 #3: + analyst_targets.
    Phase 1 #6: + material_events.
    """
    out = {}
    out['hot_view'] = rebuild_hot_view()
    out['themes_core'] = rebuild_themes_core()
    out['earnings_schema'] = rebuild_earnings_schema()
    out['analyst_targets'] = rebuild_analyst_targets()
    out['material_events'] = rebuild_material_events()
    return out


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--dry-run', action='store_true', help='只抓不解析 LLM')
    parser.add_argument('--no-aggregate', action='store_true',
                        help='解析但不 append 進 parquet (debug 用)')
    parser.add_argument('--days', type=int, default=7)
    parser.add_argument('--max-per-query', type=int, default=8)
    parser.add_argument('--migrate-legacy', action='store_true',
                        help='One-shot backfill data/news_themes.parquet → '
                             'data_cache/news_archive/YYYY-MM/ (Phase 0 Commit 1 only)')
    parser.add_argument('--rebuild-only', action='store_true',
                        help='Skip fetcher + LLM, only rebuild hot view + derived '
                             'parquets from existing archive (Phase 0 Commit 5+)')
    args = parser.parse_args()

    # Migration shortcut (no LLM call)
    if args.migrate_legacy:
        result = migrate_legacy_to_archive()
        logger.info("Migration done: %d rows migrated across %d partitions",
                    result['rows_migrated'], len(result['partitions']))
        for p in result['partitions']:
            logger.info("  %s: +%d rows (total %d)",
                        p['partition'], p['rows_added'], p['total_after'])
        # Rebuild hot view + derived after migration
        rebuild_stats = rebuild_all_derived()
        logger.info("Hot view: %d rows; themes_core: %d (%d tickers × %d themes); "
                    "earnings_schema: %d rows (%d tickers, %d q_period entries)",
                    rebuild_stats['hot_view']['rows'],
                    rebuild_stats['themes_core']['rows'],
                    rebuild_stats['themes_core']['tickers'],
                    rebuild_stats['themes_core']['themes'],
                    rebuild_stats['earnings_schema']['rows'],
                    rebuild_stats['earnings_schema']['tickers'],
                    rebuild_stats['earnings_schema']['q_periods'])
        return

    # Rebuild-only shortcut (no fetcher/LLM)
    if args.rebuild_only:
        rebuild_stats = rebuild_all_derived()
        logger.info("Hot view: %d rows; themes_core: %d (%d tickers × %d themes); "
                    "earnings_schema: %d rows (%d tickers, %d q_period entries)",
                    rebuild_stats['hot_view']['rows'],
                    rebuild_stats['themes_core']['rows'],
                    rebuild_stats['themes_core']['tickers'],
                    rebuild_stats['themes_core']['themes'],
                    rebuild_stats['earnings_schema']['rows'],
                    rebuild_stats['earnings_schema']['tickers'],
                    rebuild_stats['earnings_schema']['q_periods'])
        return

    today = datetime.now().strftime('%Y%m%d')
    out_path = OUT_DIR / f'{today}.json'

    # Commit 4 (Council 第四輪 #4): 不 dedupe across sources -- 多 source 同事件
    # 各保留版本，讓「報導密度」可當 signal。同一 source 內仍 dedupe（同 source 同 title
    # 是真重複，不是不同視角）。Cost: ~25% 更多 LLM call，月 ~$1 增量 negligible。
    all_articles = []

    # 1a. 抓 經濟日報 RSS direct (UDN 內部 dedupe 跨 category)
    udn_seen = set()
    for label, url in UDN_RSS_CATS:
        items = fetch_udn_rss(label, url, days=args.days)
        logger.info("[%s] %d articles (RSS direct)", label, len(items))
        for a in items:
            key = (a['source'], a['title'])
            if key in udn_seen:
                continue
            udn_seen.add(key)
            all_articles.append(a)
        time.sleep(0.5)

    # 1b. 抓 cnyes API (cnyes 內部 dedupe 跨 category)
    cnyes_seen = set()
    for label, cat in CNYES_API_CATS:
        items = fetch_cnyes_api(label, cat, limit=CNYES_API_LIMIT, days=args.days)
        logger.info("[%s] %d articles (cnyes API)", label, len(items))
        for a in items:
            key = (a['source'], a['title'])
            if key in cnyes_seen:
                continue
            cnyes_seen.add(key)
            all_articles.append(a)
        time.sleep(0.5)

    logger.info("Total articles (UDN + cnyes, source-internal dedupe only): %d",
                len(all_articles))

    if args.dry_run:
        out_path = OUT_DIR / f'{today}_dry.json'
        out_path.write_text(
            json.dumps(all_articles, ensure_ascii=False, indent=2),
            encoding='utf-8',
        )
        logger.info("Dry run saved to %s", out_path)
        return

    if not all_articles:
        logger.error("No articles fetched, abort")
        sys.exit(1)

    # 2. batch send Claude Sonnet (N=20 per batch, fault-isolated)
    # Why batch=20: single big call (115 articles) hit Windows subprocess
    # stdout truncation (~5KB threshold). 20 articles → output ~2KB safely
    # under threshold, fault-isolated (1 batch fail doesn't kill all).
    BATCH_SIZE = 20
    elapsed_total = 0.0
    raw_outputs = []
    merged = []
    n_batches = (len(all_articles) + BATCH_SIZE - 1) // BATCH_SIZE
    failed_batches = []

    for batch_idx in range(n_batches):
        start = batch_idx * BATCH_SIZE
        batch = all_articles[start:start + BATCH_SIZE]
        prompt = build_extraction_prompt(batch)
        logger.info("Batch %d/%d (%d articles, prompt %d chars)...",
                    batch_idx + 1, n_batches, len(batch), len(prompt))
        t0 = time.time()
        output, err = call_claude_sonnet(prompt)
        elapsed = time.time() - t0
        elapsed_total += elapsed

        if err:
            logger.error("  Batch %d Claude error: %s", batch_idx + 1, err)
            failed_batches.append(batch_idx)
            raw_outputs.append({'batch': batch_idx, 'output': output, 'err': err})
            continue

        extracted = parse_json_response(output)
        if extracted is None:
            logger.error("  Batch %d JSON parse failed", batch_idx + 1)
            failed_batches.append(batch_idx)
            raw_outputs.append({'batch': batch_idx, 'output': output, 'err': 'parse_failed'})
            continue

        merged.extend(merge_extracted_batch(batch, extracted))
        logger.info("  Batch %d done (%.1fs, %d chars output, +%d merged)",
                    batch_idx + 1, elapsed, len(output),
                    sum(1 for e in extracted if e.get('id')))

        time.sleep(2)  # be nice between LLM calls

    elapsed = elapsed_total
    logger.info("All batches done (%.1fs total, %d/%d batches OK, %d articles merged)",
                elapsed_total, n_batches - len(failed_batches), n_batches, len(merged))

    if failed_batches:
        # 失敗的 batch raw 寫出 debug
        (OUT_DIR / f'{today}_failed_batches.json').write_text(
            json.dumps(raw_outputs, ensure_ascii=False, indent=2),
            encoding='utf-8',
        )
        logger.warning("Failed batches: %s (raw saved)", failed_batches)

    if not merged:
        logger.error("No articles successfully extracted, abort")
        sys.exit(1)

    # 3. merge 已在 batch loop 內完成

    # 4. save
    out_path.write_text(
        json.dumps({
            'date': today,
            'n_articles_fetched': len(all_articles),
            'n_articles_extracted': len(merged),
            'sources': ['udn money RSS direct', 'cnyes JSON API'],
            'udn_categories': [c[0] for c in UDN_RSS_CATS],
            'cnyes_categories': [c[0] for c in CNYES_API_CATS],
            'llm_model': 'claude sonnet',
            'elapsed_s': round(elapsed, 1),
            'articles': merged,
        }, ensure_ascii=False, indent=2),
        encoding='utf-8',
    )
    logger.info("Saved %d/%d to %s", len(merged), len(all_articles), out_path)

    # 4b. aggregate to parquet (dual-write archive + legacy)
    if not args.no_aggregate:
        agg = aggregate_to_parquet(merged)
        logger.info("Aggregated to %s: +%d rows, total=%d, tickers=%d, themes=%d",
                    AGG_PATH.name, agg['rows_added'], agg['rows_total'],
                    agg.get('tickers_total', 0), agg.get('themes_total', 0))

        # 4c. Rebuild hot view + derived parquets (Commit 5)
        rebuild_stats = rebuild_all_derived()
        logger.info("Hot view: %d rows; themes_core: %d (%d tickers × %d themes); "
                    "earnings_schema: %d rows (%d tickers, %d q_period entries)",
                    rebuild_stats['hot_view']['rows'],
                    rebuild_stats['themes_core']['rows'],
                    rebuild_stats['themes_core']['tickers'],
                    rebuild_stats['themes_core']['themes'],
                    rebuild_stats['earnings_schema']['rows'],
                    rebuild_stats['earnings_schema']['tickers'],
                    rebuild_stats['earnings_schema']['q_periods'])

    # 5. summary stats
    theme_counts: dict[str, int] = {}
    ticker_counts: dict[str, int] = {}
    for m in merged:
        for t in m.get('themes') or []:
            theme_counts[t] = theme_counts.get(t, 0) + 1
        for tk in m.get('tickers') or []:
            ticker_counts[tk] = ticker_counts.get(tk, 0) + 1

    logger.info("Top themes:")
    for t, n in sorted(theme_counts.items(), key=lambda x: -x[1])[:10]:
        logger.info("  %3d  %s", n, t)
    logger.info("Top tickers:")
    for tk, n in sorted(ticker_counts.items(), key=lambda x: -x[1])[:15]:
        logger.info("  %3d  %s", n, tk)


if __name__ == '__main__':
    main()
