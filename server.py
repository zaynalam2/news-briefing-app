#!/usr/bin/env python3
"""News Digest - a small local server that pulls serious news from RSS feeds
every 10 minutes, filters out gossip and opinion pieces, and (optionally)
summarises it with Claude.

Run:  .venv/bin/python server.py      then open http://localhost:8000
"""

import html
import json
import os
import re
import threading
import time
import urllib.request
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

REFRESH_SECONDS = 600
PORT = int(os.environ.get("PORT", "8000"))
HOST = os.environ.get("HOST", "127.0.0.1")  # 0.0.0.0 when hosted
MODEL = os.environ.get("NEWS_MODEL", "claude-opus-5-5")
USE_AI = os.environ.get("NEWS_AI", "1") != "0"
ITEMS_PER_CATEGORY = 12
HERE = Path(__file__).parent

# category -> (max age in hours, [(source, url)])
FEEDS = {
    "World": (36, [
        ("BBC", "https://feeds.bbci.co.uk/news/world/rss.xml"),
        ("Al Jazeera", "https://www.aljazeera.com/xml/rss/all.xml"),
        ("NPR", "https://feeds.npr.org/1004/rss.xml"),
        ("DW", "https://rss.dw.com/rdf/rss-en-world"),
    ]),
    "Politics": (36, [
        ("BBC", "https://feeds.bbci.co.uk/news/politics/rss.xml"),
        ("NPR", "https://feeds.npr.org/1014/rss.xml"),
        ("Politico", "https://rss.politico.com/politics-news.xml"),
        ("Foreign Policy", "https://foreignpolicy.com/feed/"),
    ]),
    "Business": (36, [
        ("BBC", "https://feeds.bbci.co.uk/news/business/rss.xml"),
        ("CNBC", "https://www.cnbc.com/id/10001147/device/rss/rss.html"),
    ]),
    "Economics": (72, [
        ("The Economist", "https://www.economist.com/finance-and-economics/rss.xml"),
        ("CNBC", "https://www.cnbc.com/id/20910258/device/rss/rss.html"),
    ]),
    "Tech": (36, [
        ("Ars Technica", "https://feeds.arstechnica.com/arstechnica/index"),
        ("BBC", "https://feeds.bbci.co.uk/news/technology/rss.xml"),
        ("TechCrunch", "https://techcrunch.com/feed/"),
        ("The Verge", "https://www.theverge.com/rss/index.xml"),
        ("Hacker News", "https://hnrss.org/frontpage?points=200"),
    ]),
    "Product Management": (24 * 21, [
        ("Lenny's Newsletter", "https://www.lennysnewsletter.com/feed"),
        ("SVPG", "https://www.svpg.com/feed/"),
        ("Product Talk", "https://www.producttalk.org/feed/"),
    ]),
    "Geography & Environment": (24 * 4, [
        ("Phys.org Earth", "https://phys.org/rss-feed/earth-news/"),
        ("Smithsonian", "https://www.smithsonianmag.com/rss/science-nature/"),
    ]),
    "History": (24 * 14, [
        ("HistoryExtra", "https://www.historyextra.com/feed/"),
        ("Smithsonian", "https://www.smithsonianmag.com/rss/history/"),
    ]),
}

# Things you said you don't want: celebrity gossip, columns, opinion, lifestyle.
BLOCK_URL = re.compile(
    r"/(opinion|opinions|commentisfree|comment|columns?|columnists?|editorials?|"
    r"letters|entertainment|entertainment-arts|celebrity|lifestyle|life|style|"
    r"fashion|sport|sports|culture|arts|tv|television|music|film|movies|"
    r"podcasts?|video|videos|live|quiz|crossword|deals|reviews?|shopping)(/|$|-)",
    re.I,
)
BLOCK_TITLE = re.compile(
    r"\b(opinion|op-ed|column|columnist|editorial|letters?:|celebrity|celebrities|"
    r"kardashian|red carpet|oscars?|grammys?|emmys?|golden globes|met gala|"
    r"split from|engaged to|baby bump|royal baby|"
    r"horoscope|quiz|crossword|podcast|watch:|in pictures|week in pictures|"
    r"best deals?|deal alert|gift guide|% off|review:|recipe|"
    r"premier league|nfl|nba|world cup|tennis|golf|football|esports|"
    r"watch live|live updates|puzzles?|advent calendar|community wisdom)\b"
    # first-person columns and labelled analysis/opinion pieces
    r"|^(analysis|comment|view|poll|my|i|i'm|i've|we|how i)\b|^\W*\U0001F399",
    re.I,
)

HEADERS = {"User-Agent": "Mozilla/5.0 (Macintosh) NewsDigest/1.0"}

state_lock = threading.Lock()
state = {"updated": None, "next_refresh": None, "categories": {}, "briefing": None,
         "ai": "off", "errors": []}
summary_cache = {}  # link -> AI summary


def _text(el):
    return (el.text or "").strip() if el is not None else ""


def clean(s, limit=400):
    s = re.sub(r"<[^>]+>", " ", s or "")
    s = html.unescape(re.sub(r"\s+", " ", s)).strip()
    s = re.sub(r"(The post .* appeared first on .*|Continue reading\.*|Read more\.*)$", "", s).strip()
    return s[:limit].rsplit(" ", 1)[0] + "…" if len(s) > limit else s


def parse_date(s):
    if not s:
        return None
    s = s.strip()
    try:
        d = parsedate_to_datetime(s)
    except (TypeError, ValueError):
        try:
            d = datetime.fromisoformat(s.replace("Z", "+00:00"))
        except ValueError:
            return None
    return d if d.tzinfo else d.replace(tzinfo=timezone.utc)


def local(tag):
    return tag.rsplit("}", 1)[-1]


def parse_feed(data, source):
    root = ET.fromstring(data)
    out = []
    for el in root.iter():
        if local(el.tag) not in ("item", "entry"):
            continue
        f = {}
        for ch in el:
            name = local(ch.tag)
            if name == "link":
                f.setdefault("link", ch.get("href") or _text(ch))
            elif name in ("title", "description", "summary", "pubDate", "published",
                          "updated", "date", "encoded", "content"):
                f.setdefault(name, ch.text or "")
        title = clean(f.get("title", ""), 300)
        link = (f.get("link") or "").strip()
        if not title or not link:
            continue
        out.append({
            "title": title,
            "link": link,
            "source": source,
            "blurb": clean(f.get("description") or f.get("summary") or f.get("encoded")
                           or f.get("content") or ""),
            "date": parse_date(f.get("pubDate") or f.get("published")
                               or f.get("updated") or f.get("date")),
        })
    return out


def fetch(source, url):
    req = urllib.request.Request(url, headers=HEADERS)
    with urllib.request.urlopen(req, timeout=15) as r:
        return parse_feed(r.read(), source)


def wanted(item):
    if BLOCK_URL.search(item["link"]) or BLOCK_TITLE.search(item["title"]):
        return False
    return True


def norm(title):
    return re.sub(r"[^a-z0-9 ]", "", title.lower())[:70]


def gather():
    jobs, errors = [], []
    with ThreadPoolExecutor(max_workers=12) as pool:
        for cat, (_, feeds) in FEEDS.items():
            for source, url in feeds:
                jobs.append((cat, source, pool.submit(fetch, source, url)))
        raw = {cat: [] for cat in FEEDS}
        for cat, source, fut in jobs:
            try:
                raw[cat].extend(fut.result())
            except Exception as e:  # one bad feed shouldn't break the page
                errors.append(f"{source} ({cat}): {e.__class__.__name__}")

    now = datetime.now(timezone.utc)
    seen, cats = set(), {}
    for cat, items in raw.items():
        max_age = timedelta(hours=FEEDS[cat][0])
        keep = []
        for it in sorted(items, key=lambda i: i["date"] or now - max_age, reverse=True):
            key = norm(it["title"])
            if key in seen or not wanted(it):
                continue
            if it["date"] and now - it["date"] > max_age:
                continue
            seen.add(key)
            keep.append(it)
        # Round-robin across sources so one prolific feed doesn't dominate.
        by_src = {}
        for it in keep:
            by_src.setdefault(it["source"], []).append(it)
        mixed = []
        while len(mixed) < ITEMS_PER_CATEGORY and any(by_src.values()):
            for lst in by_src.values():
                if lst and len(mixed) < ITEMS_PER_CATEGORY:
                    mixed.append(lst.pop(0))
        cats[cat] = mixed
    return cats, errors


# ---------------------------------------------------------------- Claude ---

AI_SCHEMA = {
    "type": "object",
    "properties": {
        "briefing": {
            "type": "array",
            "description": "5-7 most important developments across all categories",
            "items": {"type": "string"},
        },
        "categories": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "name": {"type": "string"},
                    "summary": {"type": "string"},
                },
                "required": ["name", "summary"],
                "additionalProperties": False,
            },
        },
        "items": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "id": {"type": "integer"},
                    "summary": {"type": "string"},
                    "drop": {"type": "boolean"},
                },
                "required": ["id", "summary", "drop"],
                "additionalProperties": False,
            },
        },
    },
    "required": ["briefing", "categories", "items"],
    "additionalProperties": False,
}

SYSTEM = (
    "You write a concise news digest for a busy reader interested in important "
    "world news: politics, business, product management, tech, economics, "
    "geography and history. They do not want celebrity gossip, opinion columns, "
    "lifestyle or sport. Be factual and neutral; use only information in the "
    "supplied headlines and blurbs, never invent details."
)

_client = None


def ai_client():
    global _client
    if _client is None:
        import anthropic
        _client = anthropic.Anthropic()
    return _client


def ai_enrich(cats):
    """One Claude call per refresh: a top briefing, a line per category, and a
    1-2 sentence summary for any article not already summarised."""
    rows, idmap = [], {}
    for cat, items in cats.items():
        for it in items:
            i = len(idmap)
            idmap[i] = it
            need = it["link"] not in summary_cache
            rows.append(f'[{i}] ({cat}; {it["source"]}){" NEW" if need else ""} '
                        f'{it["title"]} -- {it["blurb"][:300]}')
    prompt = (
        "Here are the current headlines, one per line as [id] (category; source) "
        "title -- blurb.\n\n" + "\n".join(rows) + "\n\n"
        "Return:\n"
        "- briefing: the 5-7 most consequential developments overall, one sentence each.\n"
        "- categories: for each category present, a 1-2 sentence overview of its key themes.\n"
        "- items: for every line marked NEW, a plain 1-2 sentence summary of what "
        "happened and why it matters. Set drop=true if it is celebrity gossip, "
        "an opinion/column piece, lifestyle, sport or otherwise trivial."
    )
    resp = ai_client().beta.messages.create(
        model=MODEL,
        max_tokens=16000,
        system=SYSTEM,
        betas=["server-side-fallback-2026-07-01"],
        fallbacks="default",
        output_config={"effort": "low",
                       "format": {"type": "json_schema", "schema": AI_SCHEMA}},
        messages=[{"role": "user", "content": prompt}],
    )
    if resp.stop_reason in ("refusal", "max_tokens"):
        raise RuntimeError(f"Claude stopped early: {resp.stop_reason}")
    text = "".join(b.text for b in resp.content if b.type == "text")
    data = json.loads(text)

    for row in data.get("items", []):
        it = idmap.get(row.get("id"))
        if it:
            summary_cache[it["link"]] = {"summary": row["summary"], "drop": row["drop"]}
    cat_summaries = {c["name"]: c["summary"] for c in data.get("categories", [])}
    return data.get("briefing", []), cat_summaries


def refresh():
    cats, errors = gather()
    briefing, cat_summaries, ai_status = None, {}, "off"
    if USE_AI:
        try:
            briefing, cat_summaries = ai_enrich(cats)
            ai_status = "on"
        except ImportError:
            ai_status = "off (anthropic package not installed)"
        except Exception as e:
            if "auth" in str(e).lower() or e.__class__.__name__ == "AuthenticationError":
                ai_status = "off (no Claude credentials - showing feed blurbs)"
            else:
                ai_status = f"error: {e.__class__.__name__}: {str(e)[:200]}"
            print("AI summarisation failed:", ai_status)

    out = {}
    for cat, items in cats.items():
        lst = []
        for it in items:
            ai = summary_cache.get(it["link"], {})
            if ai.get("drop"):
                continue
            lst.append({**it, "date": it["date"].isoformat() if it["date"] else None,
                        "summary": ai.get("summary") or it["blurb"]})
        out[cat] = {"summary": cat_summaries.get(cat), "items": lst}

    now = time.time()
    with state_lock:
        state.update(updated=now, next_refresh=now + REFRESH_SECONDS, categories=out,
                     briefing=briefing, ai=ai_status, errors=errors)
    total = sum(len(c["items"]) for c in out.values())
    print(f"[{time.strftime('%H:%M:%S')}] refreshed: {total} stories, AI {ai_status}, "
          f"{len(errors)} feed errors")


# --------------------------------------------------------- notifications ---
# Push a morning and evening digest to your phone via ntfy (https://ntfy.sh).
# Install the ntfy Android app and subscribe to the same secret topic name.
# The topic is set as an environment variable only - never commit it.

NTFY_TOPIC = os.environ.get("NTFY_TOPIC", "").strip()
NTFY_SERVER = os.environ.get("NTFY_SERVER", "https://ntfy.sh").rstrip("/")
SITE_URL = os.environ.get("SITE_URL", f"http://localhost:{PORT}")
TZ_NAME = os.environ.get("NEWS_TZ", "Europe/Madrid")
DIGEST_SLOTS = [("Morning briefing", 7), ("Evening briefing", 18)]  # (title, hour)
DIGEST_WINDOW_MIN = 90  # still send if the server wakes up late, within this window


def _tz():
    try:
        from zoneinfo import ZoneInfo
        return ZoneInfo(TZ_NAME)
    except Exception:
        return timezone.utc


def ntfy_already_sent(title, since_ts):
    """Ask ntfy whether this digest already went out (survives server restarts)."""
    url = f"{NTFY_SERVER}/{NTFY_TOPIC}/json?poll=1&since={int(since_ts)}"
    with urllib.request.urlopen(urllib.request.Request(url, headers=HEADERS), timeout=15) as r:
        for line in r.read().decode().splitlines():
            if line.strip() and json.loads(line).get("title", "").startswith(title):
                return True
    return False


def digest_text(categories):
    lines = []
    for cat, data in categories.items():
        if data["items"]:
            t = data["items"][0]["title"]
            lines.append(f"• {cat}: {t if len(t) <= 110 else t[:107] + '...'}")
    return "\n".join(lines)


def ntfy_send(title, body, tags="newspaper"):
    req = urllib.request.Request(
        f"{NTFY_SERVER}/{NTFY_TOPIC}", data=body.encode("utf-8"), method="POST",
        headers={**HEADERS, "Title": title, "Click": SITE_URL, "Tags": tags},
    )
    urllib.request.urlopen(req, timeout=15).close()


_sent_slots = set()  # in-memory guard; ntfy history covers restarts


def maybe_send_digest():
    if not NTFY_TOPIC:
        return
    now = datetime.now(_tz())
    for name, hour in DIGEST_SLOTS:
        slot = now.replace(hour=hour, minute=0, second=0, microsecond=0)
        if not (slot <= now < slot + timedelta(minutes=DIGEST_WINDOW_MIN)):
            continue
        key = f"{name}:{slot:%Y-%m-%d}"
        if key in _sent_slots or ntfy_already_sent(name, slot.timestamp()):
            _sent_slots.add(key)
            return
        with state_lock:
            body = digest_text(state["categories"])
        if body:
            ntfy_send(f"{name} - {now:%a %d %b}", body)
            _sent_slots.add(key)
            print(f"[{time.strftime('%H:%M:%S')}] sent {name}")
        return


def loop():
    while True:
        try:
            refresh()
        except Exception as e:
            print("refresh failed:", e)
        try:
            maybe_send_digest()
        except Exception as e:
            print("digest notification failed:", e)
        time.sleep(REFRESH_SECONDS)


STATIC = {  # url path -> (file, content type)
    "/": ("index.html", "text/html; charset=utf-8"),
    "/index.html": ("index.html", "text/html; charset=utf-8"),
    "/manifest.webmanifest": ("manifest.webmanifest", "application/manifest+json"),
    "/sw.js": ("sw.js", "text/javascript"),
    "/icon-192.png": ("icon-192.png", "image/png"),
    "/icon-512.png": ("icon-512.png", "image/png"),
}


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        path = self.path.split("?", 1)[0]
        if path.startswith("/api/news"):
            with state_lock:
                body = json.dumps(state).encode()
            ctype = "application/json"
        elif path == "/ping":  # for the keep-awake pinger
            body, ctype = b"ok", "text/plain"
        elif path in STATIC:
            name, ctype = STATIC[path]
            body = (HERE / name).read_bytes()
        else:
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    threading.Thread(target=loop, daemon=True).start()
    print(f"News Digest on http://localhost:{PORT}  (model: {MODEL if USE_AI else 'AI off'})")
    ThreadingHTTPServer((HOST, PORT), Handler).serve_forever()
