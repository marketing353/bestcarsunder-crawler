"""BestCarsForSale.ca dealer inventory crawler (Canadian dealers only).

Reads dealers.csv, finds each dealer's vehicle pages through robots.txt and
sitemaps, extracts schema.org Car/Vehicle data (JSON-LD) from each vehicle page,
and stores listings in SQLite. Runs nightly; only new or changed pages are fetched.

Polite by design: obeys robots.txt, identifies itself, one request at a time per
dealer site with a delay, no proxies, no CAPTCHA solving.
"""
from __future__ import annotations

import asyncio
import csv
import gzip
import json
import os
import re
import sqlite3
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from urllib.parse import urljoin, urlparse
from urllib.robotparser import RobotFileParser

import httpx
from selectolax.lexbor import LexborHTMLParser as HTMLParser

USER_AGENT = os.getenv(
    "CRAWLER_UA", "BestCarsForSaleBot/0.1 (+https://bestcarsforsale.ca/bot)"
)
DB_PATH = os.getenv("DB_PATH", "data/listings.sqlite")
DEALERS_CSV = os.getenv("DEALERS_CSV", "dealers.csv")
PER_SITE_DELAY = float(os.getenv("PER_SITE_DELAY", "1.5"))  # seconds between requests to one site
MAX_SITES_PARALLEL = int(os.getenv("MAX_SITES_PARALLEL", "20"))  # different dealers at once
MAX_PAGES_PER_DEALER = int(os.getenv("MAX_PAGES_PER_DEALER", "400"))  # vehicle pages per run
MAX_SITEMAPS_PER_DEALER = 25
TIMEOUT = httpx.Timeout(20.0, connect=10.0)
SOLD_AFTER_MISSED_RUNS = 2

VIN_RE = re.compile(r"\b([A-HJ-NPR-Z0-9]{17})\b")
# A sitemap entry is treated as a USED vehicle detail page (VDP) when its path mentions
# used inventory AND looks like one specific car (a year, an id number or a VIN).
VDP_HINTS = re.compile(
    r"(used|pre-?owned|occasion|usag|certified|certifie|inventory|inventaire|vehicle|vehicule|vdp|/cars?/|/auto/)", re.I)
CAR_ID = re.compile(r"((19[89]\d|20[0-3]\d)|id-?\d{4,}|/\d{5,}|[A-HJ-NPR-Z0-9]{17})", re.I)
NEW_CAR = re.compile(r"(new-inventory|new-catalog|/new/|/new-|/neuf|vehicules-neufs|inventaire-neuf|special-offers|/offers?/)", re.I)
NOT_VDP = re.compile(r"(/blog|/news|/nouvelles|/careers|/service|/parts|/pieces|/finance|/financing|/about|/contact|/form|"
                     r"/formulaire|\.pdf$|\.jpe?g$|\.png$)", re.I)


def is_used_vdp(url: str) -> bool:
    path = urlparse(url).path
    return bool(VDP_HINTS.search(path) and CAR_ID.search(path) and not NEW_CAR.search(path) and not NOT_VDP.search(path))


PLATFORM_SIGNS = {
    "sm360": ["sm360"],
    "d2c_media": ["d2cmedia", "d2c-media"],
    "edealer": ["edealer"],
    "dealer_com": ["dealer.com", "ddc-", "dealerdotcom"],
    "convertus": ["convertus", "achilles"],
    "dealer_inspire": ["dealerinspire"],
    "dealersocket": ["dealersocket", "dealerfire"],
    "wordpress": ["wp-content"],
}


@dataclass
class Dealer:
    dealer_id: str
    name: str
    website: str
    province: str = ""
    city: str = ""


def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


# ---------------------------------------------------------------- storage
def open_db(path: str) -> sqlite3.Connection:
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    con = sqlite3.connect(path)
    con.executescript(
        """
        PRAGMA journal_mode=WAL;
        CREATE TABLE IF NOT EXISTS dealers (
            dealer_id TEXT PRIMARY KEY, name TEXT, website TEXT, province TEXT, city TEXT,
            platform TEXT, last_crawl TEXT, last_status TEXT, listings_live INTEGER DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS pages (
            url TEXT PRIMARY KEY, dealer_id TEXT, lastmod TEXT, etag TEXT,
            last_fetched TEXT, has_vehicle INTEGER DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS listings (
            vin TEXT PRIMARY KEY, dealer_id TEXT, url TEXT, year INTEGER, make TEXT, model TEXT,
            trim TEXT, body TEXT, price REAL, currency TEXT, km INTEGER, image TEXT, title TEXT,
            first_seen TEXT, last_seen TEXT, missed_runs INTEGER DEFAULT 0, status TEXT DEFAULT 'live'
        );
        CREATE TABLE IF NOT EXISTS price_history (
            vin TEXT, seen_on TEXT, price REAL, PRIMARY KEY (vin, seen_on)
        );
        CREATE TABLE IF NOT EXISTS runs (
            started TEXT, finished TEXT, dealers INTEGER, pages_fetched INTEGER,
            listings_new INTEGER, listings_updated INTEGER, listings_sold INTEGER, errors INTEGER
        );
        """
    )
    return con


# ---------------------------------------------------------------- parsing
def _as_list(x):
    if x is None:
        return []
    return x if isinstance(x, list) else [x]


def _num(x) -> float | None:
    if x is None:
        return None
    if isinstance(x, (int, float)):
        return float(x)
    s = re.sub(r"[^\d.]", "", str(x).replace(",", ""))
    try:
        return float(s) if s else None
    except ValueError:
        return None


def _name(x) -> str | None:
    if isinstance(x, dict):
        return x.get("name")
    if isinstance(x, list) and x:
        return _name(x[0])
    return str(x) if x else None


def _walk_jsonld(obj):
    """Yield every dict inside a JSON-LD blob (handles @graph and nesting)."""
    if isinstance(obj, dict):
        yield obj
        for v in obj.values():
            yield from _walk_jsonld(v)
    elif isinstance(obj, list):
        for v in obj:
            yield from _walk_jsonld(v)


VEHICLE_TYPES = {"car", "vehicle", "motorizedbicycle", "product", "individualproduct"}


def extract_vehicle(html: str, url: str) -> dict | None:
    """Return a normalised vehicle dict from a vehicle page, or None."""
    tree = HTMLParser(html)
    candidates = []
    for node in tree.css('script[type="application/ld+json"]'):
        raw = (node.text() or "").strip()
        if not raw:
            continue
        try:
            data = json.loads(raw)
        except json.JSONDecodeError:
            try:  # some sites put several objects or trailing commas
                data = json.loads(re.sub(r",\s*([}\]])", r"\1", raw))
            except json.JSONDecodeError:
                continue
        for d in _walk_jsonld(data):
            types = {t.lower() for t in _as_list(d.get("@type")) if isinstance(t, str)}
            if types & VEHICLE_TYPES and (
                d.get("vehicleIdentificationNumber") or d.get("mileageFromOdometer") or "car" in types or "vehicle" in types
            ):
                candidates.append(d)
    if not candidates:
        return None
    d = max(candidates, key=lambda c: len(c))  # the richest object
    offers = _as_list(d.get("offers"))
    offer = offers[0] if offers and isinstance(offers[0], dict) else {}
    spec = offer.get("priceSpecification") if isinstance(offer.get("priceSpecification"), dict) else {}
    price = _num(offer.get("price") or offer.get("lowPrice") or spec.get("price"))
    currency = offer.get("priceCurrency") or "CAD"
    odo = d.get("mileageFromOdometer")
    km = None
    if isinstance(odo, dict):
        km = _num(odo.get("value"))
        unit = str(odo.get("unitCode") or odo.get("unitText") or "").upper()
        if km is not None and unit in ("SMI", "MI", "MILES"):
            km = km * 1.609344
    else:
        km = _num(odo)
    vin = d.get("vehicleIdentificationNumber") or ""
    if not VIN_RE.fullmatch(str(vin).upper() or "x"):
        m = VIN_RE.search(html.upper())
        vin = m.group(1) if m else ""
    year = _num(d.get("vehicleModelDate") or d.get("modelDate") or d.get("productionDate"))
    image = d.get("image")
    if isinstance(image, list):
        image = image[0] if image else None
    if isinstance(image, dict):
        image = image.get("url")
    def txt(x):
        x = _name(x) if isinstance(x, (dict, list)) else x
        return str(x).strip()[:200] if x not in (None, "") else None

    v = {
        "vin": str(vin).upper(),
        "url": url,
        "title": txt(d.get("name")),
        "year": int(year) if year and 1950 < year < 2100 else None,
        "make": txt(d.get("brand") or d.get("manufacturer")),
        "model": txt(d.get("model")),
        "trim": txt(d.get("vehicleConfiguration") or d.get("trim")),
        "body": txt(d.get("bodyType")),
        "price": price,
        "currency": txt(currency) or "CAD",
        "km": int(km) if km is not None else None,
        "image": urljoin(url, image) if isinstance(image, str) else None,
    }
    return v


def valid_listing(v: dict) -> bool:
    if not v or not v.get("vin") or len(v["vin"]) != 17:
        return False
    if str(v.get("currency") or "CAD").upper() != "CAD":
        return False  # Canada only: skip USD-priced listings
    if not v.get("price") or not (500 <= v["price"] <= 500_000):
        return False  # $0 / "call for price" / typos
    if v.get("km") is not None and not (0 <= v["km"] <= 1_000_000):
        return False
    return True


def detect_platform(html: str) -> str:
    low = html.lower()
    for name, signs in PLATFORM_SIGNS.items():
        if any(s in low for s in signs):
            return name
    return "unknown"


def parse_sitemap(xml: str) -> tuple[list[str], list[tuple[str, str | None]]]:
    """Return (child sitemap URLs, [(page url, lastmod)])."""
    children = re.findall(r"<sitemap>\s*<loc>\s*(.*?)\s*</loc>", xml, re.S | re.I)
    pages = []
    for block in re.findall(r"<url>(.*?)</url>", xml, re.S | re.I):
        loc = re.search(r"<loc>\s*(.*?)\s*</loc>", block, re.S | re.I)
        lm = re.search(r"<lastmod>\s*(.*?)\s*</lastmod>", block, re.S | re.I)
        if loc:
            pages.append((loc.group(1).strip().replace("&amp;", "&"), lm.group(1).strip() if lm else None))
    return [c.strip().replace("&amp;", "&") for c in children], pages


# ---------------------------------------------------------------- crawling
class Site:
    """Polite fetcher for one dealer site: robots.txt + one request at a time + delay."""

    def __init__(self, client: httpx.AsyncClient, base: str):
        self.client = client
        self.base = base.rstrip("/")
        self.robots = RobotFileParser()
        self.sitemaps: list[str] = []
        self._last = 0.0

    async def get(self, url: str, headers: dict | None = None) -> httpx.Response | None:
        if self.robots.default_entry or self.robots.entries:
            if not self.robots.can_fetch(USER_AGENT, url):
                return None
        wait = PER_SITE_DELAY - (time.monotonic() - self._last)
        if wait > 0:
            await asyncio.sleep(wait)
        for attempt in range(3):
            try:
                self._last = time.monotonic()
                r = await self.client.get(url, headers=headers or {})
                if r.status_code in (429, 503):
                    await asyncio.sleep(min(60, int(r.headers.get("retry-after", "10") or 10)))
                    continue
                return r
            except (httpx.TransportError, httpx.TimeoutException):
                await asyncio.sleep(2 * (attempt + 1))
        return None

    async def load_robots(self):
        r = await self.get(self.base + "/robots.txt")
        if r is not None and r.status_code == 200:
            lines = r.text.splitlines()
            self.robots.parse(lines)
            self.sitemaps = [l.split(":", 1)[1].strip() for l in lines if l.lower().startswith("sitemap:")]
        else:
            self.robots.parse([])
        if not self.sitemaps:
            self.sitemaps = [self.base + "/sitemap.xml", self.base + "/sitemap_index.xml"]

    async def text(self, url: str) -> str | None:
        r = await self.get(url)
        if r is None or r.status_code != 200:
            return None
        body = r.content
        if url.endswith(".gz") or body[:2] == b"\x1f\x8b":
            try:
                body = gzip.decompress(body)
            except OSError:
                pass
        return body.decode(r.encoding or "utf-8", errors="replace")


async def crawl_dealer(client: httpx.AsyncClient, con: sqlite3.Connection, dealer: Dealer, stats: dict):
    site = Site(client, dealer.website)
    seen_vins: set[str] = set()
    status = "ok"
    try:
        home = await site.get(dealer.website)
        if home is not None and home.status_code == 200:
            platform = detect_platform(home.text)
        else:
            platform = f"unreachable:{home.status_code if home is not None else 'timeout'}"
        await site.load_robots()

        # 1. collect vehicle page URLs from sitemaps
        queue, done, pages = list(site.sitemaps), set(), []
        while queue and len(done) < MAX_SITEMAPS_PER_DEALER:
            sm = queue.pop(0)
            if sm in done:
                continue
            done.add(sm)
            xml = await site.text(sm)
            if not xml:
                continue
            children, urls = parse_sitemap(xml)
            # prefer inventory-looking child sitemaps first
            queue = sorted(set(queue + children) - done, key=lambda u: 0 if re.search(r"inventor|vehic|used|occasion|vdp", u, re.I) else 1)
            pages += [(u, lm) for u, lm in urls if is_used_vdp(u)]
        pages = list(dict.fromkeys(pages))
        if not pages:
            status = "no_vehicle_sitemap"

        # 2. fetch only new or changed vehicle pages
        known = {u: (lm, hv) for u, lm, hv in con.execute(
            "SELECT url, lastmod, has_vehicle FROM pages WHERE dealer_id=?", (dealer.dealer_id,))}
        sitemap_urls = {u for u, _ in pages}
        # cars still listed and unchanged count as seen without refetching
        for vin, url in con.execute("SELECT vin, url FROM listings WHERE dealer_id=? AND status='live'", (dealer.dealer_id,)):
            if url in sitemap_urls and known.get(url, (None, 0))[0] is not None:
                seen_vins.add(vin)
        to_fetch = [(u, lm) for u, lm in pages if u not in known or (lm and lm != known[u][0]) or (not lm and known[u][1])]
        for url, lastmod in to_fetch[:MAX_PAGES_PER_DEALER]:
            html = await site.text(url)
            stats["pages_fetched"] += 1
            v = extract_vehicle(html, url) if html else None
            ok = valid_listing(v)
            con.execute(
                "INSERT INTO pages(url, dealer_id, lastmod, last_fetched, has_vehicle) VALUES (?,?,?,?,?) "
                "ON CONFLICT(url) DO UPDATE SET lastmod=excluded.lastmod, last_fetched=excluded.last_fetched, has_vehicle=excluded.has_vehicle",
                (url, dealer.dealer_id, lastmod or "", now(), int(ok)),
            )
            if not ok:
                continue
            seen_vins.add(v["vin"])
            existed = con.execute("SELECT price FROM listings WHERE vin=?", (v["vin"],)).fetchone()
            con.execute(
                """INSERT INTO listings(vin, dealer_id, url, year, make, model, trim, body, price, currency, km, image, title, first_seen, last_seen, missed_runs, status)
                   VALUES (:vin,:dealer_id,:url,:year,:make,:model,:trim,:body,:price,:currency,:km,:image,:title,:ts,:ts,0,'live')
                   ON CONFLICT(vin) DO UPDATE SET dealer_id=excluded.dealer_id, url=excluded.url, year=excluded.year, make=excluded.make,
                     model=excluded.model, trim=excluded.trim, body=excluded.body, price=excluded.price, currency=excluded.currency,
                     km=excluded.km, image=excluded.image, title=excluded.title, last_seen=excluded.last_seen, missed_runs=0, status='live'""",
                {**v, "dealer_id": dealer.dealer_id, "ts": now()},
            )
            con.execute("INSERT OR IGNORE INTO price_history VALUES (?,?,?)", (v["vin"], now()[:10], v["price"]))
            stats["listings_new" if existed is None else "listings_updated"] += 1

        # 3. lifecycle: cars no longer listed (only if this crawl worked, so a broken site doesn't "sell" everything)
        if pages:
            live = con.execute("SELECT vin FROM listings WHERE dealer_id=? AND status='live'", (dealer.dealer_id,)).fetchall()
            missing = [v for (v,) in live if v not in seen_vins]
            if live and len(missing) > 0.5 * len(live) and len(live) > 10:
                status = "suspicious_drop"  # likely a broken adapter; don't mark sold
            else:
                for vin in missing:
                    con.execute("UPDATE listings SET missed_runs=missed_runs+1, status=CASE WHEN missed_runs+1>=? THEN 'sold' ELSE status END WHERE vin=?",
                                (SOLD_AFTER_MISSED_RUNS, vin))
                stats["listings_sold"] += con.execute(
                    "SELECT COUNT(*) FROM listings WHERE dealer_id=? AND status='sold' AND missed_runs=?",
                    (dealer.dealer_id, SOLD_AFTER_MISSED_RUNS)).fetchone()[0]
                if seen_vins:
                    con.execute("UPDATE listings SET last_seen=? WHERE dealer_id=? AND vin IN (%s)" % ",".join("?" * len(seen_vins)),
                                (now(), dealer.dealer_id, *seen_vins))
    except Exception as e:  # one bad site must never stop the run
        status = f"error: {type(e).__name__}"
        stats["errors"] += 1
        platform = locals().get("platform", "unknown")
    live_n = con.execute("SELECT COUNT(*) FROM listings WHERE dealer_id=? AND status='live'", (dealer.dealer_id,)).fetchone()[0]
    con.execute(
        "INSERT INTO dealers(dealer_id, name, website, province, city, platform, last_crawl, last_status, listings_live) VALUES (?,?,?,?,?,?,?,?,?) "
        "ON CONFLICT(dealer_id) DO UPDATE SET name=excluded.name, website=excluded.website, province=excluded.province, city=excluded.city, "
        "platform=excluded.platform, last_crawl=excluded.last_crawl, last_status=excluded.last_status, listings_live=excluded.listings_live",
        (dealer.dealer_id, dealer.name, dealer.website, dealer.province, dealer.city, platform, now(), status, live_n),
    )
    con.commit()
    print(f"[{dealer.dealer_id}] {dealer.name}: {status}, platform={platform}, live={live_n}", flush=True)


PROVINCES = {"AB", "BC", "MB", "NB", "NL", "NS", "NT", "NU", "ON", "PE", "QC", "SK", "YT"}


def load_dealers(path: str) -> list[Dealer]:
    """Canadian dealers only: rows need a valid province code (ON, QC, BC, ...)."""
    out = []
    with open(path, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            site = (row.get("website") or "").strip()
            if not site or site.startswith("#"):
                continue
            if not site.startswith("http"):
                site = "https://" + site
            prov = (row.get("province") or "").strip().upper()
            if prov not in PROVINCES:
                print(f"skip (not a Canadian province code): {site} province={prov!r}")
                continue
            did = (row.get("dealer_id") or urlparse(site).netloc.replace("www.", "")).strip()
            out.append(Dealer(did, (row.get("name") or did).strip(), site, prov, (row.get("city") or "").strip()))
    return out


async def main() -> int:
    dealers = load_dealers(DEALERS_CSV)
    if not dealers:
        print("No dealers in", DEALERS_CSV, "- add rows and rerun.")
        return 0
    con = open_db(DB_PATH)
    stats = dict(pages_fetched=0, listings_new=0, listings_updated=0, listings_sold=0, errors=0)
    started = now()
    limits = httpx.Limits(max_connections=MAX_SITES_PARALLEL * 2, max_keepalive_connections=MAX_SITES_PARALLEL)
    async with httpx.AsyncClient(headers={"User-Agent": USER_AGENT, "Accept-Language": "en-CA,en;q=0.9,fr-CA;q=0.8"},
                                 timeout=TIMEOUT, follow_redirects=True, limits=limits, http2=False) as client:
        sem = asyncio.Semaphore(MAX_SITES_PARALLEL)

        async def run(d):
            async with sem:
                await crawl_dealer(client, con, d, stats)

        await asyncio.gather(*(run(d) for d in dealers))
    con.execute("INSERT INTO runs VALUES (?,?,?,?,?,?,?,?)", (started, now(), len(dealers), stats["pages_fetched"],
                stats["listings_new"], stats["listings_updated"], stats["listings_sold"], stats["errors"]))
    con.commit()
    write_summary(con, stats, len(dealers))
    return 0


def write_summary(con: sqlite3.Connection, stats: dict, n_dealers: int):
    live = con.execute("SELECT COUNT(*) FROM listings WHERE status='live'").fetchone()[0]
    by_status = con.execute("SELECT last_status, COUNT(*) FROM dealers GROUP BY 1 ORDER BY 2 DESC").fetchall()
    by_platform = con.execute("SELECT platform, COUNT(*), SUM(listings_live) FROM dealers GROUP BY 1 ORDER BY 3 DESC").fetchall()
    bands = con.execute(
        """SELECT CASE WHEN price<10000 THEN 'under $10k' WHEN price<15000 THEN '$10-15k' WHEN price<20000 THEN '$15-20k'
                  WHEN price<25000 THEN '$20-25k' WHEN price<30000 THEN '$25-30k' ELSE '$30k+' END b, COUNT(*)
           FROM listings WHERE status='live' GROUP BY 1 ORDER BY MIN(price)""").fetchall()
    lines = [
        "## Crawl summary", "",
        f"- Dealers crawled: {n_dealers}", f"- Pages fetched: {stats['pages_fetched']}",
        f"- New listings: {stats['listings_new']} · updated: {stats['listings_updated']} · errors: {stats['errors']}",
        f"- Live listings in database: {live}", "",
        "| Dealer status | Count |", "|---|---|", *[f"| {s} | {c} |" for s, c in by_status], "",
        "| Platform | Dealers | Live listings |", "|---|---|---|", *[f"| {p} | {c} | {l or 0} |" for p, c, l in by_platform], "",
        "| Price band | Live listings |", "|---|---|", *[f"| {b} | {c} |" for b, c in bands],
    ]
    text = "\n".join(lines)
    print(text)
    if os.getenv("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as f:
            f.write(text + "\n")


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
