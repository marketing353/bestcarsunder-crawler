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
import hashlib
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
PER_SITE_DELAY = float(os.getenv("PER_SITE_DELAY", "1.0"))  # seconds between requests to one site
MAX_SITES_PARALLEL = int(os.getenv("MAX_SITES_PARALLEL", "30"))  # different dealers at once
MAX_PAGES_PER_DEALER = int(os.getenv("MAX_PAGES_PER_DEALER", "400"))  # vehicle pages per run
MAX_SITEMAPS_PER_DEALER = 25
TIMEOUT = httpx.Timeout(15.0, connect=8.0)
DEALER_TIMEOUT_S = float(os.getenv("DEALER_TIMEOUT_S", "1500"))  # max 25 min on one dealer per run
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


def _microdata_vehicle(tree) -> dict | None:
    """Fallback: schema.org microdata (itemprop=...) that many dealer templates use instead of JSON-LD."""
    def prop(name):
        n = tree.css_first(f'[itemprop="{name}"]')
        if n is None:
            return None
        return n.attributes.get("content") or n.attributes.get("value") or n.text(strip=True) or None
    vin = prop("vehicleIdentificationNumber") or prop("sku") or prop("serialNumber")
    price = prop("price")
    if not vin or not price:
        return None
    d = {"@type": "Car", "vehicleIdentificationNumber": vin, "name": prop("name"), "brand": prop("brand") or prop("manufacturer"),
         "model": prop("model"), "vehicleModelDate": prop("vehicleModelDate") or prop("modelDate") or prop("productionDate"),
         "vehicleConfiguration": prop("vehicleConfiguration"), "bodyType": prop("bodyType"),
         "offers": {"price": price, "priceCurrency": prop("priceCurrency") or "CAD"}}
    km = prop("mileageFromOdometer")
    if km:
        d["mileageFromOdometer"] = {"value": km, "unitCode": "KMT"}
    img = tree.css_first('[itemprop="image"]')
    if img is not None:
        d["image"] = img.attributes.get("src") or img.attributes.get("content")
    return d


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
        md = _microdata_vehicle(tree)
        if not md:
            return None
        candidates.append(md)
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
BLOCK_CODES = {202, 401, 403, 406, 429, 451, 503}  # bot walls / refusals: stop, don't retry around them
# Where dealer sites usually list their used stock (tried only when sitemaps give no vehicle pages)
LISTING_PATHS = [
    "/used-inventory", "/en/used-inventory", "/used-vehicles", "/en/used-vehicles", "/inventory/used",
    "/used", "/used/", "/vehicles/used", "/pre-owned", "/pre-owned-vehicles", "/preowned", "/used-cars",
    "/inventaire-occasion", "/fr/inventaire-occasion", "/occasion", "/vehicules-occasion", "/inventory",
]
MAX_LISTING_PAGES = int(os.getenv("MAX_LISTING_PAGES", "30"))
RUN_BUDGET_MIN = float(os.getenv("RUN_BUDGET_MIN", "270"))  # stop starting new dealers after this
_RUN_START = time.monotonic()


def out_of_time() -> bool:
    return (time.monotonic() - _RUN_START) / 60 > RUN_BUDGET_MIN


class Blocked(Exception):
    pass


class Site:
    """Polite fetcher for one dealer site: robots.txt, crawl-delay, one request at a time."""

    def __init__(self, client: httpx.AsyncClient, base: str):
        self.client = client
        u = urlparse(base)
        self.base = f"{u.scheme}://{u.netloc}"
        self.host = u.netloc.lower().replace("www.", "")
        self.robots = RobotFileParser()
        self.robots.parse([])
        self.delay = PER_SITE_DELAY
        self.sitemaps: list[str] = []
        self._last = 0.0
        self.requests = 0

    def same_site(self, url: str) -> bool:
        return urlparse(url).netloc.lower().replace("www.", "") == self.host

    async def get(self, url: str) -> httpx.Response | None:
        if not self.robots.can_fetch(USER_AGENT, url):
            return None
        wait = self.delay - (time.monotonic() - self._last)
        if wait > 0:
            await asyncio.sleep(wait)
        for attempt in range(2):
            try:
                self._last = time.monotonic()
                self.requests += 1
                r = await self.client.get(url)
                if r.status_code in BLOCK_CODES and url.rstrip("/") == self.base:
                    raise Blocked(str(r.status_code))
                return r
            except (httpx.TransportError, httpx.TimeoutException):
                if attempt == 0:
                    await asyncio.sleep(3)
        return None

    async def load_robots(self):
        r = await self.get(self.base + "/robots.txt")
        if r is not None and r.status_code == 200 and "html" not in r.headers.get("content-type", ""):
            lines = r.text.splitlines()
            self.robots.parse(lines)
            self.sitemaps = [l.split(":", 1)[1].strip() for l in lines if l.lower().startswith("sitemap:")]
            cd = self.robots.crawl_delay(USER_AGENT)
            if cd:
                self.delay = max(self.delay, min(float(cd), 10.0))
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


async def pages_from_sitemaps(site: Site) -> list[tuple[str, str | None]]:
    queue, done, pages = list(site.sitemaps), set(), []
    while queue and len(done) < MAX_SITEMAPS_PER_DEALER:
        sm = queue.pop(0)
        if sm in done:
            continue
        done.add(sm)
        xml = await site.text(sm)
        if not xml or "<" not in xml[:200]:
            continue
        children, urls = parse_sitemap(xml)
        queue = sorted(set(queue + children) - done,
                       key=lambda u: 0 if re.search(r"inventor|vehic|used|occasion|vdp|listing", u, re.I) else 1)
        pages += [(u, lm) for u, lm in urls if is_used_vdp(u) and site.same_site(u)]
    return list(dict.fromkeys(pages))


def links_on(html: str, base_url: str) -> list[str]:
    tree = HTMLParser(html)
    out = []
    for a in tree.css("a[href]"):
        href = (a.attributes.get("href") or "").strip()
        if href and not href.startswith(("#", "mailto:", "tel:", "javascript:")):
            out.append(urljoin(base_url, href).split("#")[0])
    return out


async def pages_from_listing(site: Site, home_html: str | None) -> list[tuple[str, str | None]]:
    """Fallback: open the used-inventory listing page(s) and collect vehicle links, following pagination."""
    candidates = []
    if home_html:  # links in the site's own menu that point at used inventory come first
        for u in links_on(home_html, site.base):
            path = urlparse(u).path.lower()
            if site.same_site(u) and re.search(r"(used|pre-?owned|occasion|usag)", path) and not CAR_ID.search(path) \
                    and not NEW_CAR.search(path) and len(path) < 60:
                candidates.append(u)
    candidates += [site.base + p for p in LISTING_PATHS]
    found: dict[str, None] = {}
    for start in list(dict.fromkeys(candidates))[:8]:
        url, seen_pages = start, set()
        while url and url not in seen_pages and len(seen_pages) < MAX_LISTING_PAGES:
            seen_pages.add(url)
            html = await site.text(url)
            if not html:
                break
            links = [u for u in links_on(html, url) if site.same_site(u)]
            vdps = [u for u in links if is_used_vdp(u)]
            before = len(found)
            for u in vdps:
                found.setdefault(u, None)
            if len(found) == before:
                break  # a page that adds no new vehicles ends pagination
            nxt = HTMLParser(html).css_first('link[rel="next"], a[rel="next"]')
            if nxt is not None and nxt.attributes.get("href"):
                url = urljoin(url, nxt.attributes["href"])
            else:
                n = len(seen_pages) + 1
                url = re.sub(r"([?&]page=)\d+", rf"\g<1>{n}", url) if "page=" in url else f"{start}{'&' if '?' in start else '?'}page={n}"
        if found:
            break
    return [(u, None) for u in found]


def save_listing(con, dealer_id: str, v: dict, stats: dict):
    existed = con.execute("SELECT price FROM listings WHERE vin=?", (v["vin"],)).fetchone()
    con.execute(
        """INSERT INTO listings(vin, dealer_id, url, year, make, model, trim, body, price, currency, km, image, title, first_seen, last_seen, missed_runs, status)
           VALUES (:vin,:dealer_id,:url,:year,:make,:model,:trim,:body,:price,:currency,:km,:image,:title,:ts,:ts,0,'live')
           ON CONFLICT(vin) DO UPDATE SET dealer_id=excluded.dealer_id, url=excluded.url, year=excluded.year, make=excluded.make,
             model=excluded.model, trim=excluded.trim, body=excluded.body, price=excluded.price, currency=excluded.currency,
             km=excluded.km, image=excluded.image, title=excluded.title, last_seen=excluded.last_seen, missed_runs=0, status='live'""",
        {**v, "dealer_id": dealer_id, "ts": now()},
    )
    con.execute("INSERT OR IGNORE INTO price_history VALUES (?,?,?)", (v["vin"], now()[:10], v["price"]))
    stats["listings_new" if existed is None else "listings_updated"] += 1


async def crawl_dealer(client: httpx.AsyncClient, con: sqlite3.Connection, dealer: Dealer, stats: dict):
    if out_of_time():
        stats["skipped_time"] += 1
        return
    site = Site(client, dealer.website)
    seen_vins: set[str] = set()
    status, platform, source = "ok", "unknown", "sitemap"
    try:
        home = await site.get(site.base)
        home_html = home.text if home is not None and home.status_code == 200 else None
        platform = detect_platform(home_html) if home_html else f"unreachable:{home.status_code if home is not None else 'timeout'}"
        if home is None:
            raise Blocked("timeout")
        await site.load_robots()

        # 1. find used-vehicle pages: sitemaps first, listing pages as fallback
        pages = await pages_from_sitemaps(site)
        if not pages:
            source = "listing"
            pages = await pages_from_listing(site, home_html)
        if not pages:
            status = "no_vehicle_pages"

        # 2. fetch only new or changed vehicle pages
        known = {u: (lm, hv) for u, lm, hv in con.execute(
            "SELECT url, lastmod, has_vehicle FROM pages WHERE dealer_id=?", (dealer.dealer_id,))}
        page_urls = {u for u, _ in pages}
        for vin, url in con.execute("SELECT vin, url FROM listings WHERE dealer_id=? AND status='live'", (dealer.dealer_id,)):
            if url in page_urls and url in known:
                seen_vins.add(vin)  # still listed and unchanged: no refetch needed
        to_fetch = [(u, lm) for u, lm in pages if u not in known or (lm and lm != known[u][0]) or (not lm and known[u][1] and source == "sitemap")]
        # listing-page sources have no lastmod: refresh known cars weekly, new ones always
        to_fetch = [(u, lm) for u, lm in to_fetch if u not in known or source == "sitemap"]
        for url, lastmod in to_fetch[:MAX_PAGES_PER_DEALER]:
            if out_of_time():
                status = "partial_time"
                break
            html = await site.text(url)
            stats["pages_fetched"] += 1
            v = extract_vehicle(html, url) if html else None
            ok = valid_listing(v)
            con.execute(
                "INSERT INTO pages(url, dealer_id, lastmod, last_fetched, has_vehicle) VALUES (?,?,?,?,?) "
                "ON CONFLICT(url) DO UPDATE SET lastmod=excluded.lastmod, last_fetched=excluded.last_fetched, has_vehicle=excluded.has_vehicle",
                (url, dealer.dealer_id, lastmod or "", now(), int(ok)),
            )
            if ok:
                seen_vins.add(v["vin"])
                save_listing(con, dealer.dealer_id, v, stats)
            if stats["pages_fetched"] % 50 == 0:
                con.commit()

        # 3. lifecycle: cars no longer listed (skip when the crawl looks broken, so we never "sell" a whole lot by mistake)
        if pages and status == "ok":
            live = con.execute("SELECT vin FROM listings WHERE dealer_id=? AND status='live'", (dealer.dealer_id,)).fetchall()
            missing = [x for (x,) in live if x not in seen_vins]
            if live and len(missing) > 0.5 * len(live) and len(live) > 10:
                status = "suspicious_drop"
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
    except Blocked as b:
        status = f"blocked:{b}"
        stats["blocked"] += 1
    except Exception as e:  # one bad site must never stop the run
        status = f"error:{type(e).__name__}"
        stats["errors"] += 1
    live_n = con.execute("SELECT COUNT(*) FROM listings WHERE dealer_id=? AND status='live'", (dealer.dealer_id,)).fetchone()[0]
    con.execute(
        "INSERT INTO dealers(dealer_id, name, website, province, city, platform, last_crawl, last_status, listings_live) VALUES (?,?,?,?,?,?,?,?,?) "
        "ON CONFLICT(dealer_id) DO UPDATE SET name=excluded.name, website=excluded.website, province=excluded.province, city=excluded.city, "
        "platform=excluded.platform, last_crawl=excluded.last_crawl, last_status=excluded.last_status, listings_live=excluded.listings_live",
        (dealer.dealer_id, dealer.name, dealer.website, dealer.province, dealer.city, platform, now(),
         status if status != "ok" else f"ok:{source}", live_n),
    )
    con.commit()
    print(f"[{dealer.dealer_id}] {dealer.name}: {status}, source={source}, platform={platform}, live={live_n}, requests={site.requests}", flush=True)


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


OPTOUTS_URL = os.getenv("OPTOUTS_URL", "https://bestcarsforsale.ca/api/internal/optouts")


def load_optouts() -> set[str]:
    """Dealers who opted out on the site (dealer_id or domain, one per line). Needs INTERNAL_TOKEN; empty without it."""
    token = os.getenv("INTERNAL_TOKEN", "")
    if not token:
        return set()
    try:
        r = httpx.get(OPTOUTS_URL, headers={"Authorization": f"Bearer {token}", "User-Agent": USER_AGENT}, timeout=20)
        r.raise_for_status()
    except httpx.HTTPError as e:
        print(f"warning: could not read opt-outs from the site ({e}); dealers.csv is still honoured", flush=True)
        return set()
    return {line.strip().lower() for line in r.text.splitlines() if line.strip()}


def drop_optouts(dealers: list[Dealer], optouts: set[str]) -> list[Dealer]:
    keep = []
    for d in dealers:
        domain = urlparse(d.website).netloc.lower().removeprefix("www.")
        if d.dealer_id.lower() in optouts or domain in optouts:
            print(f"skip (opted out on the site): {d.dealer_id}", flush=True)
            continue
        keep.append(d)
    return keep


def shard_of(dealer_id: str, shards: int) -> int:
    return int(hashlib.md5(dealer_id.encode()).hexdigest(), 16) % shards


async def main() -> int:
    dealers = drop_optouts(load_dealers(DEALERS_CSV), load_optouts())
    shards, shard = int(os.getenv("SHARDS", "1")), int(os.getenv("SHARD", "0"))
    dealers = [d for d in dealers if shard_of(d.dealer_id, shards) == shard]
    if not dealers:
        print("No dealers for this shard in", DEALERS_CSV)
        return 0
    con = open_db(DB_PATH)
    # dealers crawled longest ago go first, so a run that hits its time budget rotates fairly
    last = dict(con.execute("SELECT dealer_id, last_crawl FROM dealers").fetchall())
    dealers.sort(key=lambda d: last.get(d.dealer_id) or "")
    stats = dict(pages_fetched=0, listings_new=0, listings_updated=0, listings_sold=0, errors=0, blocked=0, skipped_time=0)
    started = now()
    limits = httpx.Limits(max_connections=MAX_SITES_PARALLEL * 2, max_keepalive_connections=MAX_SITES_PARALLEL)
    async with httpx.AsyncClient(headers={"User-Agent": USER_AGENT, "Accept-Language": "en-CA,en;q=0.9,fr-CA;q=0.8"},
                                 timeout=TIMEOUT, follow_redirects=True, limits=limits, http2=False) as client:
        sem = asyncio.Semaphore(MAX_SITES_PARALLEL)

        async def run(d):
            async with sem:
                try:
                    await asyncio.wait_for(crawl_dealer(client, con, d, stats), timeout=DEALER_TIMEOUT_S)
                except asyncio.TimeoutError:
                    con.execute("UPDATE dealers SET last_status='partial_dealer_timeout', last_crawl=? WHERE dealer_id=?", (now(), d.dealer_id))
                    con.commit()
                    print(f"[{d.dealer_id}] {d.name}: dealer time limit reached, continuing next run", flush=True)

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
        f"- New listings: {stats['listings_new']} · updated: {stats['listings_updated']} · sold: {stats['listings_sold']} · blocked sites: {stats['blocked']} · errors: {stats['errors']} · not reached (time): {stats['skipped_time']}",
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
