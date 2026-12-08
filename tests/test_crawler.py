"""Offline test: a fake Canadian dealer site served through httpx.MockTransport."""
import asyncio, json, os, sys, tempfile
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ["PER_SITE_DELAY"] = "0"
import httpx, crawler

def vdp(vin, price, km, model):
    ld = {"@context": "https://schema.org", "@type": "Car", "name": f"2018 Toyota {model}",
          "vehicleIdentificationNumber": vin, "brand": {"@type": "Brand", "name": "Toyota"}, "model": model,
          "vehicleModelDate": "2018", "mileageFromOdometer": {"@type": "QuantitativeValue", "value": km, "unitCode": "KMT"},
          "offers": {"@type": "Offer", "price": price, "priceCurrency": "CAD"}, "image": ["/img/1.jpg"]}
    return f"<html><head><script type='application/ld+json'>{json.dumps(ld)}</script></head><body>d2cmedia</body></html>"

STATE = {"cars": {"/used/2018-toyota-corolla-2T1BURHE0JC000001": ("2T1BURHE0JC000001", 15995, 82000, "Corolla"),
                  "/used/2018-toyota-rav4-2T3BFREV0JW000002": ("2T3BFREV0JW000002", 24995, 95000, "RAV4"),
                  "/used/2019-toyota-camry-USD": ("4T1B11HK0KU000003", 19995, 50000, "Camry")}}

def handler(req: httpx.Request):
    path = req.url.path
    if path == "/robots.txt":
        return httpx.Response(200, text="User-agent: *\nDisallow: /admin\nSitemap: https://dealer.test/sitemap.xml\n")
    if path == "/sitemap.xml":
        urls = "".join(f"<url><loc>https://dealer.test{p}</loc><lastmod>2026-12-01</lastmod></url>" for p in STATE["cars"])
        return httpx.Response(200, text=f"<urlset>{urls}<url><loc>https://dealer.test/blog/post</loc></url></urlset>")
    if path in STATE["cars"]:
        vin, price, km, model = STATE["cars"][path]
        html = vdp(vin, price, km, model)
        if "USD" in path:
            html = html.replace('"CAD"', '"USD"')
        return httpx.Response(200, text=html)
    return httpx.Response(200, text="<html>d2cmedia home</html>")

async def run_once(con, stats):
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler), follow_redirects=True) as c:
        await crawler.crawl_dealer(c, con, crawler.Dealer("dealer.test", "Test Toyota", "https://dealer.test", "ON", "Toronto"), stats)

def main():
    db = tempfile.mktemp(suffix=".sqlite"); con = crawler.open_db(db)
    st = dict(pages_fetched=0, listings_new=0, listings_updated=0, listings_sold=0, errors=0, blocked=0, skipped_time=0)
    asyncio.run(run_once(con, st))
    rows = con.execute("SELECT vin, model, price, km, image, status FROM listings ORDER BY vin").fetchall()
    print("run1", st, rows)
    assert len(rows) == 2, "USD listing must be skipped"
    assert rows[0][4] == "https://dealer.test/img/1.jpg"
    st2 = dict(pages_fetched=0, listings_new=0, listings_updated=0, listings_sold=0, errors=0, blocked=0, skipped_time=0)
    asyncio.run(run_once(con, st2)); print("run2 (nothing changed)", st2)
    assert st2["pages_fetched"] == 0, "unchanged pages must not be refetched"
    STATE["cars"].pop("/used/2018-toyota-rav4-2T3BFREV0JW000002")
    for i in (3, 4):
        s = dict(pages_fetched=0, listings_new=0, listings_updated=0, listings_sold=0, errors=0, blocked=0, skipped_time=0)
        asyncio.run(run_once(con, s)); print(f"run{i} (RAV4 removed)", s)
    status = dict(con.execute("SELECT model, status FROM listings").fetchall()); print(status)
    assert status == {"Corolla": "live", "RAV4": "sold"}
    # Canada-only dealer loading
    p = tempfile.mktemp(suffix=".csv")
    open(p, "w").write("dealer_id,name,website,province,city\na,A,a.ca,ON,Toronto\nb,B,b.com,TX,Dallas\n")
    assert [d.dealer_id for d in crawler.load_dealers(p)] == ["a"]
    print("ALL TESTS PASSED")

main()

# --- URL matching and odd field types (sm360-style sites)
assert crawler.is_used_vdp("https://www.boltontoyota.ca/en/used-inventory/gmc/sierra-2500hd/2024-gmc-sierra-2500hd-id38853355")
assert not crawler.is_used_vdp("https://www.bramgatevw.ca/en/new-inventory/volkswagen/jetta/2027-volkswagen-jetta-id39298220")
assert not crawler.is_used_vdp("https://www.boltontoyota.ca/en/used-inventory")
assert not crawler.is_used_vdp("https://www.boltontoyota.ca/en/news/view/toyota-certified-pre-owned/62893")
assert not crawler.is_used_vdp("https://www.boltontoyota.ca/en/new-catalog/toyota/2026-toyota-corolla-le-id31737")
html = """<script type="application/ld+json">{"@context":"https://schema.org","@type":"Car","brand":{"@type":"Brand","name":"GMC"},
"model":["Sierra 2500HD"],"vehicleConfiguration":{"name":"Denali"},"bodyType":["Pickup"],"modelDate":"2024",
"mileageFromOdometer":{"@type":"QuantitativeValue","unitCode":"KMT","value":"21097"},
"offers":{"@type":"Offer","price":"79988","priceCurrency":"CAD"},"vehicleIdentificationNumber":"1GT19REY5RF349999"}</script>"""
v = crawler.extract_vehicle(html, "https://x.ca/en/used-inventory/gmc/sierra/2024-gmc-sierra-id1")
assert v["make"] == "GMC" and v["model"] == "Sierra 2500HD" and v["trim"] == "Denali" and v["body"] == "Pickup", v
assert v["price"] == 79988 and v["km"] == 21097 and v["year"] == 2024 and crawler.valid_listing(v), v
print("URL + FIELD TESTS PASSED")

# --- robustness features
import asyncio as _a
LISTING = {
 "/": "<html><a href='/used-vehicles'>Used</a> d2cmedia</html>",
 "/robots.txt": "User-agent: *\nCrawl-delay: 0\n",
 "/used-vehicles": "<a href='/used-vehicles/2019-honda-civic-id1001'>Civic</a><a href='/used-vehicles/2020-mazda-cx-5-id1002'>CX-5</a><link rel='next' href='/used-vehicles?page=2'>",
 "/used-vehicles?page=2": "<a href='/used-vehicles/2017-ford-escape-id1003'>Escape</a>",
}
def md_page(vin, price):
    return f"""<div itemscope itemtype='https://schema.org/Car'><span itemprop='name'>Car</span>
    <meta itemprop='vehicleIdentificationNumber' content='{vin}'><meta itemprop='brand' content='Honda'>
    <meta itemprop='model' content='Civic'><meta itemprop='vehicleModelDate' content='2019'>
    <span itemprop='mileageFromOdometer'>64000</span><meta itemprop='price' content='{price}'><meta itemprop='priceCurrency' content='CAD'></div>"""
for i, (vin, price) in enumerate([("2HGFC2F59KH000001", 18995), ("JM3KFBCM1L0000002", 24995), ("1FMCU9GD1HU000003", 15995)]):
    LISTING[["/used-vehicles/2019-honda-civic-id1001", "/used-vehicles/2020-mazda-cx-5-id1002", "/used-vehicles/2017-ford-escape-id1003"][i]] = md_page(vin, price)
def h2(req):
    key = req.url.path + (("?" + req.url.query.decode()) if req.url.query else "")
    if key in LISTING: return httpx.Response(200, text=LISTING[key])
    return httpx.Response(404, text="nope")
async def run_listing(con, st):
    async with httpx.AsyncClient(transport=httpx.MockTransport(h2), follow_redirects=True) as c:
        await crawler.crawl_dealer(c, con, crawler.Dealer("listing.test", "Listing Honda", "https://listing.test", "ON", "Ottawa"), st)
con2 = crawler.open_db(tempfile.mktemp(suffix=".sqlite"))
st = dict(pages_fetched=0, listings_new=0, listings_updated=0, listings_sold=0, errors=0, blocked=0, skipped_time=0)
_a.run(run_listing(con2, st))
n = con2.execute("SELECT COUNT(*) FROM listings").fetchone()[0]; print("listing fallback + microdata:", st, n)
assert n == 3, "listing-page fallback with pagination + microdata should find 3 cars"
def h3(req): return httpx.Response(403, text="Forbidden")
async def run_blocked(con, st):
    async with httpx.AsyncClient(transport=httpx.MockTransport(h3), follow_redirects=True) as c:
        await crawler.crawl_dealer(c, con, crawler.Dealer("blocked.test", "Blocked Ford", "https://blocked.test", "ON", ""), st)
_a.run(run_blocked(con2, st))
row = con2.execute("SELECT last_status FROM dealers WHERE dealer_id='blocked.test'").fetchone()
assert row[0] == "blocked:403" and st["blocked"] == 1, row
assert len({crawler.shard_of(f"d{i}", 4) for i in range(40)}) == 4
print("ROBUSTNESS TESTS PASSED")
ds = [crawler.Dealer("a.ca", "A", "https://www.a.ca", "ON", ""), crawler.Dealer("b.ca", "B", "https://b.ca", "ON", ""),
      crawler.Dealer("c.ca", "C", "https://www.c-motors.ca", "ON", "")]
assert [d.dealer_id for d in crawler.drop_optouts(ds, {"a.ca", "c-motors.ca"})] == ["b.ca"]
assert crawler.load_optouts() == set() or os.getenv("INTERNAL_TOKEN")  # no token: nothing fetched
print("OPT-OUT TESTS PASSED")
