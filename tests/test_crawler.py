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
    st = dict(pages_fetched=0, listings_new=0, listings_updated=0, listings_sold=0, errors=0)
    asyncio.run(run_once(con, st))
    rows = con.execute("SELECT vin, model, price, km, image, status FROM listings ORDER BY vin").fetchall()
    print("run1", st, rows)
    assert len(rows) == 2, "USD listing must be skipped"
    assert rows[0][4] == "https://dealer.test/img/1.jpg"
    st2 = dict(pages_fetched=0, listings_new=0, listings_updated=0, listings_sold=0, errors=0)
    asyncio.run(run_once(con, st2)); print("run2 (nothing changed)", st2)
    assert st2["pages_fetched"] == 0, "unchanged pages must not be refetched"
    STATE["cars"].pop("/used/2018-toyota-rav4-2T3BFREV0JW000002")
    for i in (3, 4):
        s = dict(pages_fetched=0, listings_new=0, listings_updated=0, listings_sold=0, errors=0)
        asyncio.run(run_once(con, s)); print(f"run{i} (RAV4 removed)", s)
    status = dict(con.execute("SELECT model, status FROM listings").fetchall()); print(status)
    assert status == {"Corolla": "live", "RAV4": "sold"}
    # Canada-only dealer loading
    p = tempfile.mktemp(suffix=".csv")
    open(p, "w").write("dealer_id,name,website,province,city\na,A,a.ca,ON,Toronto\nb,B,b.com,TX,Dallas\n")
    assert [d.dealer_id for d in crawler.load_dealers(p)] == ["a"]
    print("ALL TESTS PASSED")

main()
