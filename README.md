# BestCarsForSale.ca dealer crawler (Canada)

Nightly crawler that reads Canadian dealer websites and stores their used-car listings in SQLite.

## How it works
1. `dealers.csv` lists Canadian dealers (`dealer_id,name,website,province,city`). Rows without a valid province code (ON, QC, BC, AB, MB, SK, NS, NB, NL, PE, YT, NT, NU) are skipped.
2. For each dealer: read `robots.txt` (including any crawl-delay), find sitemaps and keep used-vehicle page URLs. If the sitemaps have none, open the site's used-inventory listing pages (found in its menu or at common paths) and follow pagination to collect vehicle links.
3. Fetch only new or changed vehicle pages, then read schema.org `Car`/`Vehicle` data (JSON-LD, or microdata as a fallback): VIN, year, make, model, trim, price, km, photo.
4. Keep CAD-priced listings with a real VIN and a price between $500 and $500,000.
5. A car missing from the dealer's sitemap for 2 runs is marked `sold` (kept for price history). If more than half a dealer's cars vanish at once, nothing is marked sold and the dealer is flagged `suspicious_drop`.

## Running
- 4 crawlers run in parallel, each on a quarter of the dealers (`SHARD`/`SHARDS`), then a summary job merges them and prints the totals.
- Dealers crawled longest ago go first; each run has a time budget, and one dealer can use at most 25 minutes, so runs always finish and save. Unfinished work continues the next night.
- A site that refuses the crawler (403 and similar) is recorded as `blocked:<code>` and left alone. The crawler never tries to get around a block.
- GitHub Actions runs it every night (Actions tab → "Nightly dealer crawl (Canada)" → Run workflow to start it by hand). The summary table appears on each run's page.
- The SQLite database is kept in the Actions cache, not committed, so listing data stays out of this public repo. Caches unused for 7 days are deleted; the nightly run keeps it alive.
- Locally: `pip install -r requirements.txt && python crawler.py` → `data/listings.sqlite`. Tests: `python tests/test_crawler.py`.

## Publishing to the site
After the summary job merges the shards, it loads `data/all.sqlite` into the site's Cloudflare D1 database with the site repo's `scripts/nightly-sync.sh` (which refuses to import if listings fell by more than half). This step runs only when these repository secrets exist: `CLOUDFLARE_API_TOKEN` (D1 edit), `CLOUDFLARE_ACCOUNT_ID`, `SITE_REPO_TOKEN` (read-only access to the site repo). Optional: `SITE_INTERNAL_TOKEN` lets the crawler skip dealers who opted out on the site; variable `SITE_REF` picks the site branch (default `main`).

## Settings (environment variables)
`PER_SITE_DELAY` (default 1.5 s between requests to one site) · `MAX_SITES_PARALLEL` (20 dealers at once) · `MAX_PAGES_PER_DEALER` (400 per run) · `CRAWLER_UA`.

## Rules
- Obeys robots.txt and identifies itself as `BestCarsForSaleBot` (contact page: https://bestcarsforsale.ca/bot); one request at a time per dealer site.
- No proxies, no CAPTCHA solving, no marketplace sites (AutoTrader.ca, CarGurus, Kijiji).
- Honour dealer opt-out requests within 24 hours: delete the row from `dealers.csv`.
- Link every listing back to the dealer's own page.

## Data sources
The Ontario dealer list in `dealers.csv` comes from OpenStreetMap (shops tagged `shop=car` with a website). Map data © OpenStreetMap contributors, available under the Open Database License (ODbL): https://www.openstreetmap.org/copyright
