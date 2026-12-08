"""One request per dealer homepage: record HTTP status and which bot-protection service answered.

Diagnosis only. It identifies itself the same way as the crawler and never retries around a block.
"""
import asyncio, os, re, sys
from collections import Counter
import httpx
from crawler import load_dealers, USER_AGENT, DEALERS_CSV

SIGNS = [  # (vendor, where, pattern)
    ("Cloudflare", "header", r"cf-ray|cf-mitigated|__cf_bm|cloudflare"),
    ("Akamai", "header", r"akamai|ak_bmsc|x-akamai|edgesuite|bm_sz"),
    ("Imperva/Incapsula", "header", r"incap_ses|visid_incap|x-iinfo|incapsula"),
    ("Sucuri", "header", r"x-sucuri|sucuri"),
    ("AWS WAF/CloudFront", "header", r"x-amz-cf-id|awselb|aws-waf|x-amzn-waf"),
    ("DataDome", "header", r"datadome|x-datadome"),
    ("PerimeterX/HUMAN", "header", r"_px|perimeterx|px-captcha"),
    ("Fastly", "header", r"x-fastly|fastly"),
    ("Azure Front Door", "header", r"x-azure-ref|azurefd"),
    ("Cloudflare", "body", r"cf-browser-verification|challenge-platform|Attention Required! \| Cloudflare|Just a moment"),
    ("Imperva/Incapsula", "body", r"_Incapsula_Resource|Incapsula incident"),
    ("Akamai", "body", r"Reference #\d+\.\w+|Access Denied.*You don't have permission"),
    ("Sucuri", "body", r"Sucuri WebSite Firewall"),
    ("Wordfence", "body", r"Wordfence|wfls-"),
]

def vendor(r: httpx.Response) -> str:
    head = "\n".join(f"{k}: {v}" for k, v in r.headers.items()).lower()
    body = r.text[:20000] if r.content else ""
    for name, where, pat in SIGNS:
        if re.search(pat, head if where == "header" else body, re.I):
            return name
    return f"none detected (server: {r.headers.get('server', '?')[:30]})"

async def check(client, d, sem, rows):
    async with sem:
        try:
            r = await client.get(d.website)
            rows.append((d.dealer_id, r.status_code, vendor(r), r.headers.get("server", "")[:30]))
        except Exception as e:
            rows.append((d.dealer_id, "no answer", type(e).__name__, ""))

async def main():
    dealers = load_dealers(DEALERS_CSV)
    rows, sem = [], asyncio.Semaphore(30)
    async with httpx.AsyncClient(headers={"User-Agent": USER_AGENT}, timeout=httpx.Timeout(15, connect=8), follow_redirects=True) as c:
        await asyncio.gather(*(check(c, d, sem, rows) for d in dealers))
    ok = [r for r in rows if r[1] == 200]
    blocked = [r for r in rows if r[1] != 200]
    by = Counter((str(r[1]), r[2]) for r in blocked)
    allv = Counter(r[2] for r in rows)
    lines = ["## Why dealer sites refuse the crawler", "",
             f"- Dealers checked: {len(rows)} · answered 200: {len(ok)} · refused or failed: {len(blocked)}", "",
             "| Response | Protection service | Dealers |", "|---|---|---|",
             *[f"| {s} | {v} | {n} |" for (s, v), n in by.most_common()], "",
             "| Protection service (all dealers, including those that answered) | Dealers |", "|---|---|",
             *[f"| {v} | {n} |" for v, n in allv.most_common(15)], "",
             "<details><summary>Every refused dealer</summary>", "", "| Dealer | Response | Service | Server |", "|---|---|---|---|",
             *[f"| {a} | {b} | {c} | {d} |" for a, b, c, d in sorted(blocked, key=lambda x: str(x[2]))], "", "</details>"]
    text = "\n".join(lines)
    print(text)
    if os.getenv("GITHUB_STEP_SUMMARY"):
        open(os.environ["GITHUB_STEP_SUMMARY"], "a").write(text + "\n")

if __name__ == "__main__":
    asyncio.run(main())
