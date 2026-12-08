"""Merge the shard databases (data/shard-*/listings.sqlite) into data/all.sqlite and print one summary."""
import glob, os, sqlite3, sys
import crawler

def main() -> int:
    shards = sorted(glob.glob("data/shard-*/listings.sqlite"))
    if not shards:
        print("No shard databases found.")
        return 0
    out = "data/all.sqlite"
    if os.path.exists(out):
        os.remove(out)
    con = crawler.open_db(out)
    for i, path in enumerate(shards):
        con.execute(f"ATTACH DATABASE ? AS s{i}", (path,))
        for table in ("dealers", "listings", "price_history"):
            con.execute(f"INSERT OR REPLACE INTO {table} SELECT * FROM s{i}.{table}")
        con.commit()
        con.execute(f"DETACH DATABASE s{i}")
    n_dealers = con.execute("SELECT COUNT(*) FROM dealers").fetchone()[0]
    stats = dict(pages_fetched=0, listings_new=0, listings_updated=0, listings_sold=0, errors=0, blocked=0, skipped_time=0)
    for status, n in con.execute("SELECT last_status, COUNT(*) FROM dealers GROUP BY 1"):
        if status.startswith("blocked"):
            stats["blocked"] += n
        elif status.startswith("error"):
            stats["errors"] += n
    print(f"Merged {len(shards)} shard databases.")
    crawler.write_summary(con, stats, n_dealers)
    return 0

if __name__ == "__main__":
    sys.exit(main())
