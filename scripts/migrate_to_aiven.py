import os, httpx, psycopg

SUPABASE_URL = os.environ["SUPABASE_URL"].rstrip("/")
SUPABASE_KEY = os.environ["SUPABASE_KEY"]
AIVEN_URI    = os.environ["AIVEN_URI"]

CDN_PREFIX = "https://cdn.dt18.com/media/scenes/"
COLS = [
    "scene_id", "list_id", "title", "release_date", "poster_url",
    "hd_poster_url", "cast_names", "studio", "webserie", "site",
    "network", "media_group", "synopsis", "search_text", "ingested_at"
]

def strip_cdn(val):
    if isinstance(val, str) and val.startswith(CDN_PREFIX):
        return val[len(CDN_PREFIX):]
    return val

headers = {
    "apikey": SUPABASE_KEY,
    "Authorization": f"Bearer {SUPABASE_KEY}",
}

placeholders = ", ".join(["%s"] * len(COLS))
insert_sql = f"""
    INSERT INTO public.scenes ({", ".join(COLS)})
    VALUES ({placeholders})
    ON CONFLICT (scene_id) DO NOTHING
"""

with psycopg.connect(AIVEN_URI) as conn, conn.cursor() as cur, httpx.Client(timeout=30) as http:
    offset, batch_size, total = 0, 1000, 0
    while True:
        r = http.get(
            f"{SUPABASE_URL}/rest/v1/scenes",
            headers={**headers, "Range": f"{offset}-{offset + batch_size - 1}"},
            params={"select": ",".join(COLS), "order": "list_id.asc"},
        )
        r.raise_for_status()
        rows = r.json()
        if not rows:
            break

        values = []
        for row in rows:
            row["poster_url"] = strip_cdn(row.get("poster_url"))
            row["hd_poster_url"] = strip_cdn(row.get("hd_poster_url"))
            values.append(tuple(row.get(c) for c in COLS))

        cur.executemany(insert_sql, values)
        conn.commit()
        total += len(rows)
        offset += batch_size
        print(f"Migrated {total} rows...")

print("Done!")
