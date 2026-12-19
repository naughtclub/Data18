import os
import sys
import time
from datetime import datetime, timezone
from typing import Any

import requests

SUPABASE_URL = os.environ["SUPABASE_URL"].strip().rstrip("/")
SUPABASE_SECRET_KEY = os.environ["SUPABASE_SECRET_KEY"].strip()
MAX_PAGES = max(1, int(os.environ.get("MAX_PAGES", "5")))
BATCH_SIZE = max(1, int(os.environ.get("BATCH_SIZE", "200")))
DRY_RUN = os.environ.get("DRY_RUN", "false").strip().lower() in {"1", "true", "yes"}
PAGE_DELAY_SEC = float(os.environ.get("PAGE_DELAY_SEC", "1.5"))

SCENE_COLUMNS = (
    "scene_id",
    "list_id",
    "title",
    "release_date",
    "poster_url",
    "hd_poster_url",
    "data18_url",
    "cast_names",
    "studio",
    "webserie",
    "site",
    "network",
    "media_group",
    "search_text",
    "ingested_at",
)


def make_supabase_session() -> requests.Session:
    """Dedicated non-browser session for Supabase (avoids 401 on sb_secret_ keys)."""
    session = requests.Session()
    headers = {
        "apikey": SUPABASE_SECRET_KEY,
        "Content-Type": "application/json",
        "User-Agent": "stream18-sync/1.0",
    }
    # Legacy service_role JWTs need Authorization: Bearer; new sb_secret_ keys do not.
    if not SUPABASE_SECRET_KEY.startswith("sb_"):
        headers["Authorization"] = f"Bearer {SUPABASE_SECRET_KEY}"
    session.headers.update(headers)
    return session


def get_watermark(sb: requests.Session) -> tuple[int, set[str]]:
    """Fetch highest list_id and the latest 200 scene_ids already in public.scenes."""
    url = (
        f"{SUPABASE_URL}/rest/v1/scenes"
        "?select=scene_id,list_id&order=list_id.desc.nullslast&limit=200"
    )
    res = sb.get(url, timeout=30)
    res.raise_for_status()
    rows = res.json()

    max_list_id = 0
    seen_ids: set[str] = set()
    for row in rows:
        sid = row.get("scene_id")
        if sid is not None:
            seen_ids.add(str(sid))
        lid = row.get("list_id")
        if lid is not None:
            try:
                max_list_id = max(max_list_id, int(lid))
            except (TypeError, ValueError):
                pass

    return max_list_id, seen_ids


def build_search_text(row: dict[str, Any]) -> str:
    cast_raw = row.get("cast_names") or []
    cast_str = " ".join(str(c).strip() for c in cast_raw if c and str(c).strip())
    parts = [
        row.get("title"),
        row.get("studio"),
        row.get("site"),
        row.get("webserie"),
        row.get("network"),
        row.get("media_group"),
        cast_str,
    ]
    return " ".join(str(p).strip() for p in parts if p and str(p).strip())


def normalize_row(raw: dict[str, Any], now_iso: str) -> dict[str, Any]:
    """Keep identical keys across every object in a PostgREST bulk upsert batch."""
    cast_list = raw.get("cast_names")
    if isinstance(cast_list, list):
        clean_cast = [str(c).strip() for c in cast_list if c and str(c).strip()]
    else:
        clean_cast = []

    row = {col: raw.get(col) for col in SCENE_COLUMNS}
    row["scene_id"] = str(raw["scene_id"]).strip()
    row["list_id"] = int(raw["list_id"]) if raw.get("list_id") is not None else None
    row["cast_names"] = clean_cast
    row["search_text"] = build_search_text(row)
    row["ingested_at"] = now_iso
    return row


def upsert_scenes(sb: requests.Session, rows: list[dict[str, Any]]) -> int:
    if not rows:
        return 0

    # Deduplicate by scene_id within the batch to avoid Postgres error 21000
    now_iso = datetime.now(timezone.utc).isoformat()
    deduped: dict[str, dict[str, Any]] = {}
    for raw in rows:
        if raw.get("scene_id") is None:
            continue
        norm = normalize_row(raw, now_iso)
        deduped[norm["scene_id"]] = norm

    items = list(deduped.values())
    if not items:
        return 0

    if DRY_RUN:
        print(f"[DRY_RUN] Would upsert {len(items)} scene(s). Sample: {items[0]}")
        return len(items)

    url = f"{SUPABASE_URL}/rest/v1/scenes?on_conflict=scene_id"
    headers = {"Prefer": "resolution=merge-duplicates,return=minimal"}

    for i in range(0, len(items), BATCH_SIZE):
        chunk = items[i : i + BATCH_SIZE]
        for attempt in range(1, 4):
            res = sb.post(url, headers=headers, json=chunk, timeout=30)
            if res.status_code in {429, 500, 502, 503, 504} and attempt < 3:
                wait = attempt * 3
                print(f"[warn] Supabase HTTP {res.status_code}; retrying in {wait}s...")
                time.sleep(wait)
                continue
            res.raise_for_status()
            break
        print(f"[upsert] Sent batch {i // BATCH_SIZE + 1} ({len(chunk)} row(s))")

    return len(items)


def fetch_listing_page(page: int) -> list[dict[str, Any]]:
    """
    PLUG IN YOUR EXISTING SCRAPER HERE.

    Return newest-first dicts matching SCENE_COLUMNS (excluding search_text/ingested_at,
    which normalize_row fills automatically):
      {
        "scene_id": "1408369",
        "list_id": 123456,
        "title": "...",
        "release_date": "2026-12-19",   # YYYY-MM-DD or None
        "poster_url": "https://...",
        "hd_poster_url": "https://...",
        "data18_url": "https://...",
        "cast_names": ["Name A", "Name B"],
        "studio": "...",
        "webserie": "...",
        "site": "...",
        "network": "...",
        "media_group": "...",
      }
    """
    raise NotImplementedError("Plug your existing Data18 page parser into fetch_listing_page().")


def main() -> int:
    sb = make_supabase_session()
    max_list_id, known_ids = get_watermark(sb)
    print(f"[start] max_list_id={max_list_id} known_recent={len(known_ids)} max_pages={MAX_PAGES} dry_run={DRY_RUN}")

    to_upsert: list[dict[str, Any]] = []

    for page in range(1, MAX_PAGES + 1):
        items = fetch_listing_page(page)
        print(f"[page {page}] parsed {len(items)} item(s)")
        if not items:
            break

        new_on_page = 0
        for item in items:
            sid = str(item.get("scene_id", "")).strip()
            if not sid:
                continue
            lid_raw = item.get("list_id")
            lid = int(lid_raw) if lid_raw is not None else 0

            # Skip scenes already present in recent rows or older/equal to watermark
            if sid in known_ids or (max_list_id and lid and lid <= max_list_id):
                continue

            to_upsert.append(item)
            known_ids.add(sid)
            new_on_page += 1

        if new_on_page == 0:
            print(f"[stop] No unseen scenes on page {page}; caught up.")
            break

        if page < MAX_PAGES and PAGE_DELAY_SEC > 0:
            time.sleep(PAGE_DELAY_SEC)

    total = upsert_scenes(sb, to_upsert)
    print(f"[done] {'Would upsert' if DRY_RUN else 'Upserted'} {total} new scene(s).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
