import json
import os
import sys
import time
from typing import Any
from urllib.parse import quote

from sync_scenes import (
    DETAIL_DELAY_SEC,
    DRY_RUN,
    REQUEST_TIMEOUT,
    SUPABASE_URL,
    VERIFY_IMB,
    build_search_text,
    clean_text,
    fetch_scene_detail,
    make_scraper_session,
    make_supabase_session,
)

BACKFILL_LIMIT = max(1, int(os.environ.get("BACKFILL_LIMIT", "60")))
FORCE_REFRESH = os.environ.get("FORCE_REFRESH", "false").strip().lower() in {"1", "true", "yes"}
ONLY_MISSING_SYNOPSIS = os.environ.get("ONLY_MISSING_SYNOPSIS", "false").strip().lower() in {"1", "true", "yes"}
ONLY_MISSING_HD = os.environ.get("ONLY_MISSING_HD", "false").strip().lower() in {"1", "true", "yes"}
PAGE_SIZE = 1000

SELECT_COLS = (
    "scene_id,list_id,title,release_date,poster_url,hd_poster_url,"
    "data18_url,cast_names,studio,webserie,site,network,media_group,synopsis"
)


def needs_backfill(row: dict[str, Any]) -> bool:
    if FORCE_REFRESH:
        return True
    missing_syn = not clean_text(row.get("synopsis"))
    missing_good_hd = "imb.dt18.com" not in (row.get("hd_poster_url") or "").lower()

    if ONLY_MISSING_SYNOPSIS and ONLY_MISSING_HD:
        return missing_syn or missing_good_hd
    if ONLY_MISSING_SYNOPSIS:
        return missing_syn
    if ONLY_MISSING_HD:
        return missing_good_hd
    return missing_syn or missing_good_hd


def fetch_existing_rows(sb) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    offset = 0
    while True:
        url = (
            f"{SUPABASE_URL}/rest/v1/scenes"
            f"?select={SELECT_COLS}&order=list_id.desc.nullslast"
            f"&limit={PAGE_SIZE}&offset={offset}"
        )
        res = sb.get(url, timeout=REQUEST_TIMEOUT)
        res.raise_for_status()
        batch = res.json()
        if not batch:
            break
        rows.extend(batch)
        if len(batch) < PAGE_SIZE:
            break
        offset += PAGE_SIZE
    return rows


def poster_tier(url: str) -> int:
    low = (url or "").lower()
    if "imb.dt18.com" in low:
        return 4
    if "cdn.dt18.com" in low and "/media/t/" not in low and "/media/scenes/" in low:
        return 3
    if "/media/t/3/" in low:
        return 2
    if "/media/t/4/" in low:
        return 1
    return 0


def build_patch(existing: dict[str, Any], scraped: dict[str, Any]) -> dict[str, Any]:
    patch: dict[str, Any] = {}

    new_syn = clean_text(scraped.get("synopsis"))
    if new_syn and (FORCE_REFRESH or not clean_text(existing.get("synopsis"))):
        patch["synopsis"] = new_syn

    # Upgrade hd_poster_url only when new tier is higher (or existing is empty).
    old_hd = clean_text(existing.get("hd_poster_url"))
    new_hd = clean_text(scraped.get("hd_poster_url"))
    if new_hd and (not old_hd or poster_tier(new_hd) > poster_tier(old_hd)):
        patch["hd_poster_url"] = new_hd

    # Upgrade poster_url up to mid-res (tier 3); keep imb strictly for hd_poster_url.
    old_poster = clean_text(existing.get("poster_url"))
    new_poster = clean_text(scraped.get("poster_url"))
    if new_poster and (
        not old_poster
        or (poster_tier(new_poster) > poster_tier(old_poster) and poster_tier(new_poster) <= 3)
    ):
        patch["poster_url"] = new_poster

    for field in ("title", "release_date", "data18_url", "studio", "webserie", "site", "network", "media_group"):
        if not clean_text(existing.get(field)) and clean_text(scraped.get(field)):
            patch[field] = scraped[field]

    if not (existing.get("cast_names") or []) and (scraped.get("cast_names") or []):
        patch["cast_names"] = scraped["cast_names"]

    search_fields = {"title", "studio", "webserie", "site", "network", "media_group", "cast_names"}
    if search_fields.intersection(patch.keys()):
        patch["search_text"] = build_search_text({**existing, **patch})

    return patch


def patch_scene(sb, scene_id: str, patch: dict[str, Any]) -> None:
    url = f"{SUPABASE_URL}/rest/v1/scenes?scene_id=eq.{quote(scene_id, safe='')}"
    headers = {"Prefer": "return=minimal"}
    for attempt in range(1, 4):
        res = sb.patch(url, headers=headers, json=patch, timeout=REQUEST_TIMEOUT)
        if res.status_code in {429, 500, 502, 503, 504} and attempt < 3:
            time.sleep(attempt * 3)
            continue
        if res.status_code >= 400:
            print(f"[error] PATCH {scene_id} HTTP {res.status_code}: {res.text[:500]}")
        res.raise_for_status()
        return


def main() -> int:
    sb = make_supabase_session()
    scraper = make_scraper_session()

    all_rows = fetch_existing_rows(sb)
    targets = [r for r in all_rows if needs_backfill(r)][:BACKFILL_LIMIT]
    print(
        f"[backfill] total_rows={len(all_rows)} matched={len(targets)} "
        f"limit={BACKFILL_LIMIT} verify_imb={VERIFY_IMB} dry_run={DRY_RUN}"
    )
    if not targets:
        print("[done] Nothing to backfill.")
        return 0

    updated = 0
    skipped = 0
    failed = 0

    for idx, existing in enumerate(targets, start=1):
        sid = str(existing["scene_id"]).strip()
        target_url = clean_text(existing.get("data18_url")) or f"https://www.data18.com/scenes/{sid}"
        candidate = {
            "scene_id": sid,
            "list_id": existing.get("list_id"),
            "release_date": existing.get("release_date"),
            "data18_url": target_url,
            "fallback_title": existing.get("title"),
            "fallback_poster": existing.get("poster_url"),
            "fallback_cast": existing.get("cast_names") or [],
            "fallback_studio": existing.get("studio"),
            "fallback_site": existing.get("site"),
            "fallback_network": existing.get("network"),
        }

        try:
            scraped, debug = fetch_scene_detail(scraper, candidate)
            patch = build_patch(existing, scraped)
            if not patch:
                skipped += 1
                print(
                    f"[{idx}/{len(targets)}] {sid} | no-change | "
                    f"syn_src={debug.get('synopsis_source')} imb={bool(debug.get('verified_imb'))}"
                )
            elif DRY_RUN:
                updated += 1
                print(f"[{idx}/{len(targets)}] {sid} | DRY_RUN patch={json.dumps(patch)[:300]}")
            else:
                patch_scene(sb, sid, patch)
                updated += 1
                print(
                    f"[{idx}/{len(targets)}] {sid} | updated={list(patch.keys())} | "
                    f"syn_src={debug.get('synopsis_source')} imb={bool(debug.get('verified_imb'))}"
                )
        except Exception as err:
            failed += 1
            print(f"[{idx}/{len(targets)}] {sid} | error={err}")

        if idx < len(targets) and DETAIL_DELAY_SEC > 0:
            time.sleep(DETAIL_DELAY_SEC)

    print(f"[done] updated={updated} skipped={skipped} failed={failed}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
