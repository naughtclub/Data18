import os
import sys
import time
from typing import Any

from sync_scenes import (
    DRY_RUN,
    REQUEST_TIMEOUT,
    SUPABASE_URL,
    VERIFY_IMB,
    build_listing_url,
    clean_text,
    fetch_html,
    fetch_scene_detail,
    looks_blocked,
    make_scraper_session,
    make_supabase_session,
    parse_listing_candidates,
    upsert_scenes,
)

START_PAGE = max(1, int(os.environ.get("START_PAGE", "2")))
MAX_PAGES = max(1, int(os.environ.get("MAX_PAGES", "5")))
MAX_SCENES_PER_RUN = max(1, int(os.environ.get("MAX_SCENES_PER_RUN", "150")))
PAGE_DELAY_SEC = float(os.environ.get("PAGE_DELAY_SEC", "2.5"))
DETAIL_DELAY_SEC = float(os.environ.get("DETAIL_DELAY_SEC", "1.5"))
ID_PAGE_SIZE = 1000


def fetch_all_scene_ids(sb) -> set[str]:
    """Load every scene_id in public.scenes (paginates past PostgREST's 1,000-row cap)."""
    known: set[str] = set()
    offset = 0

    while True:
        url = (
            f"{SUPABASE_URL}/rest/v1/scenes"
            "?select=scene_id&order=scene_id.asc"
            f"&limit={ID_PAGE_SIZE}&offset={offset}"
        )
        res = sb.get(url, timeout=REQUEST_TIMEOUT)
        res.raise_for_status()
        rows = res.json()
        if not rows:
            break

        for row in rows:
            sid = row.get("scene_id")
            if sid is not None:
                known.add(str(sid).strip())

        if len(rows) < ID_PAGE_SIZE:
            break
        offset += ID_PAGE_SIZE

    return known


def main() -> int:
    sb = make_supabase_session()
    scraper = make_scraper_session()

    known_ids = fetch_all_scene_ids(sb)
    end_page = START_PAGE + MAX_PAGES - 1
    print(
        f"[crawl] known_ids={len(known_ids)} pages={START_PAGE}-{end_page} "
        f"max_scenes={MAX_SCENES_PER_RUN} verify_imb={VERIFY_IMB} dry_run={DRY_RUN}"
    )

    seen_page_heads: set[str] = set()
    total_attempted = 0
    total_saved = 0
    last_page = START_PAGE
    consecutive_blocks = 0

    for page in range(START_PAGE, end_page + 1):
        last_page = page
        remaining = MAX_SCENES_PER_RUN - total_attempted
        if remaining <= 0:
            print(f"[stop] Reached MAX_SCENES_PER_RUN={MAX_SCENES_PER_RUN}.")
            break

        listing_url = build_listing_url(page)
        status, final_url, html_text = fetch_html(scraper, listing_url)
        if looks_blocked(status, html_text):
            print(
                f"[blocked] HTTP {status} on page {page} ({final_url}). "
                f"Snippet: {clean_text(html_text[:300])}"
            )
            print(f"[resume] Re-run with start_page={page}")
            return 1
        if status != 200:
            print(f"[error] HTTP {status} on page {page} ({final_url})")
            print(f"[resume] Re-run with start_page={page}")
            return 1

        candidates = parse_listing_candidates(html_text, final_url)
        print(f"[page {page}] found {len(candidates)} scene link(s) at {final_url}")
        if not candidates:
            print("[stop] No scene links matched; reached end of listing or HTML changed.")
            break

        head_id = candidates[0]["scene_id"]
        if head_id in seen_page_heads:
            print(
                f"[stop] Page {page} repeated head scene_id={head_id}; "
                "pagination URL likely needs LISTING_PAGE_TEMPLATE."
            )
            break
        seen_page_heads.add(head_id)

        page_candidates: list[dict[str, Any]] = []
        for cand in candidates:
            if cand["scene_id"] in known_ids:
                continue
            known_ids.add(cand["scene_id"])
            page_candidates.append(cand)
            if len(page_candidates) >= remaining:
                break

        if not page_candidates:
            print(f"[page {page}] all scenes already in Supabase; continuing...")
            if page < end_page and PAGE_DELAY_SEC > 0:
                time.sleep(PAGE_DELAY_SEC)
            continue

        page_rows: list[dict[str, Any]] = []
        aborted = False
        for idx, cand in enumerate(page_candidates, start=1):
            try:
                row, debug = fetch_scene_detail(scraper, cand)
                consecutive_blocks = 0
                page_rows.append(row)
                has_imb = "yes" if debug.get("verified_imb") else "no"
                has_syn = "yes" if row.get("synopsis") else "no"
                print(
                    f"[p{page} {idx}/{len(page_candidates)}] {row['scene_id']} | "
                    f"list_id={row['list_id']} | {row['release_date']} | "
                    f"imb={has_imb} syn={has_syn} | {row['title']}"
                )
            except Exception as err:
                msg = str(err)
                print(f"[warn] Skipping {cand['data18_url']}: {msg}")
                if "blocked/challenged" in msg.lower():
                    consecutive_blocks += 1
                    if consecutive_blocks >= 3:
                        print(
                            f"[blocked] Hit {consecutive_blocks} consecutive blocks; "
                            "saving progress and stopping."
                        )
                        aborted = True
                        break
            if idx < len(page_candidates) and DETAIL_DELAY_SEC > 0:
                time.sleep(DETAIL_DELAY_SEC)

        total_attempted += len(page_candidates)
        if page_rows:
            total_saved += upsert_scenes(sb, page_rows)

        if aborted:
            print(f"[resume] Re-run with start_page={page}")
            return 1
        if total_attempted >= MAX_SCENES_PER_RUN:
            print(f"[stop] Reached MAX_SCENES_PER_RUN={MAX_SCENES_PER_RUN}.")
            break
        if page < end_page and PAGE_DELAY_SEC > 0:
            time.sleep(PAGE_DELAY_SEC)

    print(
        f"[done] {'Would upsert' if DRY_RUN else 'Upserted'} {total_saved} scene(s) | "
        f"last_page={last_page} | next_start_page={last_page + 1}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
