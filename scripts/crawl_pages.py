import json
import os
import random
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from sync_scenes import (
    DRY_RUN,
    VERIFY_IMB,
    clean_text,
    fetch_html,
    fetch_scene_detail,
    looks_blocked,
    make_db_connection,
    make_scraper_session,
    parse_listing_candidates,
    upsert_scenes,
)

STATE_FILE = Path(os.environ.get("STATE_FILE", "data/crawl_state.json"))
DEFAULT_TOTAL_ANCHOR = int(os.environ.get("TOTAL_ANCHOR", "520729"))
AUTO_RESUME = os.environ.get("AUTO_RESUME", "false").strip().lower() in {"1", "true", "yes"}
OVERRIDE_START_PAGE = os.environ.get("START_PAGE", "").strip()
MAX_PAGES = max(1, int(os.environ.get("MAX_PAGES", "3")))
MAX_SCENES_PER_RUN = max(1, int(os.environ.get("MAX_SCENES_PER_RUN", "90")))
PAGE_DELAY_SEC = float(os.environ.get("PAGE_DELAY_SEC", "2.5"))
DETAIL_DELAY_SEC = float(os.environ.get("DETAIL_DELAY_SEC", "1.6"))
MAX_RUNTIME_SEC = max(60, int(os.environ.get("MAX_RUNTIME_SEC", "480")))
COOLDOWN_MINUTES = max(15, int(os.environ.get("COOLDOWN_MINUTES", "120")))
MAX_TARGET_ROWS = int(os.environ.get("MAX_TARGET_ROWS", "50000"))  # 0 = unlimited
CUSTOM_TEMPLATE = os.environ.get("LISTING_PAGE_TEMPLATE", "").strip()

FATAL_EXCEPTIONS = (NameError, TypeError, AttributeError, KeyError, ImportError)


def load_state() -> dict[str, Any]:
    if STATE_FILE.exists():
        try:
            data = json.loads(STATE_FILE.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                return data
        except (OSError, json.JSONDecodeError) as err:
            print(f"[warn] Could not read {STATE_FILE}: {err}; using defaults.")
    return {
        "next_page": 5,
        "total_anchor": DEFAULT_TOTAL_ANCHOR,
        "last_min_list_id": 520610,
        "cooldown_until": None,
        "total_crawled": 0,
        "last_run_at": None,
        "last_status": "init",
    }


def save_state(state: dict[str, Any]) -> None:
    if DRY_RUN:
        print(f"[DRY_RUN] Would save state: {json.dumps(state)}")
        return
    STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    STATE_FILE.write_text(json.dumps(state, indent=2) + "\n", encoding="utf-8")
    print(f"[state] Saved {STATE_FILE}: {json.dumps(state)}")


def build_page_url(page: int, total_anchor: int) -> str:
    if CUSTOM_TEMPLATE:
        return CUSTOM_TEMPLATE.format(page=page, total=total_anchor)
    return (
        "https://www.data18.com/sys/page.php"
        f"?t=1&b=1&o=0&html=index&html2=&total={total_anchor}&doquery=1&spage={page}&dopage=1"
    )


def fetch_existing_ids_for_page(db, scene_ids: list[str]) -> set[str]:
    cleaned = [str(sid).strip() for sid in scene_ids if sid]
    if not cleaned:
        return set()
    with db.cursor() as cur:
        cur.execute(
            "SELECT scene_id FROM public.scenes WHERE scene_id = ANY(%s)",
            (cleaned,),
        )
        return {str(r[0]).strip() for r in cur.fetchall() if r[0] is not None}


def fetch_total_row_count(db) -> int:
    with db.cursor() as cur:
        cur.execute("SELECT count(*) FROM public.scenes")
        row = cur.fetchone()
        return int(row[0]) if row and row[0] is not None else 0


def sleep_jitter(base_sec: float) -> None:
    if base_sec <= 0:
        return
    time.sleep(random.uniform(base_sec * 0.75, base_sec * 1.45))


def main() -> int:
    started_at = time.monotonic()
    now = datetime.now(timezone.utc)
    state = load_state()

    cooldown_raw = state.get("cooldown_until")
    if AUTO_RESUME and cooldown_raw:
        try:
            cooldown_dt = datetime.fromisoformat(cooldown_raw)
            if now < cooldown_dt:
                print(f"[cooldown] Skipping until {cooldown_dt.isoformat()}")
                return 0
        except ValueError:
            pass

    start_page = (
        max(1, int(OVERRIDE_START_PAGE))
        if OVERRIDE_START_PAGE
        else max(1, int(state.get("next_page", 5)))
    )
    total_anchor = int(state.get("total_anchor") or DEFAULT_TOTAL_ANCHOR)
    last_min_lid = state.get("last_min_list_id")

    with make_db_connection() as db:
        if MAX_TARGET_ROWS > 0:
            current_count = fetch_total_row_count(db)
            if current_count >= MAX_TARGET_ROWS:
                print(f"[cap] Table already has {current_count} rows (MAX_TARGET_ROWS={MAX_TARGET_ROWS}).")
                state.update({
                    "last_run_at": datetime.now(timezone.utc).isoformat(),
                    "last_status": "target-reached",
                    "cooldown_until": None,
                })
                save_state(state)
                return 0

        scraper = make_scraper_session()
        end_page = start_page + MAX_PAGES - 1
        print(
            f"[crawl] pages={start_page}-{end_page} anchor={total_anchor} min_lid={last_min_lid} "
            f"max_scenes={MAX_SCENES_PER_RUN} auto_resume={AUTO_RESUME} "
            f"verify_imb={VERIFY_IMB} dry_run={DRY_RUN}"
        )

        seen_page_heads: set[str] = set()
        fetched_pages: set[int] = set()
        backtracked_from: set[int] = set()

        total_attempted = 0
        total_saved = 0
        page = start_page
        next_page = start_page
        consecutive_blocks = 0
        pages_completed_since_cap_check = 0
        status_label = "ok"
        cooldown_until: str | None = None
        exit_code = 0

        while page <= end_page:
            if time.monotonic() - started_at >= MAX_RUNTIME_SEC:
                print(f"[stop] Soft runtime limit reached ({MAX_RUNTIME_SEC}s); saving progress.")
                next_page = page
                status_label = "runtime-cap"
                break

            remaining = MAX_SCENES_PER_RUN - total_attempted
            if remaining <= 0:
                next_page = page
                print(f"[stop] Reached MAX_SCENES_PER_RUN={MAX_SCENES_PER_RUN}.")
                break

            if MAX_TARGET_ROWS > 0 and pages_completed_since_cap_check >= 10:
                pages_completed_since_cap_check = 0
                current_count = fetch_total_row_count(db)
                if current_count >= MAX_TARGET_ROWS:
                    print(f"[cap] Table reached {current_count} rows (MAX_TARGET_ROWS={MAX_TARGET_ROWS}).")
                    next_page = page
                    status_label = "target-reached"
                    break

            listing_url = build_page_url(page, total_anchor)
            status, final_url, html_text = fetch_html(scraper, listing_url)
            if looks_blocked(status, html_text) or status == 429:
                print(f"[blocked] HTTP {status} on page {page} ({final_url}). Snippet: {clean_text(html_text[:250])}")
                next_page = page
                cooldown_until = (datetime.now(timezone.utc) + timedelta(minutes=COOLDOWN_MINUTES)).isoformat()
                status_label = f"blocked-listing-{status}"
                break
            if status != 200:
                print(f"[error] HTTP {status} on page {page} ({final_url})")
                next_page = page
                status_label = f"http-{status}"
                break

            candidates = parse_listing_candidates(html_text, final_url)
            print(f"[page {page}] found {len(candidates)} scene link(s)")
            if not candidates:
                print("[stop] No scene links matched; reached end of listing or HTML changed.")
                next_page = page
                status_label = "empty-page"
                break

            page_lids: list[int] = []
            for cand in candidates:
                lid = cand.get("list_id")
                if lid is not None:
                    try:
                        page_lids.append(int(lid))
                    except (TypeError, ValueError):
                        pass

            if (
                page_lids
                and last_min_lid is not None
                and max(page_lids) < int(last_min_lid) - 1
                and page >= 2
                and page not in backtracked_from
                and (page - 1) not in fetched_pages
            ):
                print(
                    f"[drift] page={page} max_list_id={max(page_lids)} < {int(last_min_lid) - 1}; "
                    f"checking page {page - 1} once for shifted rows."
                )
                backtracked_from.add(page)
                page -= 1
                sleep_jitter(PAGE_DELAY_SEC)
                continue

            head_id = str(candidates[0]["scene_id"]).strip()
            if head_id in seen_page_heads:
                print(f"[stop] Page {page} repeated head scene_id={head_id}; stopping.")
                next_page = page
                status_label = "repeat-head"
                break
            seen_page_heads.add(head_id)
            fetched_pages.add(page)

            if page_lids:
                page_min = min(page_lids)
                last_min_lid = page_min if last_min_lid is None else min(int(last_min_lid), page_min)

            existing_ids = fetch_existing_ids_for_page(db, [c["scene_id"] for c in candidates])
            unseen_candidates = [c for c in candidates if c["scene_id"] not in existing_ids]
            page_candidates = unseen_candidates[:remaining]

            if not page_candidates:
                print(f"[page {page}] all {len(candidates)} scenes already in Aiven; advancing.")
                next_page = page + 1
                page += 1
                pages_completed_since_cap_check += 1
                if page <= end_page:
                    sleep_jitter(PAGE_DELAY_SEC)
                continue

            page_rows: list[dict[str, Any]] = []
            aborted = False
            fatal_hit = False
            page_incomplete = len(page_candidates) < len(unseen_candidates)

            for idx, cand in enumerate(page_candidates, start=1):
                if time.monotonic() - started_at >= MAX_RUNTIME_SEC:
                    print(f"[stop] Soft runtime limit mid-page {page}; saving partial page.")
                    aborted = True
                    page_incomplete = True
                    status_label = "runtime-cap"
                    break

                try:
                    row, debug = fetch_scene_detail(scraper, cand)
                    consecutive_blocks = 0
                    page_rows.append(row)
                    has_imb = "yes" if debug.get("verified_imb") else "no"
                    has_syn = "yes" if row.get("synopsis") else "no"
                    print(
                        f"[p{page} {idx}/{len(page_candidates)}] {row['scene_id']} | "
                        f"lid={row['list_id']} | {row['release_date']} | "
                        f"imb={has_imb} syn={has_syn} | {row['title']}"
                    )
                except FATAL_EXCEPTIONS as err:
                    print(f"[fatal] Code error on {cand['data18_url']}: {type(err).__name__}: {err}")
                    status_label = f"fatal-{type(err).__name__}"
                    aborted = True
                    fatal_hit = True
                    page_incomplete = True
                    exit_code = 1
                    break
                except Exception as err:
                    msg = str(err)
                    print(f"[warn] Skipping {cand['data18_url']}: {msg}")
                    if "blocked/challenged" in msg.lower() or "http 429" in msg.lower():
                        consecutive_blocks += 1
                        if consecutive_blocks >= 3:
                            print(f"[blocked] {consecutive_blocks} consecutive blocks; cooling down {COOLDOWN_MINUTES}m.")
                            cooldown_until = (
                                datetime.now(timezone.utc) + timedelta(minutes=COOLDOWN_MINUTES)
                            ).isoformat()
                            status_label = "blocked-detail"
                            aborted = True
                            page_incomplete = True
                            break
                if idx < len(page_candidates):
                    sleep_jitter(DETAIL_DELAY_SEC)

            total_attempted += len(page_rows)
            if page_rows:
                total_saved += upsert_scenes(db, page_rows)
            elif not aborted and unseen_candidates:
                print(f"[stop] Page {page} saved 0/{len(page_candidates)} unseen scenes; holding page {page}.")
                next_page = page
                status_label = "page-failed"
                exit_code = 1
                break

            next_page = page if (page_incomplete or fatal_hit) else page + 1
            state.update({
                "next_page": next_page,
                "total_anchor": total_anchor,
                "last_min_list_id": last_min_lid,
                "cooldown_until": cooldown_until,
                "total_crawled": int(state.get("total_crawled", 0)) + (0 if DRY_RUN else len(page_rows)),
                "last_run_at": datetime.now(timezone.utc).isoformat(),
                "last_status": status_label,
            })
            save_state(state)

            if aborted:
                break

            page += 1
            pages_completed_since_cap_check += 1
            if page <= end_page:
                sleep_jitter(PAGE_DELAY_SEC)

        state.update({
            "next_page": next_page,
            "total_anchor": total_anchor,
            "last_min_list_id": last_min_lid,
            "cooldown_until": cooldown_until,
            "last_run_at": datetime.now(timezone.utc).isoformat(),
            "last_status": status_label,
        })
        save_state(state)

        print(
            f"[done] {'Would upsert' if DRY_RUN else 'Upserted'} {total_saved} scene(s) | "
            f"status={status_label} | next_start_page={next_page} | min_lid={last_min_lid}"
        )
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
