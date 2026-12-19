import gzip
import json
import os
import random
import re
import sys
import time
import xml.etree.ElementTree as ET
from collections import deque
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urljoin

from sync_scenes import (
    clean_text,
    fetch_html,
    looks_blocked,
    make_scraper_session,
    parse_listing_candidates,
)

QUEUE_FILE = Path(os.environ.get("QUEUE_FILE", "data/scene_queue.jsonl"))
STATE_FILE = Path(os.environ.get("HARVEST_STATE_FILE", "data/harvest_state.json"))
SEED_URLS_FILE = os.environ.get("SEED_URLS_FILE", "").strip()
LISTING_URL_TEMPLATE = os.environ.get("LISTING_URL_TEMPLATE", "").strip()
DEFAULT_TOTAL_ANCHOR = int(os.environ.get("TOTAL_ANCHOR", "520729"))
OVERRIDE_START_PAGE = os.environ.get("START_PAGE", "").strip()
MAX_PAGES = max(1, int(os.environ.get("MAX_PAGES", "500")))
PAGE_DELAY_SEC = float(os.environ.get("PAGE_DELAY_SEC", "1.2"))
MAX_RUNTIME_SEC = max(60, int(os.environ.get("MAX_RUNTIME_SEC", "14400")))
COOLDOWN_MINUTES = max(15, int(os.environ.get("COOLDOWN_MINUTES", "120")))
MAX_SEED_URLS = max(1, int(os.environ.get("MAX_SEED_URLS", "5000")))

SCENE_URL_RE = re.compile(
    r"^https?://(?:www\.)?data18\.com/scenes/(\d+)(?:-[^/?#]+)?/?$",
    re.IGNORECASE,
)


def sleep_jitter(base_sec: float) -> None:
    if base_sec <= 0:
        return
    time.sleep(random.uniform(base_sec * 0.75, base_sec * 1.45))


def load_state() -> dict[str, Any]:
    if STATE_FILE.exists():
        try:
            data = json.loads(STATE_FILE.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                return data
        except (OSError, json.JSONDecodeError) as err:
            print(f"[warn] Could not read {STATE_FILE}: {err}; using defaults.")
    return {
        "next_page": 1,
        "total_anchor": DEFAULT_TOTAL_ANCHOR,
        "last_min_list_id": None,
        "done_seeds": [],
        "total_queued": 0,
        "cooldown_until": None,
        "last_run_at": None,
        "last_status": "init",
    }


def save_state(state: dict[str, Any]) -> None:
    STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    STATE_FILE.write_text(json.dumps(state, indent=2) + "\n", encoding="utf-8")


def load_existing_ids(queue_path: Path) -> set[str]:
    if not queue_path.exists():
        return set()
    seen: set[str] = set()
    open_fn = gzip.open if queue_path.suffix == ".gz" else open
    with open_fn(queue_path, "rt", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
                sid = obj.get("scene_id")
                if sid is not None:
                    seen.add(str(sid).strip())
            except json.JSONDecodeError:
                continue
    return seen


def append_queue_rows(fh, rows: list[dict[str, Any]]) -> None:
    for cand in rows:
        entry = {
            "scene_id": str(cand["scene_id"]).strip(),
            "list_id": cand.get("list_id"),
            "data18_url": cand["data18_url"],
        }
        fh.write(json.dumps(entry, separators=(",", ":")) + "\n")
    fh.flush()


def parse_sitemap_xml(xml_text: str, base_url: str) -> tuple[list[str], list[dict[str, Any]]]:
    """Return (child_sitemap_urls, scene_candidates) from an XML sitemap."""
    child_sitemaps: list[str] = []
    candidates: list[dict[str, Any]] = []
    try:
        root = ET.fromstring(xml_text)
    except ET.ParseError as err:
        print(f"[warn] XML parse failed for {base_url}: {err}")
        return child_sitemaps, candidates

    root_tag = root.tag.rsplit("}", 1)[-1].lower()
    for elem in root.iter():
        if elem.tag.rsplit("}", 1)[-1].lower() != "loc" or not elem.text:
            continue
        loc = urljoin(base_url, elem.text.strip())
        if root_tag == "sitemapindex":
            child_sitemaps.append(loc)
        else:
            m = SCENE_URL_RE.match(loc)
            if m:
                candidates.append(
                    {"scene_id": m.group(1), "list_id": None, "data18_url": loc}
                )
    return child_sitemaps, candidates


def harvest_seed_urls(scraper, seen_ids: set[str], state: dict[str, Any], started_at: float) -> int:
    seed_path = Path(SEED_URLS_FILE)
    if not seed_path.exists():
        print(f"[error] SEED_URLS_FILE not found: {seed_path}")
        return 1

    done_seeds: set[str] = set(state.get("done_seeds", []))
    raw_seeds = [
        line.strip()
        for line in seed_path.read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]
    queue = deque(u for u in raw_seeds if u not in done_seeds)
    queued_set = set(queue)
    processed = 0
    total_added = 0
    status_label = "ok"
    cooldown_until: str | None = None

    QUEUE_FILE.parent.mkdir(parents=True, exist_ok=True)
    with QUEUE_FILE.open("a", encoding="utf-8") as out_fh:
        while queue and processed < MAX_SEED_URLS:
            if time.monotonic() - started_at >= MAX_RUNTIME_SEC:
                print(f"[stop] Soft runtime limit reached ({MAX_RUNTIME_SEC}s).")
                status_label = "runtime-cap"
                break

            target_url = queue.popleft()
            processed += 1
            status, final_url, body = fetch_html(scraper, target_url)
            if looks_blocked(status, body) or status == 429:
                print(f"[blocked] HTTP {status} at {final_url}. Snippet: {clean_text(body[:250])}")
                cooldown_until = (datetime.now(timezone.utc) + timedelta(minutes=COOLDOWN_MINUTES)).isoformat()
                status_label = f"blocked-{status}"
                break
            if status != 200:
                print(f"[warn] HTTP {status} at {final_url}; skipping.")
                done_seeds.add(target_url)
                continue

            stripped = body.lstrip()
            if (
                final_url.lower().endswith(".xml")
                or stripped.startswith("<?xml")
                or stripped.startswith("<urlset")
                or stripped.startswith("<sitemapindex")
            ):
                child_maps, candidates = parse_sitemap_xml(body, final_url)
                for child_url in child_maps:
                    if child_url not in done_seeds and child_url not in queued_set:
                        queue.append(child_url)
                        queued_set.add(child_url)
            else:
                candidates = parse_listing_candidates(body, final_url)

            new_rows: list[dict[str, Any]] = []
            for cand in candidates:
                sid = str(cand["scene_id"]).strip()
                if sid not in seen_ids:
                    seen_ids.add(sid)
                    new_rows.append(cand)

            if new_rows:
                append_queue_rows(out_fh, new_rows)
                total_added += len(new_rows)

            done_seeds.add(target_url)
            print(
                f"[seed {processed}] +{len(new_rows)} new / {len(candidates)} matched | "
                f"total_unique={len(seen_ids)} | {final_url}"
            )
            state.update(
                {
                    "done_seeds": sorted(done_seeds),
                    "total_queued": len(seen_ids),
                    "cooldown_until": cooldown_until,
                    "last_run_at": datetime.now(timezone.utc).isoformat(),
                    "last_status": status_label,
                }
            )
            save_state(state)

            if queue and processed < MAX_SEED_URLS:
                sleep_jitter(PAGE_DELAY_SEC)

    print(f"[done] Added {total_added} scene URL(s) | unique={len(seen_ids)} | status={status_label}")
    return 1 if status_label.startswith("blocked") else 0


def harvest_template_pages(scraper, seen_ids: set[str], state: dict[str, Any], started_at: float) -> int:
    start_page = (
        max(1, int(OVERRIDE_START_PAGE))
        if OVERRIDE_START_PAGE
        else max(1, int(state.get("next_page", 1)))
    )
    total_anchor = int(state.get("total_anchor") or DEFAULT_TOTAL_ANCHOR)
    last_min_lid = state.get("last_min_list_id")
    end_page = start_page + MAX_PAGES - 1

    print(
        f"[harvest] pages={start_page}-{end_page} anchor={total_anchor} "
        f"existing_unique={len(seen_ids)} queue={QUEUE_FILE}"
    )

    seen_page_heads: set[str] = set()
    total_added = 0
    next_page = start_page
    status_label = "ok"
    cooldown_until: str | None = None

    QUEUE_FILE.parent.mkdir(parents=True, exist_ok=True)
    with QUEUE_FILE.open("a", encoding="utf-8") as out_fh:
        for page in range(start_page, end_page + 1):
            if time.monotonic() - started_at >= MAX_RUNTIME_SEC:
                print(f"[stop] Soft runtime limit reached ({MAX_RUNTIME_SEC}s).")
                next_page = page
                status_label = "runtime-cap"
                break

            listing_url = LISTING_URL_TEMPLATE.format(page=page, total=total_anchor)
            status, final_url, body = fetch_html(scraper, listing_url)
            if looks_blocked(status, body) or status == 429:
                print(f"[blocked] HTTP {status} on page {page} ({final_url}). Snippet: {clean_text(body[:250])}")
                next_page = page
                cooldown_until = (datetime.now(timezone.utc) + timedelta(minutes=COOLDOWN_MINUTES)).isoformat()
                status_label = f"blocked-{status}"
                break
            if status != 200:
                print(f"[error] HTTP {status} on page {page} ({final_url})")
                next_page = page
                status_label = f"http-{status}"
                break

            candidates = parse_listing_candidates(body, final_url)
            if not candidates:
                print(f"[stop] Page {page} matched 0 scenes; reached end or HTML changed.")
                next_page = page
                status_label = "empty-page"
                break

            head_id = str(candidates[0]["scene_id"]).strip()
            if head_id in seen_page_heads:
                print(f"[stop] Page {page} repeated head scene_id={head_id}; stopping.")
                next_page = page
                status_label = "repeat-head"
                break
            seen_page_heads.add(head_id)

            page_lids: list[int] = []
            for cand in candidates:
                lid = cand.get("list_id")
                if lid is not None:
                    try:
                        page_lids.append(int(lid))
                    except (TypeError, ValueError):
                        pass

            if page_lids:
                page_max = max(page_lids)
                page_min = min(page_lids)
                if last_min_lid is not None and page_max < int(last_min_lid) - 1:
                    print(
                        f"[drift-warn] page={page} max_list_id={page_max} dropped below "
                        f"last_min_list_id={last_min_lid} (possible deletion gap; step back 1-2 pages if needed)"
                    )
                last_min_lid = page_min if last_min_lid is None else min(int(last_min_lid), page_min)

            new_rows: list[dict[str, Any]] = []
            for cand in candidates:
                sid = str(cand["scene_id"]).strip()
                if sid not in seen_ids:
                    seen_ids.add(sid)
                    new_rows.append(cand)

            if new_rows:
                append_queue_rows(out_fh, new_rows)
                total_added += len(new_rows)

            next_page = page + 1
            print(
                f"[p{page}] +{len(new_rows)} new / {len(candidates)} links | "
                f"total_unique={len(seen_ids)} | min_lid={last_min_lid}"
            )
            state.update(
                {
                    "next_page": next_page,
                    "total_anchor": total_anchor,
                    "last_min_list_id": last_min_lid,
                    "total_queued": len(seen_ids),
                    "cooldown_until": cooldown_until,
                    "last_run_at": datetime.now(timezone.utc).isoformat(),
                    "last_status": status_label,
                }
            )
            save_state(state)

            if page < end_page:
                sleep_jitter(PAGE_DELAY_SEC)

    state.update(
        {
            "next_page": next_page,
            "total_anchor": total_anchor,
            "last_min_list_id": last_min_lid,
            "total_queued": len(seen_ids),
            "cooldown_until": cooldown_until,
            "last_run_at": datetime.now(timezone.utc).isoformat(),
            "last_status": status_label,
        }
    )
    save_state(state)
    print(f"[done] Added {total_added} | unique={len(seen_ids)} | next_page={next_page} | status={status_label}")
    return 1 if status_label.startswith(("blocked", "http-")) else 0


def main() -> int:
    if QUEUE_FILE.suffix == ".gz":
        print("[error] Use a plain .jsonl path for QUEUE_FILE while harvesting; compress after Stage 1 finishes.")
        return 1
    if not SEED_URLS_FILE and not LISTING_URL_TEMPLATE:
        print("[error] Set either SEED_URLS_FILE (allowed listing/sitemap URLs) or LISTING_URL_TEMPLATE (with {page}).")
        return 1

    started_at = time.monotonic()
    state = load_state()
    cooldown_raw = state.get("cooldown_until")
    if cooldown_raw:
        try:
            cooldown_dt = datetime.fromisoformat(cooldown_raw)
            if datetime.now(timezone.utc) < cooldown_dt:
                print(f"[cooldown] Skipping until {cooldown_dt.isoformat()}")
                return 0
        except ValueError:
            pass

    seen_ids = load_existing_ids(QUEUE_FILE)
    scraper = make_scraper_session()

    if SEED_URLS_FILE:
        return harvest_seed_urls(scraper, seen_ids, state, started_at)
    return harvest_template_pages(scraper, seen_ids, state, started_at)


if __name__ == "__main__":
    sys.exit(main())
