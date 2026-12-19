import gzip
import json
import os
import random
import re
import sys
import time
import zlib
from pathlib import Path
from typing import Any

from sync_scenes import (
    DRY_RUN,
    REQUEST_TIMEOUT,
    SUPABASE_URL,
    VERIFY_IMB,
    fetch_scene_detail,
    make_scraper_session,
    make_supabase_session,
    upsert_scenes,
)

QUEUE_FILE = Path(os.environ.get("QUEUE_FILE", "data/scene_queue.jsonl"))
SHARD_INDEX = int(os.environ.get("SHARD_INDEX", "0"))
SHARD_COUNT = max(1, int(os.environ.get("SHARD_COUNT", "1")))
DONE_FILE = Path(os.environ.get("DONE_FILE", f"data/enriched_shard_{SHARD_INDEX}.done"))
SKIP_FILE = Path(os.environ.get("SKIP_FILE", f"data/skipped_shard_{SHARD_INDEX}.skip"))
OUTPUT_JSONL = os.environ.get("OUTPUT_JSONL", "").strip()
SKIP_SUPABASE_WRITE = os.environ.get("SKIP_SUPABASE_WRITE", "false").strip().lower() in {"1", "true", "yes"}
CHECK_SUPABASE = os.environ.get("CHECK_SUPABASE", "true").strip().lower() in {"1", "true", "yes"}
BATCH_SIZE = max(1, min(100, int(os.environ.get("BATCH_SIZE", "50"))))
MAX_SCENES_PER_RUN = max(0, int(os.environ.get("MAX_SCENES_PER_RUN", "0")))  # 0 = unlimited
DETAIL_DELAY_SEC = float(os.environ.get("DETAIL_DELAY_SEC", "1.6"))
MAX_RUNTIME_SEC = max(60, int(os.environ.get("MAX_RUNTIME_SEC", "18000")))
MAX_TARGET_ROWS = int(os.environ.get("MAX_TARGET_ROWS", "50000"))  # 0 = unlimited

FATAL_EXCEPTIONS = (NameError, TypeError, AttributeError, KeyError, ImportError)


def sleep_jitter(base_sec: float) -> None:
    if base_sec <= 0:
        return
    time.sleep(random.uniform(base_sec * 0.75, base_sec * 1.45))


def load_id_file(path: Path) -> set[str]:
    if not path.exists():
        return set()
    return {
        line.strip()
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    }


def append_id_file(path: Path, ids: list[str]) -> None:
    if DRY_RUN or not ids:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as fh:
        for sid in ids:
            fh.write(f"{sid}\n")
        fh.flush()


def belongs_to_shard(item: dict[str, Any], shard_index: int, shard_count: int) -> bool:
    if shard_count <= 1:
        return True
    lid = item.get("list_id")
    if lid is not None:
        try:
            return (int(lid) % shard_count) == shard_index
        except (TypeError, ValueError):
            pass
    sid = str(item.get("scene_id", "")).strip()
    if sid.isdigit():
        return (int(sid) % shard_count) == shard_index
    return (zlib.crc32(sid.encode("utf-8")) % shard_count) == shard_index


def load_shard_queue(queue_path: Path, skip_ids: set[str]) -> list[dict[str, Any]]:
    if not queue_path.exists():
        raise FileNotFoundError(f"Queue file not found: {queue_path}")

    open_fn = gzip.open if queue_path.suffix == ".gz" else open
    seen: set[str] = set()
    items: list[dict[str, Any]] = []
    malformed = 0

    with open_fn(queue_path, "rt", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
            except json.JSONDecodeError:
                malformed += 1
                continue
            sid = str(obj.get("scene_id") or "").strip()
            url = str(obj.get("data18_url") or "").strip()
            if not sid or not url:
                malformed += 1
                continue
            if sid in seen or sid in skip_ids:
                continue
            if not belongs_to_shard(obj, SHARD_INDEX, SHARD_COUNT):
                continue
            seen.add(sid)
            items.append({"scene_id": sid, "list_id": obj.get("list_id"), "data18_url": url})

    # Work newest-to-oldest so recent releases land in Supabase first
    items.sort(key=lambda x: int(x["list_id"]) if str(x.get("list_id") or "").isdigit() else -1, reverse=True)
    if malformed:
        print(f"[warn] Skipped {malformed} malformed line(s) in {queue_path}")
    return items


def fetch_existing_ids(sb, scene_ids: list[str]) -> set[str]:
    if not scene_ids:
        return set()
    formatted = ",".join(sid if re.fullmatch(r"\d+", sid) else f'"{sid}"' for sid in scene_ids)
    url = f"{SUPABASE_URL}/rest/v1/scenes?select=scene_id&scene_id=in.({formatted})"
    res = sb.get(url, timeout=REQUEST_TIMEOUT)
    res.raise_for_status()
    return {str(r["scene_id"]).strip() for r in res.json() if r.get("scene_id") is not None}


def fetch_total_row_count(sb) -> int:
    url = f"{SUPABASE_URL}/rest/v1/scenes?select=scene_id&limit=1"
    res = sb.get(url, headers={"Prefer": "count=exact"}, timeout=REQUEST_TIMEOUT)
    res.raise_for_status()
    content_range = res.headers.get("content-range", "")
    if "/" in content_range:
        total_part = content_range.rsplit("/", 1)[-1].strip()
        if total_part.isdigit():
            return int(total_part)
    return 0


def flush_batch(
    sb,
    batch_rows: list[dict[str, Any]],
    supabase_active: bool,
    output_path: Path | None,
) -> int:
    if not batch_rows:
        return 0
    saved = 0
    # Write Supabase first so a transient DB error doesn't duplicate OUTPUT_JSONL or mark DONE
    if supabase_active and sb is not None:
        saved = upsert_scenes(sb, batch_rows)
    if not DRY_RUN and output_path is not None:
        output_path.parent.mkdir(parents=True, exist_ok=True)
        with output_path.open("a", encoding="utf-8") as fh:
            for row in batch_rows:
                fh.write(json.dumps(row, ensure_ascii=False) + "\n")
            fh.flush()
    append_id_file(DONE_FILE, [str(r["scene_id"]).strip() for r in batch_rows])
    return saved if (supabase_active and sb is not None) else len(batch_rows)


def main() -> int:
    if not (0 <= SHARD_INDEX < SHARD_COUNT):
        print(f"[error] SHARD_INDEX={SHARD_INDEX} must be between 0 and {SHARD_COUNT - 1}.")
        return 1
    if OUTPUT_JSONL and Path(OUTPUT_JSONL).suffix == ".gz":
        print("[error] Use a plain .jsonl path for OUTPUT_JSONL while running; gzip after completion.")
        return 1

    started_at = time.monotonic()
    done_ids = load_id_file(DONE_FILE)
    skip_ids = load_id_file(SKIP_FILE)
    pending = load_shard_queue(QUEUE_FILE, done_ids | skip_ids)
    output_path = Path(OUTPUT_JSONL) if OUTPUT_JSONL else None

    sb = None if SKIP_SUPABASE_WRITE else make_supabase_session()
    supabase_active = sb is not None

    print(
        f"[enrich] shard={SHARD_INDEX}/{SHARD_COUNT} pending={len(pending)} "
        f"done={len(done_ids)} skipped={len(skip_ids)} verify_imb={VERIFY_IMB} "
        f"supabase={supabase_active} output={OUTPUT_JSONL or 'none'} dry_run={DRY_RUN}"
    )
    if not pending:
        print("[done] Nothing left in this shard.")
        return 0

    if supabase_active and MAX_TARGET_ROWS > 0:
        current_count = fetch_total_row_count(sb)
        if current_count >= MAX_TARGET_ROWS:
            if output_path is not None:
                print(f"[cap] Supabase at {current_count} rows; switching to JSONL-only archive mode.")
                supabase_active = False
            else:
                print(f"[cap] Supabase already has {current_count} rows (MAX_TARGET_ROWS={MAX_TARGET_ROWS}).")
                return 0

    scraper = make_scraper_session()
    total_saved = 0
    total_scraped = 0
    consecutive_blocks = 0
    batch_rows: list[dict[str, Any]] = []
    batch_num = 0

    for offset in range(0, len(pending), BATCH_SIZE):
        if time.monotonic() - started_at >= MAX_RUNTIME_SEC:
            print(f"[stop] Soft runtime limit reached ({MAX_RUNTIME_SEC}s).")
            break
        if MAX_SCENES_PER_RUN and total_scraped >= MAX_SCENES_PER_RUN:
            print(f"[stop] Reached MAX_SCENES_PER_RUN={MAX_SCENES_PER_RUN}.")
            break

        batch_num += 1
        chunk = pending[offset : offset + BATCH_SIZE]

        if supabase_active and MAX_TARGET_ROWS > 0 and batch_num % 10 == 0:
            current_count = fetch_total_row_count(sb)
            if current_count >= MAX_TARGET_ROWS:
                if output_path is not None:
                    print(f"[cap] Supabase reached {current_count} rows; continuing JSONL-only.")
                    supabase_active = False
                else:
                    print(f"[cap] Supabase reached {current_count} rows (MAX_TARGET_ROWS={MAX_TARGET_ROWS}).")
                    break

        if supabase_active and CHECK_SUPABASE:
            existing = fetch_existing_ids(sb, [c["scene_id"] for c in chunk])
            if existing:
                append_id_file(DONE_FILE, sorted(existing))
                chunk = [c for c in chunk if c["scene_id"] not in existing]
            if not chunk:
                continue

        for idx, cand in enumerate(chunk, start=1):
            if time.monotonic() - started_at >= MAX_RUNTIME_SEC:
                print(f"[stop] Soft runtime limit mid-batch; flushing {len(batch_rows)} row(s).")
                total_saved += flush_batch(sb, batch_rows, supabase_active, output_path)
                batch_rows.clear()
                print(f"[done] saved={total_saved} scraped={total_scraped}")
                return 0
            if MAX_SCENES_PER_RUN and total_scraped >= MAX_SCENES_PER_RUN:
                print(f"[stop] Reached MAX_SCENES_PER_RUN={MAX_SCENES_PER_RUN}; flushing.")
                total_saved += flush_batch(sb, batch_rows, supabase_active, output_path)
                batch_rows.clear()
                print(f"[done] saved={total_saved} scraped={total_scraped}")
                return 0

            try:
                row, debug = fetch_scene_detail(scraper, cand)
                consecutive_blocks = 0
                batch_rows.append(row)
                total_scraped += 1
                has_syn = "yes" if row.get("synopsis") else "no"
                has_imb = "yes" if debug.get("verified_imb") else "no"
                print(
                    f"[s{SHARD_INDEX} b{batch_num} {idx}/{len(chunk)}] {row['scene_id']} | "
                    f"lid={row['list_id']} | {row['release_date']} | imb={has_imb} syn={has_syn} | {row['title']}"
                )
            except FATAL_EXCEPTIONS as err:
                print(f"[fatal] Code error on {cand['data18_url']}: {type(err).__name__}: {err}")
                if batch_rows:
                    total_saved += flush_batch(sb, batch_rows, supabase_active, output_path)
                    batch_rows.clear()
                return 1
            except Exception as err:
                msg = str(err)
                low = msg.lower()
                print(f"[warn] Skipping {cand['data18_url']}: {msg}")
                if "404" in low or "not found" in low:
                    append_id_file(SKIP_FILE, [cand["scene_id"]])
                if "blocked/challenged" in low or "http 429" in low:
                    consecutive_blocks += 1
                    if consecutive_blocks >= 3:
                        print(f"[blocked] {consecutive_blocks} consecutive blocks; flushing and aborting.")
                        if batch_rows:
                            total_saved += flush_batch(sb, batch_rows, supabase_active, output_path)
                            batch_rows.clear()
                        return 1

            if idx < len(chunk):
                sleep_jitter(DETAIL_DELAY_SEC)

        if batch_rows:
            total_saved += flush_batch(sb, batch_rows, supabase_active, output_path)
            batch_rows.clear()

    print(f"[done] shard={SHARD_INDEX}/{SHARD_COUNT} saved={total_saved} scraped={total_scraped}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
