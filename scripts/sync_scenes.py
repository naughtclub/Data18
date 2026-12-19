import json
import os
import re
import sys
import time
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urljoin, urlparse

import requests
from bs4 import BeautifulSoup

# ─── Config (all overridable via GitHub Actions env / secrets) ───
SUPABASE_URL = os.environ["SUPABASE_URL"].strip().rstrip("/")
SUPABASE_SECRET_KEY = os.environ["SUPABASE_SECRET_KEY"].strip()

AGE_GATE_URL = "https://www.data18.com/sys/captcha"
FALLBACK_LOAD_URL = "https://www.data18.com/sys/load/pages/1/1/0/index/null/1/0"
LISTING_URL = os.environ.get("LISTING_URL", "https://www.data18.com/scenes").strip()
# Supports placeholders like {page} if your target uses a custom paging URL;
# otherwise appends ?page=<n> for page >= 2.
LISTING_PAGE_TEMPLATE = os.environ.get("LISTING_PAGE_TEMPLATE", "").strip()
SCENE_URL_REGEX = re.compile(
    os.environ.get(
        "SCENE_URL_REGEX",
        r"/(?:scenes?|content)/(\d+)(?:[-_/][^/?#]*)?/?$",
    ),
    re.IGNORECASE,
)

MAX_PAGES = max(1, int(os.environ.get("MAX_PAGES", "3")))
MAX_SCENES_PER_RUN = max(1, int(os.environ.get("MAX_SCENES_PER_RUN", "30")))
BATCH_SIZE = max(1, int(os.environ.get("BATCH_SIZE", "100")))
PAGE_DELAY_SEC = float(os.environ.get("PAGE_DELAY_SEC", "2.0"))
DETAIL_DELAY_SEC = float(os.environ.get("DETAIL_DELAY_SEC", "1.5"))
DRY_RUN = os.environ.get("DRY_RUN", "false").strip().lower() in {"1", "true", "yes"}
INSPECT_ONLY = os.environ.get("INSPECT_ONLY", "false").strip().lower() in {"1", "true", "yes"}

REQUEST_TIMEOUT = (10, 25)  # (connect_timeout, read_timeout)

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

BAD_SUBPATH_WORDS = ("/gallery", "/images", "/reviews", "/comments", "/forum", "/cast", "/edit")
BAD_IMG_WORDS = ("logo", "favicon", "avatar", "placeholder", "banner", "sprite", "1x1")
# Removed bare "captcha" so unlocked pages referencing /sys/captcha don't false-positive.
BOT_MARKERS = (
    "just a moment",
    "cf-browser-verification",
    "attention required",
    "access denied",
    "adults only! (+18)",
)

DATE_FORMATS = (
    "%Y-%m-%d",
    "%B %d, %Y",
    "%b %d, %Y",
    "%d %B %Y",
    "%d %b %Y",
    "%m/%d/%Y",
)

LABEL_FIELD_MAP = {
    "studio": "studio",
    "company": "studio",
    "production": "studio",
    "site": "site",
    "website": "site",
    "webserie": "webserie",
    "webseries": "webserie",
    "serie": "webserie",
    "series": "webserie",
    "network": "network",
    "media group": "media_group",
    "group": "media_group",
    "release date": "release_date",
    "released": "release_date",
    "date": "release_date",
    "cast": "cast_names",
    "starring": "cast_names",
    "performers": "cast_names",
    "models": "cast_names",
    "pornstars": "cast_names",
}


def make_supabase_session() -> requests.Session:
    """Dedicated non-browser session for Supabase (avoids 401 on sb_secret_ keys)."""
    session = requests.Session()
    headers = {
        "apikey": SUPABASE_SECRET_KEY,
        "Content-Type": "application/json",
        "User-Agent": "stream18-sync/1.0",
    }
    if not SUPABASE_SECRET_KEY.startswith("sb_"):
        headers["Authorization"] = f"Bearer {SUPABASE_SECRET_KEY}"
    session.headers.update(headers)
    return session


def make_scraper_session() -> requests.Session:
    """Separate browser-like session strictly for scraping Data18 pages."""
    session = requests.Session()
    session.headers.update({
        "User-Agent": (
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/131.0.0.0 Safari/537.36"
        ),
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
        "Referer": "https://www.data18.com/",
    })
    return session


def get_watermark(sb: requests.Session) -> tuple[int, set[str]]:
    """Fetch highest list_id and up to 1,000 existing scene_ids from public.scenes."""
    url = (
        f"{SUPABASE_URL}/rest/v1/scenes"
        "?select=scene_id,list_id&order=list_id.desc.nullslast&limit=1000"
    )
    res = sb.get(url, timeout=REQUEST_TIMEOUT)
    res.raise_for_status()
    rows = res.json()

    max_list_id = 0
    seen_ids: set[str] = set()
    for row in rows:
        sid = row.get("scene_id")
        if sid is not None:
            seen_ids.add(str(sid).strip())
        lid = row.get("list_id")
        if lid is not None:
            try:
                max_list_id = max(max_list_id, int(lid))
            except (TypeError, ValueError):
                pass
    return max_list_id, seen_ids


def build_listing_url(page: int) -> str:
    if LISTING_PAGE_TEMPLATE:
        return LISTING_PAGE_TEMPLATE.format(page=page)
    if page <= 1:
        return LISTING_URL
    sep = "&" if "?" in LISTING_URL else "?"
    return f"{LISTING_URL}{sep}page={page}"


def is_age_gate(status: int, html_text: str) -> bool:
    if status != 403:
        return False
    low = html_text[:4000].lower()
    return "adults only" in low or "/sys/captcha" in low


def pass_age_gate(scraper: requests.Session) -> requests.Response:
    print(f"[gate] Visiting {AGE_GATE_URL}")
    res = scraper.get(AGE_GATE_URL, timeout=REQUEST_TIMEOUT, allow_redirects=True)
    print(
        f"[gate] HTTP {res.status_code} final_url={res.url} "
        f"bytes={len(res.text)} cookies={sorted(scraper.cookies.get_dict().keys())}"
    )
    return res


def fetch_html(scraper: requests.Session, url: str) -> tuple[int, str, str]:
    """Fetch HTML, automatically clearing Data18's /sys/captcha gate once if hit."""
    gate_attempted = False
    last_res = None
    for attempt in range(1, 5):
        res = scraper.get(url, timeout=REQUEST_TIMEOUT, allow_redirects=True)
        last_res = res
        if is_age_gate(res.status_code, res.text) and not gate_attempted:
            gate_attempted = True
            pass_age_gate(scraper)
            time.sleep(0.5)
            continue
        if res.status_code in {429, 502, 503, 504} and attempt < 4:
            wait = attempt * 3
            print(f"[warn] HTTP {res.status_code} on {url}; retrying in {wait}s...")
            time.sleep(wait)
            continue
        return res.status_code, res.url, res.text
    return last_res.status_code, last_res.url, last_res.text


def looks_blocked(status: int, html_text: str) -> bool:
    if status in {403, 429, 503}:
        return True
    sample = html_text[:3000].lower()
    return any(marker in sample for marker in BOT_MARKERS)


def clean_text(val: Any) -> str:
    if not val:
        return ""
    return re.sub(r"\s+", " ", str(val)).strip()


def clean_title(raw: str) -> str:
    title = clean_text(raw)
    title = re.sub(r"\s*[-|–—]\s*data18(?:\.com)?\s*$", "", title, flags=re.IGNORECASE)
    return title.strip()


def parse_date(raw: Any) -> str | None:
    text = clean_text(raw)
    if not text:
        return None
    iso_match = re.search(r"\b(\d{4}-\d{2}-\d{2})\b", text)
    if iso_match:
        return iso_match.group(1)
    text_clean = re.sub(r"(\d+)(st|nd|rd|th)\b", r"\1", text, flags=re.IGNORECASE)
    for fmt in DATE_FORMATS:
        try:
            return datetime.strptime(text_clean, fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    return None


def dedupe_strings(values: list[str]) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for v in values:
        item = clean_text(v)
        if not item:
            continue
        key = item.lower()
        if key not in seen:
            seen.add(key)
            out.append(item)
    return out


def is_usable_image_url(url: str) -> bool:
    if not url or url.startswith("data:"):
        return False
    low = url.lower()
    if any(w in low for w in BAD_IMG_WORDS):
        return False
    return url.startswith(("http://", "https://"))


def extract_list_id_near(tag: Any) -> int | None:
    """Best-effort extraction of Data18's #<list_id> label within the same scene card."""
    cur = tag
    for _ in range(5):
        if cur is None or getattr(cur, "name", None) in {"body", "html", "[document]"}:
            break
        text = clean_text(cur.get_text(" ", strip=True))
        if len(text) > 500:
            break
        m = re.search(r"#(\d{4,8})\b", text)
        if m:
            return int(m.group(1))
        cur = cur.parent
    return None


def extract_json_ld_objects(soup: BeautifulSoup) -> list[dict[str, Any]]:
    objs: list[dict[str, Any]] = []
    for tag in soup.find_all("script", attrs={"type": re.compile(r"ld\+json", re.I)}):
        raw = (tag.string or tag.get_text() or "").strip()
        if not raw:
            continue
        try:
            data = json.loads(raw)
        except json.JSONDecodeError:
            continue
        stack = data if isinstance(data, list) else [data]
        while stack:
            item = stack.pop(0)
            if not isinstance(item, dict):
                continue
            graph = item.get("@graph")
            if isinstance(graph, list):
                stack.extend(graph)
                continue
            objs.append(item)
    return objs


def parse_listing_candidates(html_text: str, base_url: str) -> list[dict[str, Any]]:
    """Extract ordered, unique scene links + card list_id/title/poster from a listing page."""
    soup = BeautifulSoup(html_text, "html.parser")
    seen_ids: set[str] = set()
    candidates: list[dict[str, Any]] = []

    for a in soup.find_all("a", href=True):
        href = a["href"].strip()
        if not href or href.startswith(("#", "javascript:", "mailto:")):
            continue
        abs_url = urljoin(base_url, href)
        parsed = urlparse(abs_url)
        if "data18.com" not in parsed.netloc.lower():
            continue
        path_low = parsed.path.lower()
        if any(bad in path_low for bad in BAD_SUBPATH_WORDS):
            continue

        match = SCENE_URL_REGEX.search(parsed.path)
        if not match:
            continue
        scene_id = match.group(1)
        if scene_id in seen_ids:
            continue

        seen_ids.add(scene_id)
        img = a.find("img")
        fallback_img = ""
        if img:
            src = (img.get("data-src") or img.get("src") or "").strip()
            if src:
                full_img = urljoin(base_url, src)
                if is_usable_image_url(full_img):
                    fallback_img = full_img

        fallback_title = clean_title(a.get("title") or (img.get("alt") if img else "") or a.get_text(" ", strip=True))
        candidates.append({
            "scene_id": scene_id,
            "list_id": extract_list_id_near(a),
            "data18_url": abs_url.split("#")[0].split("?")[0],
            "fallback_title": fallback_title or None,
            "fallback_poster": fallback_img or None,
        })

    return candidates


def parse_labeled_metadata(soup: BeautifulSoup) -> dict[str, Any]:
    """Generic label:value scanner for table rows, dl/dt/dd, and bold inline labels."""
    found: dict[str, Any] = {}

    def record(label_raw: str, container: Any) -> None:
        label = clean_text(label_raw).rstrip(":").lower()
        field = LABEL_FIELD_MAP.get(label)
        if not field or not container:
            return
        if field == "cast_names":
            links = [a.get_text(" ", strip=True) for a in container.find_all("a")]
            if links:
                found[field] = dedupe_strings(links)
            else:
                text = clean_text(container.get_text(" ", strip=True))
                text = re.sub(rf"^{re.escape(label_raw)}\s*", "", text, flags=re.IGNORECASE)
                parts = [p.strip() for p in re.split(r",|/", text) if p.strip()]
                if parts:
                    found[field] = dedupe_strings(parts)
            return

        if field in found and found[field]:
            return
        if field == "release_date":
            d = parse_date(container.get_text(" ", strip=True))
            if d:
                found[field] = d
            return
        link = container.find("a")
        val = clean_text(link.get_text(" ", strip=True) if link else container.get_text(" ", strip=True))
        val = re.sub(rf"^{re.escape(label_raw)}\s*", "", val, flags=re.IGNORECASE).strip(" :|-")
        if val:
            found[field] = val

    for tr in soup.find_all("tr"):
        cells = tr.find_all(["th", "td"])
        if len(cells) >= 2:
            record(cells[0].get_text(" ", strip=True), cells[1])

    for dt in soup.find_all("dt"):
        dd = dt.find_next_sibling("dd")
        if dd:
            record(dt.get_text(" ", strip=True), dd)

    for tag in soup.find_all(["b", "strong"]):
        lbl = clean_text(tag.get_text(" ", strip=True))
        if lbl.endswith(":") and tag.parent:
            parent_text = clean_text(tag.parent.get_text(" ", strip=True))
            if len(parent_text) <= 500:
                record(lbl, tag.parent)

    return found


def fetch_scene_detail(
    scraper: requests.Session,
    candidate: dict[str, Any],
    include_samples: bool = False,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Fetch and parse one scene page into public.scenes fields + debug info."""
    url = candidate["data18_url"]
    scene_id = candidate["scene_id"]
    status, final_url, html_text = fetch_html(scraper, url)

    if looks_blocked(status, html_text):
        raise RuntimeError(
            f"Blocked/challenged on scene page (HTTP {status}): {final_url}\n"
            f"Snippet: {clean_text(html_text[:250])}"
        )
    if status != 200:
        raise RuntimeError(f"Unexpected HTTP {status} on scene page: {final_url}")

    soup = BeautifulSoup(html_text, "html.parser")
    ld_objs = extract_json_ld_objects(soup)
    labeled = parse_labeled_metadata(soup)

    title = ""
    release_date = None
    images: list[str] = []
    cast_names: list[str] = []
    studio = labeled.get("studio")
    site = labeled.get("site")
    webserie = labeled.get("webserie")
    network = labeled.get("network")
    media_group = labeled.get("media_group")

    # 1. JSON-LD (preferred when present)
    for obj in ld_objs:
        t = obj.get("@type")
        types = t if isinstance(t, list) else [t]
        type_str = " ".join(str(x) for x in types if x).lower()
        if not any(k in type_str for k in ("video", "movie", "creativework")):
            continue
        if not title and obj.get("name"):
            title = clean_title(obj["name"])
        if not release_date and obj.get("datePublished"):
            release_date = parse_date(obj["datePublished"])
        for img_key in ("image", "thumbnailUrl"):
            val = obj.get(img_key)
            if isinstance(val, str):
                images.append(urljoin(final_url, val))
            elif isinstance(val, list):
                for entry in val:
                    if isinstance(entry, str):
                        images.append(urljoin(final_url, entry))
                    elif isinstance(entry, dict) and entry.get("url"):
                        images.append(urljoin(final_url, str(entry["url"])))
            elif isinstance(val, dict) and val.get("url"):
                images.append(urljoin(final_url, str(val["url"])))
        actors = obj.get("actor")
        if actors:
            items = actors if isinstance(actors, list) else [actors]
            for actor in items:
                if isinstance(actor, dict) and actor.get("name"):
                    cast_names.append(str(actor["name"]))
                elif isinstance(actor, str):
                    cast_names.append(actor)
        if not studio:
            prod = obj.get("productionCompany") or obj.get("publisher")
            if isinstance(prod, dict) and prod.get("name"):
                studio = clean_text(prod["name"])

    # 2. OpenGraph / HTML heading fallbacks
    def meta_content(attr: str, val: str) -> str:
        el = soup.find("meta", attrs={attr: val})
        return clean_text(el.get("content")) if el and el.get("content") else ""

    if not title:
        h1 = soup.find("h1")
        title = (
            clean_title(h1.get_text(" ", strip=True) if h1 else "")
            or clean_title(meta_content("property", "og:title"))
            or clean_title(soup.title.get_text(" ", strip=True) if soup.title else "")
            or clean_title(candidate.get("fallback_title") or "")
        )

    if not release_date:
        release_date = (
            labeled.get("release_date")
            or parse_date(meta_content("property", "article:published_time"))
            or parse_date(meta_content("itemprop", "datePublished"))
        )

    og_img = meta_content("property", "og:image")
    if og_img:
        images.append(urljoin(final_url, og_img))
    if candidate.get("fallback_poster"):
        images.append(candidate["fallback_poster"])

    # Also inspect raw <img> tags on the page so dt18.com posters are collected in inspect mode
    page_dt18_imgs: list[str] = []
    for img in soup.find_all("img"):
        src = (img.get("data-src") or img.get("src") or "").strip()
        if not src:
            continue
        full_img = urljoin(final_url, src)
        if is_usable_image_url(full_img) and "dt18.com" in urlparse(full_img).netloc.lower():
            page_dt18_imgs.append(full_img)
    page_dt18_imgs = dedupe_strings(page_dt18_imgs)

    images = [u for u in dedupe_strings(images) if is_usable_image_url(u)]
    dt18_imgs = [u for u in images if "dt18.com" in urlparse(u).netloc.lower()]
    chosen_imgs = dt18_imgs or page_dt18_imgs or images
    poster_url = chosen_imgs[0] if chosen_imgs else None
    hd_poster_url = chosen_imgs[1] if len(chosen_imgs) > 1 else poster_url

    # 3. Cast / org link fallbacks
    if not cast_names and labeled.get("cast_names"):
        cast_names = labeled["cast_names"]
    if not cast_names:
        for a in soup.find_all("a", href=True):
            href = a["href"].lower()
            if any(p in href for p in ("/name/", "/pornstars/", "/models/", "/performers/")):
                name = clean_text(a.get_text(" ", strip=True))
                if 2 <= len(name) <= 50:
                    cast_names.append(name)
    cast_names = dedupe_strings(cast_names)

    org_samples: list[dict[str, str]] = []
    for a in soup.find_all("a", href=True):
        href = a["href"]
        href_low = href.lower()
        txt = clean_text(a.get_text(" ", strip=True))
        if not txt or len(txt) > 80:
            continue
        if not studio and "/studios/" in href_low:
            studio = txt
        elif not site and "/sites/" in href_low:
            site = txt
        elif not webserie and ("/webseries/" in href_low or "/series/" in href_low):
            webserie = txt
        elif not network and "/networks/" in href_low:
            network = txt
        if include_samples and any(
            k in href_low
            for k in ("/studio", "/site", "/webserie", "/series", "/network", "/group", "/name/", "/pornstar")
        ):
            if len(org_samples) < 20:
                org_samples.append({"text": txt, "href": href})

    row = {
        "scene_id": scene_id,
        "list_id": candidate.get("list_id"),
        "title": title or None,
        "release_date": release_date,
        "poster_url": poster_url,
        "hd_poster_url": hd_poster_url,
        "data18_url": final_url.split("#")[0].split("?")[0],
        "cast_names": cast_names,
        "studio": studio or None,
        "webserie": webserie or None,
        "site": site or None,
        "network": network or None,
        "media_group": media_group or None,
    }
    debug: dict[str, Any] = {
        "http_status": status,
        "page_title": clean_text(soup.title.get_text(" ", strip=True) if soup.title else ""),
        "json_ld_count": len(ld_objs),
        "labeled_keys": sorted(labeled.keys()),
        "image_candidates": len(images),
    }
    if include_samples:
        debug["sample_dt18_imgs"] = page_dt18_imgs[:8]
        debug["sample_org_and_cast_links"] = org_samples
        debug["body_text_sample"] = clean_text(soup.body.get_text(" ", strip=True) if soup.body else "")[:1200]
    return row, debug


def build_search_text(row: dict[str, Any]) -> str:
    cast_str = " ".join(str(c).strip() for c in (row.get("cast_names") or []) if c and str(c).strip())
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
    row = {col: raw.get(col) for col in SCENE_COLUMNS}
    row["scene_id"] = str(raw["scene_id"]).strip()
    row["list_id"] = int(raw["list_id"]) if raw.get("list_id") is not None else None
    row["cast_names"] = [str(c).strip() for c in (raw.get("cast_names") or []) if c and str(c).strip()]
    row["search_text"] = build_search_text(row)
    row["ingested_at"] = now_iso
    return row


def upsert_scenes(sb: requests.Session, rows: list[dict[str, Any]]) -> int:
    if not rows:
        return 0

    now_iso = datetime.now(timezone.utc).isoformat()
    deduped: dict[str, dict[str, Any]] = {}
    for raw in rows:
        if not raw.get("scene_id") or not raw.get("title"):
            print(f"[skip] Incomplete scene missing scene_id/title: {raw.get('scene_id')} {raw.get('data18_url')}")
            continue
        norm = normalize_row(raw, now_iso)
        deduped[norm["scene_id"]] = norm

    items = list(deduped.values())
    if not items:
        return 0

    if DRY_RUN:
        print(f"[DRY_RUN] Would upsert {len(items)} scene(s). Sample:\n{json.dumps(items[0], indent=2)}")
        return len(items)

    url = f"{SUPABASE_URL}/rest/v1/scenes?on_conflict=scene_id"
    headers = {"Prefer": "resolution=merge-duplicates,return=minimal"}

    for i in range(0, len(items), BATCH_SIZE):
        chunk = items[i : i + BATCH_SIZE]
        for attempt in range(1, 4):
            res = sb.post(url, headers=headers, json=chunk, timeout=REQUEST_TIMEOUT)
            if res.status_code in {429, 500, 502, 503, 504} and attempt < 3:
                wait = attempt * 3
                print(f"[warn] Supabase HTTP {res.status_code}; retrying in {wait}s...")
                time.sleep(wait)
                continue
            res.raise_for_status()
            break
        print(f"[upsert] Sent batch {i // BATCH_SIZE + 1} ({len(chunk)} row(s))")

    return len(items)


def _inspect_listing_source(scraper: requests.Session, url: str) -> tuple[str, BeautifulSoup, list[dict[str, Any]]]:
    status, final_url, html_text = fetch_html(scraper, url)
    soup = BeautifulSoup(html_text, "html.parser")
    page_title = clean_text(soup.title.get_text(" ", strip=True) if soup.title else "")
    print(f"[inspect] {url} -> HTTP {status} final_url={final_url} title={page_title!r} bytes={len(html_text)}")
    if looks_blocked(status, html_text):
        print(f"[inspect:blocked] Snippet: {clean_text(html_text[:400])}")
        return final_url, soup, []
    candidates = parse_listing_candidates(html_text, final_url)
    print(f"[inspect] Matched {len(candidates)} candidate scene link(s) on {final_url}")
    return final_url, soup, candidates


def run_inspect(scraper: requests.Session) -> int:
    # 1. Fetch LISTING_URL (auto-passes /sys/captcha on 403)
    final_url, soup, candidates = _inspect_listing_source(scraper, build_listing_url(1))

    # 2. If /scenes didn't yield matches, also inspect the homepage and /sys/load/pages endpoint
    if not candidates:
        sample_links = [
            a["href"] for a in soup.find_all("a", href=True)
            if not a["href"].startswith(("#", "javascript:"))
        ][:30]
        print(f"[inspect] Sample hrefs on {final_url}: {json.dumps(sample_links, indent=2)}")

        for alt_url in ("https://www.data18.com/", FALLBACK_LOAD_URL):
            if alt_url.rstrip("/") == final_url.rstrip("/"):
                continue
            final_url, soup, candidates = _inspect_listing_source(scraper, alt_url)
            if candidates:
                break

    if not candidates:
        body_snippet = clean_text(soup.body.get_text(" ", strip=True) if soup.body else "")
        print(f"[inspect:body_snippet] {body_snippet[:1000]}")
        return 1

    print("[inspect:top_candidates]")
    for c in candidates[:5]:
        print(f"  - scene_id={c['scene_id']} list_id={c['list_id']} url={c['data18_url']} title={c['fallback_title']!r}")

    # Print HTML around the first candidate so we can confirm exact card markup & selectors
    first_href_part = urlparse(candidates[0]["data18_url"]).path
    first_a = soup.find("a", href=lambda h: h and first_href_part in h)
    if first_a:
        card = first_a.parent
        for _ in range(2):
            if card and card.parent and card.parent.name not in {"body", "html"} and len(str(card.parent)) < 2500:
                card = card.parent
        print(f"[inspect:first_card_html]\n{str(card)[:1500]}")

    # Print pagination clues
    page_links = []
    for a in soup.find_all("a", href=True):
        href = a["href"]
        txt = clean_text(a.get_text(" ", strip=True))
        if re.search(r"(page|next|/sys/load/pages)", f"{href} {txt}", re.I):
            page_links.append({"text": txt[:40], "href": href})
    if page_links:
        print(f"[inspect:pagination_links] {json.dumps(page_links[:12], indent=2)}")

    # 3. Inspect 1 full scene detail page
    row, debug = fetch_scene_detail(scraper, candidates[0], include_samples=True)
    print(f"[inspect:detail_debug] {json.dumps(debug, indent=2)}")
    print(f"[inspect:detail_parsed] {json.dumps(row, indent=2)}")
    return 0


def main() -> int:
    sb = make_supabase_session()
    scraper = make_scraper_session()

    if INSPECT_ONLY:
        return run_inspect(scraper)

    max_list_id, known_ids = get_watermark(sb)
    print(
        f"[start] max_list_id={max_list_id} known_ids={len(known_ids)} "
        f"max_pages={MAX_PAGES} max_scenes={MAX_SCENES_PER_RUN} dry_run={DRY_RUN}"
    )

    new_candidates: list[dict[str, Any]] = []
    for page in range(1, MAX_PAGES + 1):
        listing_url = build_listing_url(page)
        status, final_url, html_text = fetch_html(scraper, listing_url)
        if looks_blocked(status, html_text):
            print(
                f"[blocked] HTTP {status} on {final_url}. "
                f"Snippet: {clean_text(html_text[:300])}"
            )
            return 1
        if status != 200:
            print(f"[error] HTTP {status} on {final_url}")
            return 1

        candidates = parse_listing_candidates(html_text, final_url)
        print(f"[page {page}] found {len(candidates)} scene link(s) at {final_url}")
        if not candidates:
            print("[stop] No scene links matched; run with INSPECT_ONLY=true to check hrefs.")
            break

        extracted_lids = [c["list_id"] for c in candidates if c.get("list_id") is not None]
        reliable_list_ids = len(extracted_lids) == len(set(extracted_lids)) and len(extracted_lids) > 0

        unseen_on_page = 0
        for c in candidates:
            if c["scene_id"] in known_ids:
                continue
            if reliable_list_ids and max_list_id and c.get("list_id") and c["list_id"] <= max_list_id:
                continue
            known_ids.add(c["scene_id"])
            new_candidates.append(c)
            unseen_on_page += 1
            if len(new_candidates) >= MAX_SCENES_PER_RUN:
                break

        if unseen_on_page == 0:
            print(f"[stop] All scenes on page {page} are already in Supabase; caught up.")
            break
        if len(new_candidates) >= MAX_SCENES_PER_RUN:
            print(f"[stop] Reached MAX_SCENES_PER_RUN={MAX_SCENES_PER_RUN}.")
            break
        if page < MAX_PAGES and PAGE_DELAY_SEC > 0:
            time.sleep(PAGE_DELAY_SEC)

    if not new_candidates:
        print("[done] No new scenes found.")
        return 0

    parsed_rows: list[dict[str, Any]] = []
    total_new = len(new_candidates)
    for idx, cand in enumerate(new_candidates):
        try:
            row, _ = fetch_scene_detail(scraper, cand)
            # Keep the real #<list_id> when extracted; otherwise assign monotonically above max_list_id.
            if row.get("list_id") is None:
                row["list_id"] = max_list_id + (total_new - idx)
            parsed_rows.append(row)
            print(f"[detail {idx + 1}/{total_new}] {row['scene_id']} | list_id={row['list_id']} | {row['release_date']} | {row['title']}")
        except Exception as err:
            print(f"[warn] Skipping {cand['data18_url']}: {err}")
        if idx + 1 < total_new and DETAIL_DELAY_SEC > 0:
            time.sleep(DETAIL_DELAY_SEC)

    total = upsert_scenes(sb, parsed_rows)
    print(f"[done] {'Would upsert' if DRY_RUN else 'Upserted'} {total} new scene(s).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
