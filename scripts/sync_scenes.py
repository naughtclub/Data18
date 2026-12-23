import html
import json
import os
import re
import sys
import time
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urljoin, urlparse

import psycopg
import requests
from bs4 import BeautifulSoup

# ─── Config (all overridable via GitHub Actions env / secrets) ───
AIVEN_URI = (os.environ.get("AIVEN_URI") or os.environ.get("DATABASE_URL") or "").strip()
CDN_PREFIX = "https://cdn.dt18.com/media/scenes/"

AGE_GATE_URL = "https://www.data18.com/sys/captcha"
FALLBACK_LOAD_URL = "https://www.data18.com/sys/load/pages/1/1/0/index/null/1/0"
LISTING_URL = os.environ.get("LISTING_URL", "https://www.data18.com/scenes").strip()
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
DETAIL_DELAY_SEC = float(os.environ.get("DETAIL_DELAY_SEC", "1.0"))
DRY_RUN = os.environ.get("DRY_RUN", "false").strip().lower() in {"1", "true", "yes"}
INSPECT_ONLY = os.environ.get("INSPECT_ONLY", "false").strip().lower() in {"1", "true", "yes"}
INSPECT_SCENE_URL = os.environ.get("INSPECT_SCENE_URL", "").strip()
VERIFY_IMB = os.environ.get("VERIFY_IMB", "false").strip().lower() in {"1", "true", "yes"}
FETCH_AJAX_IMB = os.environ.get("FETCH_AJAX_IMB", "true").strip().lower() in {"1", "true", "yes"}
MAX_IMB_CHECKS = max(1, int(os.environ.get("MAX_IMB_CHECKS", "4")))
IMB_URL_RE = re.compile(r"(?:https?:)?//imb\.dt18\.com/[^\s\"'<>\\;,)]+", re.IGNORECASE)
SYNOPSIS_MAX_LEN = max(100, int(os.environ.get("SYNOPSIS_MAX_LEN", "400")))
MIN_META_DURATION_MIN = max(1, int(os.environ.get("MIN_META_DURATION_MIN", "5")))

REQUEST_TIMEOUT = (10, 25)  # (connect_timeout, read_timeout)
IMG_VERIFY_TIMEOUT = (8, 12)

SCENE_COLUMNS = (
    "scene_id",
    "list_id",
    "title",
    "release_date",
    "duration_min",
    "poster_url",
    "hd_poster_url",
    "cast_names",
    "studio",
    "webserie",
    "site",
    "network",
    "media_group",
    "synopsis",
    "search_text",
    "ingested_at",
)

UPSERT_SQL = f"""
INSERT INTO public.scenes ({", ".join(SCENE_COLUMNS)})
VALUES ({", ".join(["%s"] * len(SCENE_COLUMNS))})
ON CONFLICT (scene_id) DO UPDATE SET
    list_id       = EXCLUDED.list_id,
    title         = EXCLUDED.title,
    release_date  = COALESCE(EXCLUDED.release_date, public.scenes.release_date),
    duration_min  = COALESCE(EXCLUDED.duration_min, public.scenes.duration_min),
    poster_url    = COALESCE(EXCLUDED.poster_url, public.scenes.poster_url),
    hd_poster_url = COALESCE(EXCLUDED.hd_poster_url, public.scenes.hd_poster_url),
    cast_names    = EXCLUDED.cast_names,
    studio        = COALESCE(EXCLUDED.studio, public.scenes.studio),
    webserie      = COALESCE(EXCLUDED.webserie, public.scenes.webserie),
    site          = COALESCE(EXCLUDED.site, public.scenes.site),
    network       = COALESCE(EXCLUDED.network, public.scenes.network),
    media_group   = COALESCE(EXCLUDED.media_group, public.scenes.media_group),
    synopsis      = COALESCE(EXCLUDED.synopsis, public.scenes.synopsis),
    search_text   = EXCLUDED.search_text,
    ingested_at   = EXCLUDED.ingested_at
"""

BAD_SUBPATH_WORDS = ("/gallery", "/images", "/reviews", "/comments", "/forum", "/cast", "/edit")
BAD_IMG_WORDS = ("logo", "favicon", "avatar", "placeholder", "banner", "sprite", "1x1", "icon-", "close_")
SKIP_TEXT_PARENTS = {"script", "style", "noscript", "title", "head"}
EMPTY_FIELD_VALUES = {"n/a", "none", "unknown", "-", "--"}
BAD_ORG_VALUE_RE = re.compile(
    r"^\d[\d,]*\s+(?:movies?|scenes?|videos?|episodes?|dvds?|releases?|updates?|photos?|pics?)"
    r"(?:\s*(?:&|and|,)\s*\d[\d,]*\s+(?:movies?|scenes?|videos?|episodes?|dvds?|releases?|updates?|photos?|pics?))*$",
    re.IGNORECASE,
)
BOT_MARKERS = (
    "just a moment",
    "cf-browser-verification",
    "attention required",
    "access denied",
    "adults only! (+18)",
)

DATE_REGEX = re.compile(
    r"\b(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[a-z]*\.?\s+\d{1,2},?\s+\d{4}\b|\b\d{4}-\d{2}-\d{2}\b",
    re.IGNORECASE,
)

DATE_FORMATS = (
    "%Y-%m-%d",
    "%B %d, %Y",
    "%b %d, %Y",
    "%B %d %Y",
    "%b %d %Y",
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
    "web serie": "webserie",
    "web series": "webserie",
    "network": "network",
    "media group": "media_group",
    "group": "media_group",
    "release date": "release_date",
    "released": "release_date",
    "date": "release_date",
    "length": "duration_min",
    "duration": "duration_min",
    "runtime": "duration_min",
    "run time": "duration_min",
    "cast": "cast_names",
    "starring": "cast_names",
    "performers": "cast_names",
    "models": "cast_names",
    "pornstars": "cast_names",
}

INLINE_ORG_KEYS_RX = "|".join(
    sorted(
        (re.escape(k) for k in LABEL_FIELD_MAP if k not in {"date", "length", "duration", "runtime", "run time"}),
        key=len,
        reverse=True,
    )
)
# Require start-of-node or pipe/bullet delimiter so prefixed words like "Trailer duration:" never match
INLINE_LABEL_NODE_RE = re.compile(
    rf"(?:^|[|•·])\s*({INLINE_ORG_KEYS_RX})\s*:\s*",
    re.IGNORECASE,
)
STOP_LABEL_IN_TEXT_RE = re.compile(
    r"\||\b(?:web\s*series?|serie|series|movie|studio|site|network|media\s*group|group|duration|length|run\s*time|release\s*date|cast)\s*:",
    re.IGNORECASE,
)
DURATION_INLINE_RE = re.compile(
    r"(?:^|[|•·])\s*(?:duration|length|run\s*time)\s*:\s*(.*)$",
    re.IGNORECASE,
)
DURATION_CUT_RE = re.compile(
    r"\bmovie\s+segment\s*:|\bmembership\s+site\b|[|*•]",
    re.IGNORECASE,
)
DURATION_BODY_RE = re.compile(
    r"(?:^|[|•·])\s*(?:length|duration|run\s*time)\s*:\s*"
    r"(\d{1,2}:\d{2}(?::\d{2})?"
    r"|(?:(?:\d{1,2}\s*(?:hours?|hrs?|hr|h)\.?\s*,?\s*)?"
    r"(?:\d{1,3}\s*(?:minutes?|mins?|min|m)\.?\s*,?\s*)"
    r"(?:\d{1,2}\s*(?:seconds?|secs?|sec|s)\.?)?)"
    r"|\d{1,2}\s*(?:hours?|hrs?|hr|h)\.?)",
    re.IGNORECASE,
)

PRIMARY_SYNOPSIS_LABELS = {
    "story", "storyline", "scene description", "scene story",
    "synopsis", "description", "plot",
}
FALLBACK_SYNOPSIS_LABELS = {"movie description", "movie synopsis"}
SYNOPSIS_LABELS = PRIMARY_SYNOPSIS_LABELS | FALLBACK_SYNOPSIS_LABELS

SEO_BOILERPLATE_PATTERNS = (
    r"\bhd videos?\s+stream\b",
    r"\bfree trailer,\s*video preview\b",
    r"\bvideo preview and \d+\s+photos?\b",
    r"^hardcore scene by studio\b",
)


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


def make_db_connection() -> psycopg.Connection:
    """Direct single Postgres connection to Aiven."""
    if not AIVEN_URI:
        raise RuntimeError("Missing AIVEN_URI (or DATABASE_URL) environment variable.")
    return psycopg.connect(AIVEN_URI, connect_timeout=15)


def strip_cdn_prefix(val: str | None) -> str | None:
    if isinstance(val, str) and val.startswith(CDN_PREFIX):
        return val[len(CDN_PREFIX):]
    return val


def get_watermark(db: psycopg.Connection) -> tuple[int, set[str]]:
    """Fetch highest list_id and up to 1,000 existing scene_ids from public.scenes."""
    with db.cursor() as cur:
        cur.execute(
            """
            SELECT scene_id, list_id
            FROM public.scenes
            ORDER BY list_id DESC NULLS LAST
            LIMIT 1000
            """
        )
        rows = cur.fetchall()

    max_list_id = 0
    seen_ids: set[str] = set()
    for sid, lid in rows:
        if sid is not None:
            seen_ids.add(str(sid).strip())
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


def clean_org_value(val: str) -> str:
    cleaned = clean_text(val)
    cleaned = re.sub(r"\s*\[Nav\]\s*$", "", cleaned, flags=re.IGNORECASE)
    cleaned = re.sub(
        r"\s*[-–—]\s*\d[\d,]*\s+(?:movies?|scenes?|videos?|episodes?|dvds?|releases?|updates?).*$",
        "",
        cleaned,
        flags=re.IGNORECASE,
    )
    return cleaned.strip(" :|-•·")


def is_clean_org_value(val: str) -> bool:
    cleaned = clean_org_value(val)
    if not cleaned or len(cleaned) > 80:
        return False
    if cleaned.lower() in EMPTY_FIELD_VALUES:
        return False
    if BAD_ORG_VALUE_RE.match(cleaned):
        return False
    return True


def parse_date(raw: Any) -> str | None:
    text = clean_text(raw)
    if not text:
        return None
    m = DATE_REGEX.search(text)
    candidate = m.group(0) if m else text
    iso_match = re.search(r"\b(\d{4}-\d{2}-\d{2})\b", candidate)
    if iso_match:
        return iso_match.group(1)
    candidate = re.sub(r"(\d+)(st|nd|rd|th)\b", r"\1", candidate, flags=re.IGNORECASE)
    candidate = re.sub(r"\b([A-Za-z]{3})\.\s+", r"\1 ", candidate)
    for fmt in DATE_FORMATS:
        try:
            return datetime.strptime(candidate, fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    return None


def parse_duration_minutes(raw: Any) -> int | None:
    text = clean_text(raw)
    if not text:
        return None

    # ISO-8601 duration (e.g. PT1H12M30S, PT49M20S, PT1800S)
    m_iso = re.match(r"^PT(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?$", text, re.IGNORECASE)
    if m_iso and any(m_iso.groups()):
        h = int(m_iso.group(1) or 0)
        m = int(m_iso.group(2) or 0)
        s = int(m_iso.group(3) or 0)
        total_secs = h * 3600 + m * 60 + s
        total = total_secs // 60 + (1 if total_secs % 60 >= 30 else 0)
        return total if 1 <= total <= 600 else None

    # "1 hr, 15 min, 20 sec" / "49 min, 20 sec" / "49m 35s"
    m_text = re.search(
        r"\b(?:(\d{1,2})\s*(?:hours?|hrs?|hr|h)\.?\s*,?\s*)?"
        r"(\d{1,3})\s*(?:minutes?|mins?|min|m)\.?"
        r"(?:\s*,?\s*(\d{1,2})\s*(?:seconds?|secs?|sec|s)\.?)?\b",
        text,
        re.IGNORECASE,
    )
    if m_text:
        h = int(m_text.group(1) or 0)
        m = int(m_text.group(2) or 0)
        s = int(m_text.group(3) or 0)
        total_secs = h * 3600 + m * 60 + s
        total = total_secs // 60 + (1 if total_secs % 60 >= 30 else 0)
        return total if 1 <= total <= 600 else None

    # Hours only (e.g. "2 hours")
    m_h_only = re.search(r"\b(\d{1,2})\s*(?:hours?|hrs?|hr|h)\.?$", text, re.IGNORECASE)
    if m_h_only:
        total = int(m_h_only.group(1)) * 60
        return total if 1 <= total <= 600 else None

    # HH:MM:SS or MM:SS
    m_hms = re.search(r"\b(\d{1,2}):(\d{2})(?::(\d{2}))?\b", text)
    if m_hms:
        if m_hms.group(3) is not None:
            h, m, s = int(m_hms.group(1)), int(m_hms.group(2)), int(m_hms.group(3))
            if m < 60 and s < 60:
                total = h * 60 + m + (1 if s >= 30 else 0)
                return total if 1 <= total <= 600 else None
        else:
            m, s = int(m_hms.group(1)), int(m_hms.group(2))
            if s < 60:
                total = m + (1 if s >= 30 else 0)
                return total if 1 <= total <= 600 else None

    # Raw seconds (e.g. meta video:duration="2960")
    if re.fullmatch(r"\d{2,5}", text):
        secs = int(text)
        total = secs // 60 + (1 if secs % 60 >= 30 else 0)
        return total if 1 <= total <= 600 else None

    return None


def _clean_duration_head(raw: str) -> str:
    return DURATION_CUT_RE.split(clean_text(raw), maxsplit=1)[0].strip()


def extract_duration_from_dom(soup: BeautifulSoup) -> int | None:
    candidates: list[int] = []

    # 1. Text node starting with "Duration:" or "| Duration:" (handles
    #    "Duration: <b>34:49</b> * Membership Site" and "Release date: ... | Duration: <b>31:39</b>")
    for node in soup.find_all(string=DURATION_INLINE_RE):
        if node.parent and node.parent.name in SKIP_TEXT_PARENTS:
            continue
        m = DURATION_INLINE_RE.search(str(node))
        if not m:
            continue
        after_same = _clean_duration_head(m.group(1))
        if after_same:
            dur = parse_duration_minutes(after_same)
            if dur:
                candidates.append(dur)
                continue
        parts: list[str] = []
        for sib in node.next_siblings:
            name = getattr(sib, "name", None)
            if name in {"br", "p", "div", "hr", "tr", "li", "h1", "h2", "h3", "h4"}:
                break
            raw = clean_text(sib.get_text(" ", strip=True) if name else str(sib))
            if not raw:
                continue
            head = _clean_duration_head(raw)
            if head:
                parts.append(head)
            if DURATION_CUT_RE.search(raw):
                break
        if parts:
            dur = parse_duration_minutes(" ".join(parts))
            if dur:
                candidates.append(dur)

    # 2. Full <p> / <li> / <td> / <dd> block, matching start-of-block or "| Duration:"
    for el in soup.find_all(["p", "li", "td", "dd"]):
        txt = clean_text(el.get_text(" ", strip=True))
        if not txt or len(txt) > 400:
            continue
        m = DURATION_BODY_RE.search(txt)
        if m:
            dur = parse_duration_minutes(m.group(1))
            if dur:
                candidates.append(dur)

    if not candidates:
        return None
    full_scenes = [d for d in candidates if d >= MIN_META_DURATION_MIN]
    return full_scenes[0] if full_scenes else candidates[0]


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


def is_scene_media_url(url: str) -> bool:
    if not is_usable_image_url(url):
        return False
    parsed = urlparse(url)
    host = parsed.netloc.lower()
    path = parsed.path.lower()
    if "dt18.com" not in host:
        return False
    if "/images/" in path or "/static/" in path:
        return False
    if host == "imb.dt18.com":
        return bool(re.search(r"\.(?:jpe?g|png|webp)$", path))
    return "/media/" in path and "/scenes/" in path


def thumb_priority(url: str) -> int:
    m = re.search(r"/media/t/(\d+)/", urlparse(url).path.lower())
    return {"3": 0, "4": 1, "5": 2}.get(m.group(1), 9) if m else 9


def verify_image_url(scraper: requests.Session, url: str) -> tuple[bool, int | None, str]:
    headers = {
        "Referer": "https://www.data18.com/",
        "Accept": "image/avif,image/webp,image/apng,image/*,*/*;q=0.8",
        "Sec-Fetch-Dest": "image",
        "Sec-Fetch-Mode": "no-cors",
        "Sec-Fetch-Site": "cross-site",
    }
    try:
        with scraper.get(
            url,
            headers=headers,
            stream=True,
            timeout=IMG_VERIFY_TIMEOUT,
            allow_redirects=True,
        ) as res:
            ctype = (res.headers.get("content-type") or "").split(";", 1)[0].strip().lower()
            ok = res.status_code in {200, 206} and ctype.startswith("image/")
            return ok, res.status_code, ctype
    except requests.RequestException as err:
        return False, None, str(err)[:80]


def resolve_verified_imb(
    scraper: requests.Session,
    imb_candidates: list[str],
) -> tuple[str | None, list[dict[str, Any]]]:
    if not imb_candidates:
        return None, []
    if not VERIFY_IMB:
        return imb_candidates[0], []

    checks: list[dict[str, Any]] = []
    seen: set[str] = set()

    for base_url in imb_candidates:
        if len(checks) >= MAX_IMB_CHECKS:
            break
        if base_url in seen:
            continue
        seen.add(base_url)

        ok, status, ctype = verify_image_url(scraper, base_url)
        checks.append({"url": base_url, "status": status, "content_type": ctype, "ok": ok})
        if ok:
            return base_url, checks

        if (
            status in {403, 404}
            and re.search(r"/0\.jpg(?=\?|$)", base_url, flags=re.IGNORECASE)
            and len(checks) < MAX_IMB_CHECKS
        ):
            alt_url = re.sub(r"/0\.jpg(?=\?|$)", "/1.jpg", base_url, flags=re.IGNORECASE)
            if alt_url not in seen:
                seen.add(alt_url)
                alt_ok, alt_status, alt_ctype = verify_image_url(scraper, alt_url)
                checks.append({
                    "url": alt_url,
                    "status": alt_status,
                    "content_type": alt_ctype,
                    "ok": alt_ok,
                })
                if alt_ok:
                    return alt_url, checks

    return None, checks


def _split_scene_for_ajax(scene_id: str, html_text: str) -> tuple[str, str]:
    m_ajax = re.search(
        r"/sys/media_(?:photos|thumbs|tools)\.php\?[^\"'<>]*\b"
        r"(?:s=(\d+)&(?:amp;)?(?:scene|sc)=(\d+)|(?:scene|sc)=(\d+)&(?:amp;)?s=(\d+))",
        html_text,
        re.IGNORECASE,
    )
    if m_ajax:
        if m_ajax.group(1) and m_ajax.group(2):
            return m_ajax.group(1), m_ajax.group(2)
        if m_ajax.group(3) and m_ajax.group(4):
            return m_ajax.group(4), m_ajax.group(3)
    if len(scene_id) > 6:
        return scene_id[:-6], scene_id[-6:]
    return "0", scene_id


def fetch_ajax_imb_urls(
    scraper: requests.Session,
    scene_id: str,
    html_text: str,
    referer_url: str,
) -> list[str]:
    """Fetch Data18's lazy-loaded Primary Image (pic=1401) or Photoset #1 (pic=1001) for imb.dt18.com."""
    s_prefix, short_id = _split_scene_for_ajax(scene_id, html_text)
    headers = {
        "Referer": referer_url,
        "X-Requested-With": "XMLHttpRequest",
    }
    for pic_id in ("1401", "1001"):
        ajax_url = (
            f"https://www.data18.com/sys/media_photos.php"
            f"?s={s_prefix}&scene={short_id}&animate=1&pic={pic_id}&mscene=&screen=1138"
        )
        try:
            res = scraper.get(ajax_url, headers=headers, timeout=REQUEST_TIMEOUT)
            if res.status_code != 200 or not res.text:
                continue
            found = [
                ("https:" + u if u.startswith("//") else u)
                for u in IMB_URL_RE.findall(res.text.replace(r"\/", "/"))
            ]
            if found:
                return dedupe_strings(found)
        except requests.RequestException:
            return []
    return []


def pick_scene_posters(
    scraper: requests.Session,
    page_imgs: list[str],
    scene_id: str,
    fallback_poster: str | None = None,
) -> tuple[str | None, str | None, dict[str, Any]]:
    media_imgs = [u for u in dedupe_strings(page_imgs) if is_scene_media_url(u)]

    id_keys = [scene_id]
    if len(scene_id) > 6:
        id_keys.append(scene_id[-6:])

    def matches_id(u: str) -> bool:
        path = urlparse(u).path
        return any(re.search(rf"(?<!\d){re.escape(k)}(?!\d)", path) for k in id_keys)

    id_media = [u for u in media_imgs if matches_id(u)]
    pool = id_media or media_imgs

    imb_all = [u for u in media_imgs if urlparse(u).netloc.lower() == "imb.dt18.com"]
    imb_candidates = [u for u in id_media if urlparse(u).netloc.lower() == "imb.dt18.com"]
    cdn_fulls = [
        u for u in pool
        if urlparse(u).netloc.lower() != "imb.dt18.com" and "/media/t/" not in urlparse(u).path.lower()
    ]
    thumbs = [
        u for u in pool
        if urlparse(u).netloc.lower() != "imb.dt18.com" and "/media/t/" in urlparse(u).path.lower()
    ]

    valid_fallback = fallback_poster if fallback_poster and is_scene_media_url(fallback_poster) else None
    if valid_fallback:
        fb_parsed = urlparse(valid_fallback)
        if fb_parsed.netloc.lower() == "imb.dt18.com":
            if matches_id(valid_fallback) and valid_fallback not in imb_candidates:
                imb_candidates.append(valid_fallback)
        elif "/media/t/" in fb_parsed.path.lower():
            if valid_fallback not in thumbs:
                thumbs.append(valid_fallback)
        elif valid_fallback not in cdn_fulls:
            cdn_fulls.append(valid_fallback)

    thumbs.sort(key=thumb_priority)
    verified_imb, imb_checks = resolve_verified_imb(scraper, imb_candidates)

    poster_url = (
        (cdn_fulls[0] if cdn_fulls else None)
        or (thumbs[0] if thumbs else None)
        or verified_imb
    )
    if not poster_url and fallback_poster and is_usable_image_url(fallback_poster):
        poster_url = fallback_poster

    # Only store hd_poster_url when we have a distinct HD image (saves DB space)
    hd_poster_url = verified_imb if (verified_imb and verified_imb != poster_url) else None

    img_debug = {
        "imb_imgs": imb_all[:6],
        "imb_matched": imb_candidates[:6],
        "verified_imb": verified_imb,
        "imb_checks": imb_checks,
    }
    return poster_url, hd_poster_url, img_debug


def truncate_synopsis(text: str, limit: int = SYNOPSIS_MAX_LEN) -> str:
    if len(text) <= limit:
        return text
    clipped = text[:limit].rsplit(" ", 1)[0].rstrip(" ,;:-")
    return clipped or text[:limit]


def normalize_label(raw: str) -> str:
    cleaned = re.sub(r"[^a-z\s]+", " ", raw.lower())
    return re.sub(r"\s+", " ", cleaned).strip()


def clean_synopsis_candidate(raw: Any) -> str | None:
    if not raw:
        return None
    text = html.unescape(str(raw))
    if "<" in text and ">" in text:
        text = BeautifulSoup(text, "html.parser").get_text(" ", strip=True)
        text = html.unescape(text)
    text = clean_text(text)
    text = re.sub(r"^(?:[\s*•·\-–—:]|--)+", "", text).strip()
    text = re.sub(r"\(\s+", "(", text)
    text = re.sub(r"\s+\)", ")", text)
    text = re.sub(r"\s+([.,!?;:])", r"\1", text)
    if len(text) < 40 or len(text) > 4000:
        return None
    low = text.lower()
    if re.match(r"^(?:watch|free porn|stream|find|data18)\b", low) and "data18" in low:
        return None
    if low.startswith("data18"):
        return None
    if any(re.search(pat, low) for pat in SEO_BOILERPLATE_PATTERNS):
        return None
    return truncate_synopsis(text)


def _text_after_label_tag(tag: Any, lbl_raw: str) -> str:
    parts: list[str] = []
    char_count = 0
    for sib in tag.next_siblings:
        name = getattr(sib, "name", None)
        if name in {"p", "div", "hr", "table", "ul", "ol", "h1", "h2", "h3", "h4"}:
            break
        if name == "br":
            if char_count >= 25:
                break
            continue
        if name in {"b", "strong"}:
            sib_txt = clean_text(sib.get_text(" ", strip=True))
            sib_norm = normalize_label(sib_txt)
            if sib_norm in SYNOPSIS_LABELS or (sib_txt.endswith(":") and len(sib_txt) <= 30):
                break
        txt = clean_text(sib.get_text(" ", strip=True) if name else str(sib))
        if txt:
            parts.append(txt)
            char_count += len(txt)

    combined = " ".join(parts)
    if len(combined) >= 40:
        return combined

    if tag.parent:
        parent_txt = clean_text(tag.parent.get_text(" ", strip=True))
        if len(parent_txt) <= 2500:
            pos = parent_txt.lower().find(lbl_raw.lower())
            if pos != -1:
                return parent_txt[pos + len(lbl_raw) :]
    return combined


def extract_synopsis(soup: BeautifulSoup, ld_objs: list[dict[str, Any]]) -> tuple[str | None, str | None]:
    for obj in ld_objs:
        t = obj.get("@type")
        types = t if isinstance(t, list) else [t]
        type_str = " ".join(str(x) for x in types if x).lower()
        if any(k in type_str for k in ("video", "movie", "creativework")):
            cleaned = clean_synopsis_candidate(obj.get("description"))
            if cleaned:
                return cleaned, "json-ld"

    for sel in (
        "[itemprop='description']",
        ".scene-description",
        ".storyline",
        "#description",
        ".description",
        "#story",
        ".story",
    ):
        for el in soup.select(sel):
            cleaned = clean_synopsis_candidate(el.get_text(" ", strip=True))
            if cleaned:
                return cleaned, f"css:{sel}"

    fallback_hit: tuple[str, str] | None = None
    for tag in soup.find_all(["b", "strong", "span", "h2", "h3", "h4"]):
        lbl_raw = clean_text(tag.get_text(" ", strip=True))
        if not lbl_raw or len(lbl_raw) > 45:
            continue
        lbl = normalize_label(lbl_raw)
        if lbl not in SYNOPSIS_LABELS:
            continue
        cleaned = clean_synopsis_candidate(_text_after_label_tag(tag, lbl_raw))
        if not cleaned:
            continue
        if lbl in PRIMARY_SYNOPSIS_LABELS:
            return cleaned, f"label:{lbl}"
        if fallback_hit is None:
            fallback_hit = (cleaned, f"label:{lbl}")

    if fallback_hit:
        return fallback_hit

    for attrs, source in (
        ({"name": "description"}, "meta:description"),
        ({"property": "og:description"}, "meta:og:description"),
    ):
        meta = soup.find("meta", attrs=attrs)
        if meta and meta.get("content"):
            cleaned = clean_synopsis_candidate(meta["content"])
            if cleaned:
                return cleaned, source

    return None, None


def is_performer_profile_href(href: str) -> bool:
    path = urlparse(href).path.lower().rstrip("/")
    return bool(re.match(r"^/(?:name|pornstars|models|performers)/[^/]+$", path))


def is_clean_cast_name(name: str) -> bool:
    cleaned = clean_text(name)
    low = cleaned.lower()
    if len(low) < 2 or len(low) > 50:
        return False
    if re.search(r"\[\d+\]$", low):
        return False
    if low in {"all scenes", "scenes", "movies", "view all", "more", "cast"} or low.startswith("all scenes"):
        return False
    return True


def is_single_segment_path(href: str, prefix: str) -> bool:
    path = urlparse(href).path.lower().rstrip("/")
    return bool(re.match(rf"^/{prefix}/[^/]+$", path))


def parse_card_cast_studio(card: Any, card_text: str) -> tuple[list[str], str | None, str | None, str | None]:
    cast: list[str] = []
    studio: str | None = None
    site: str | None = None
    network: str | None = None

    m_cast = re.search(
        r"\bCast:\s*(.+?)(?=\s+(?:Studio|Site|Series|Webserie|Network|Tags|Length|Date)\s*:|$)",
        card_text,
        re.IGNORECASE,
    )
    if m_cast:
        parts = [p.strip() for p in m_cast.group(1).split(",")]
        cast.extend(p for p in parts if is_clean_cast_name(p))

    for a in card.find_all("a", href=True):
        href = a["href"]
        txt = clean_text(a.get_text(" ", strip=True))
        if is_performer_profile_href(href) and is_clean_cast_name(txt):
            cast.append(txt)
        elif not studio and is_single_segment_path(href, "studios") and is_clean_org_value(txt):
            studio = clean_org_value(txt)
        elif not site and is_single_segment_path(href, "sites") and is_clean_org_value(txt):
            site = clean_org_value(txt)
        elif not network and is_single_segment_path(href, "networks") and is_clean_org_value(txt):
            network = clean_org_value(txt)

    return dedupe_strings(cast), studio, site, network


def extract_list_id_near(tag: Any) -> int | None:
    cur = tag
    for _ in range(5):
        if cur is None or getattr(cur, "name", None) in {"body", "html", "[document]"}:
            break
        el_id = str(cur.get("id") or "")
        m_id = re.match(r"^item(\d+)$", el_id)
        if m_id:
            return int(m_id.group(1))
        text = clean_text(cur.get_text(" ", strip=True))
        if len(text) > 500:
            break
        m = re.search(r"#(\d{4,8})\b", text)
        if m:
            return int(m.group(1))
        cur = cur.parent
    return None


def parse_listing_candidates(html_text: str, base_url: str) -> list[dict[str, Any]]:
    """Parse Data18 <div id='itemNNNNNN'> scene cards first, with generic link fallback."""
    soup = BeautifulSoup(html_text, "html.parser")
    seen_ids: set[str] = set()
    candidates: list[dict[str, Any]] = []

    cards = soup.find_all("div", id=re.compile(r"^item\d+$"))
    if cards:
        for card in cards:
            list_id = int(card["id"][4:])
            best_a = None
            best_score = -1
            best_match = None
            best_url = ""

            for a in card.find_all("a", href=True):
                href = a["href"].strip()
                if not href or href.startswith(("#", "javascript:", "mailto:")):
                    continue
                abs_url = urljoin(base_url, href)
                parsed = urlparse(abs_url)
                if "data18.com" not in parsed.netloc.lower():
                    continue
                if any(bad in parsed.path.lower() for bad in BAD_SUBPATH_WORDS):
                    continue
                match = SCENE_URL_REGEX.search(parsed.path)
                if not match:
                    continue

                score = 0
                if not parsed.fragment:
                    score += 10
                if a.find("img"):
                    score += 5
                t_low = clean_text(a.get("title") or "").lower()
                if t_low and "trailer" not in t_low and "pictures/videostills" not in t_low:
                    score += 2

                if score > best_score:
                    best_score = score
                    best_a = a
                    best_match = match
                    best_url = f"{parsed.scheme}://{parsed.netloc}{parsed.path}"

            if not best_a or not best_match:
                continue

            scene_id = best_match.group(1)
            if scene_id in seen_ids:
                continue
            seen_ids.add(scene_id)

            img = best_a.find("img")
            fallback_img = ""
            if img:
                src = (img.get("data-src") or img.get("src") or "").strip()
                if src:
                    full_img = urljoin(base_url, src)
                    if is_usable_image_url(full_img):
                        fallback_img = full_img

            card_text = clean_text(card.get_text(" ", strip=True))
            raw_title = (
                best_a.get("title")
                or (img.get("alt") if img else "")
                or best_a.get_text(" ", strip=True)
            )
            fallback_title = clean_title(raw_title)
            if fallback_title.lower() in {"play scene trailer", ""}:
                fallback_title = ""

            card_date = parse_date(card_text)
            card_cast, card_studio, card_site, card_network = parse_card_cast_studio(card, card_text)

            candidates.append({
                "scene_id": scene_id,
                "list_id": list_id,
                "release_date": card_date,
                "data18_url": best_url,
                "fallback_title": fallback_title or None,
                "fallback_poster": fallback_img or None,
                "fallback_cast": card_cast,
                "fallback_studio": card_studio,
                "fallback_site": card_site,
                "fallback_network": card_network,
            })
        return candidates

    for a in soup.find_all("a", href=True):
        href = a["href"].strip()
        if not href or href.startswith(("#", "javascript:", "mailto:")):
            continue
        abs_url = urljoin(base_url, href)
        parsed = urlparse(abs_url)
        if "data18.com" not in parsed.netloc.lower():
            continue
        if parsed.fragment in {"trailer"} or parsed.fragment.startswith("image"):
            continue
        if any(bad in parsed.path.lower() for bad in BAD_SUBPATH_WORDS):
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

        candidates.append({
            "scene_id": scene_id,
            "list_id": extract_list_id_near(a),
            "release_date": None,
            "data18_url": f"{parsed.scheme}://{parsed.netloc}{parsed.path}",
            "fallback_title": clean_title(
                a.get("title") or (img.get("alt") if img else "") or a.get_text(" ", strip=True)
            ) or None,
            "fallback_poster": fallback_img or None,
            "fallback_cast": [],
            "fallback_studio": None,
            "fallback_site": None,
            "fallback_network": None,
        })
    return candidates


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


def parse_labeled_metadata(soup: BeautifulSoup) -> dict[str, Any]:
    found: dict[str, Any] = {}

    def record_values(label_raw: str, links: list[Any], raw_text: str) -> None:
        label = clean_text(label_raw).lstrip("|•·-–— ").rstrip(":").strip().lower()
        field = LABEL_FIELD_MAP.get(label)
        if not field:
            return
        if field == "cast_names":
            names = [
                a.get_text(" ", strip=True)
                for a in links
                if is_performer_profile_href(a.get("href") or "")
            ]
            cleaned = [n for n in names if is_clean_cast_name(n)]
            if cleaned:
                existing = list(found.get(field) or [])
                found[field] = dedupe_strings(existing + cleaned)
            return
        if field in found and found[field]:
            return
        if field == "release_date":
            d = parse_date(raw_text)
            if d:
                found[field] = d
            return
        if field == "duration_min":
            dur = parse_duration_minutes(_clean_duration_head(raw_text))
            if dur and dur >= MIN_META_DURATION_MIN:
                found[field] = dur
            return
        val = ""
        for a in links:
            cand = clean_org_value(a.get_text(" ", strip=True))
            if is_clean_org_value(cand):
                val = cand
                break
        if not val:
            raw_cand = re.sub(
                rf"^{re.escape(label_raw)}\s*", "", clean_text(raw_text), flags=re.IGNORECASE
            )
            raw_cand = STOP_LABEL_IN_TEXT_RE.split(raw_cand, maxsplit=1)[0]
            raw_cand = clean_org_value(raw_cand)
            if is_clean_org_value(raw_cand):
                val = raw_cand
        if val:
            found[field] = val

    def collect_siblings(start_node: Any, stop_on_pipe: bool = True) -> tuple[list[Any], list[str]]:
        sib_links: list[Any] = []
        sib_texts: list[str] = []
        for sib in start_node.next_siblings:
            name = getattr(sib, "name", None)
            if name in {"br", "p", "div", "hr", "tr", "li", "h1", "h2", "h3", "h4"}:
                break
            if name in {"b", "strong", "span"}:
                sib_lbl = clean_text(sib.get_text(" ", strip=True)).lstrip("|•· ").strip()
                if (
                    (sib_lbl.endswith(":") and len(sib_lbl) <= 30)
                    or (name in {"b", "strong"} and sib_lbl.rstrip(":").lower() in LABEL_FIELD_MAP)
                ):
                    break
            if name is None:
                raw_txt = str(sib)
                if stop_on_pipe and STOP_LABEL_IN_TEXT_RE.search(raw_txt):
                    head = STOP_LABEL_IN_TEXT_RE.split(raw_txt, maxsplit=1)[0]
                    if clean_text(head):
                        sib_texts.append(clean_text(head))
                    break
                if clean_text(raw_txt):
                    sib_texts.append(clean_text(raw_txt))
                continue
            if name == "a" and sib.get("href"):
                sib_links.append(sib)
            else:
                sib_links.extend(sib.find_all("a", href=True))
            txt = clean_text(sib.get_text(" ", strip=True))
            if txt:
                sib_texts.append(txt)
        return sib_links, sib_texts

    for tr in soup.find_all("tr"):
        cells = tr.find_all(["th", "td"])
        if len(cells) >= 2:
            record_values(
                cells[0].get_text(" ", strip=True),
                cells[1].find_all("a", href=True),
                cells[1].get_text(" ", strip=True),
            )

    for dt in soup.find_all("dt"):
        dd = dt.find_next_sibling("dd")
        if dd:
            record_values(
                dt.get_text(" ", strip=True),
                dd.find_all("a", href=True),
                dd.get_text(" ", strip=True),
            )

    for tag in soup.find_all(["b", "strong", "span"]):
        lbl = clean_text(tag.get_text(" ", strip=True))
        if not lbl or len(lbl) > 35:
            continue
        lbl_norm = lbl.lstrip("|•·-–— ").rstrip(":").strip().lower()
        if tag.name == "span" and not lbl.endswith(":"):
            continue
        if lbl_norm not in LABEL_FIELD_MAP:
            continue
        sib_links, sib_texts = collect_siblings(tag, stop_on_pipe=True)
        record_values(lbl, sib_links, " ".join(sib_texts))

    # Plain-text inline org labels ("| Webserie: <a>Daughter Swap</a>", "| Webserie: <a>Mommy's Boy</a>")
    for node in soup.find_all(string=INLINE_LABEL_NODE_RE):
        if node.parent and node.parent.name in SKIP_TEXT_PARENTS:
            continue
        node_str = str(node)
        matches = list(INLINE_LABEL_NODE_RE.finditer(node_str))
        if not matches:
            continue
        for i, m in enumerate(matches):
            lbl_key = m.group(1).strip()
            seg_end = matches[i + 1].start() if i + 1 < len(matches) else len(node_str)
            tail = re.sub(r"\s*[|•·]\s*$", "", node_str[m.end():seg_end]).strip()
            if tail:
                record_values(lbl_key, [], tail)
            elif i == len(matches) - 1:
                sib_links, sib_texts = collect_siblings(node, stop_on_pipe=True)
                record_values(lbl_key, sib_links, " ".join(sib_texts))

    return found


def fetch_scene_detail(
    scraper: requests.Session,
    candidate: dict[str, Any],
    include_samples: bool = False,
) -> tuple[dict[str, Any], dict[str, Any]]:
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
    release_date = candidate.get("release_date") or labeled.get("release_date")
    duration_min = extract_duration_from_dom(soup) or labeled.get("duration_min")
    duration_source = "dom" if duration_min else None
    ld_images: list[str] = []
    cast_names: list[str] = list(candidate.get("fallback_cast") or [])
    studio = labeled.get("studio") or candidate.get("fallback_studio")
    site = labeled.get("site") or candidate.get("fallback_site")
    webserie = labeled.get("webserie")
    network = labeled.get("network") or candidate.get("fallback_network")
    media_group = labeled.get("media_group")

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
        if not duration_min and obj.get("duration"):
            ld_dur = parse_duration_minutes(obj["duration"])
            if ld_dur and ld_dur >= MIN_META_DURATION_MIN:
                duration_min = ld_dur
                duration_source = "json-ld"
        for img_key in ("image", "thumbnailUrl"):
            val = obj.get(img_key)
            if isinstance(val, str):
                ld_images.append(urljoin(final_url, val))
        actors = obj.get("actor")
        if actors:
            items = actors if isinstance(actors, list) else [actors]
            for actor in items:
                if isinstance(actor, dict) and actor.get("name"):
                    cast_names.append(str(actor["name"]))
                elif isinstance(actor, str):
                    cast_names.append(actor)

    def meta_content(attr: str, val: str) -> str:
        el = soup.find("meta", attrs={attr: val})
        return clean_text(el.get("content")) if el and el.get("content") else ""

    if not title:
        h1 = soup.find("h1")
        title = (
            clean_title(h1.get_text(" ", strip=True) if h1 else "")
            or clean_title(meta_content("property", "og:title"))
            or clean_title(
                re.sub(
                    r"\(\d{4}\)\s*\|.*$",
                    "",
                    soup.title.get_text(" ", strip=True) if soup.title else "",
                )
            )
            or clean_title(candidate.get("fallback_title") or "")
        )

    if not release_date:
        release_date = (
            parse_date(meta_content("property", "article:published_time"))
            or parse_date(meta_content("itemprop", "datePublished"))
        )

    # Check full page text before meta tags so visible Duration wins over trailer meta
    if not duration_min:
        body_text = clean_text(soup.get_text(" ", strip=True))
        m_dur = DURATION_BODY_RE.search(body_text)
        if m_dur:
            body_dur = parse_duration_minutes(m_dur.group(1))
            if body_dur and body_dur >= MIN_META_DURATION_MIN:
                duration_min = body_dur
                duration_source = "body-text"

    if not duration_min:
        meta_dur = (
            parse_duration_minutes(meta_content("property", "video:duration"))
            or parse_duration_minutes(meta_content("itemprop", "duration"))
        )
        # Skip 1–4 min trailer/preview durations in meta tags
        if meta_dur and meta_dur >= MIN_META_DURATION_MIN:
            duration_min = meta_dur
            duration_source = "meta"

    page_imgs: list[str] = list(ld_images)
    og_img = meta_content("property", "og:image")
    if og_img:
        page_imgs.append(urljoin(final_url, og_img))
    for img in soup.find_all("img"):
        for attr in ("data-src", "data-original", "data-full", "src"):
            src = (img.get(attr) or "").strip()
            if src:
                page_imgs.append(urljoin(final_url, src))
    for video in soup.find_all("video"):
        v_poster = (video.get("poster") or "").strip()
        if v_poster:
            page_imgs.append(urljoin(final_url, v_poster))
    for imb_url in IMB_URL_RE.findall(html_text.replace(r"\/", "/")):
        if imb_url.startswith("//"):
            imb_url = "https:" + imb_url
        page_imgs.append(imb_url)

    id_keys = [scene_id, scene_id[-6:]] if len(scene_id) > 6 else [scene_id]
    has_initial_imb = any(
        urlparse(u).netloc.lower() == "imb.dt18.com"
        and any(re.search(rf"(?<!\d){re.escape(k)}(?!\d)", urlparse(u).path) for k in id_keys)
        for u in page_imgs
    )
    ajax_imb_used = False
    if FETCH_AJAX_IMB and not has_initial_imb:
        ajax_imgs = fetch_ajax_imb_urls(scraper, scene_id, html_text, final_url)
        if ajax_imgs:
            page_imgs.extend(ajax_imgs)
            ajax_imb_used = True

    poster_url, hd_poster_url, img_debug = pick_scene_posters(
        scraper,
        page_imgs,
        scene_id,
        candidate.get("fallback_poster"),
    )
    synopsis, synopsis_source = extract_synopsis(soup, ld_objs)

    if labeled.get("cast_names"):
        cast_names.extend(labeled["cast_names"])

    org_samples: list[dict[str, str]] = []
    for a in soup.find_all("a", href=True):
        href = a["href"]
        href_low = href.lower()
        txt = clean_text(a.get_text(" ", strip=True))
        if not txt or len(txt) > 80:
            continue
        if is_performer_profile_href(href) and is_clean_cast_name(txt):
            cast_names.append(txt)
        elif not studio and is_single_segment_path(href, "studios") and is_clean_org_value(txt):
            studio = clean_org_value(txt)
        elif not site and is_single_segment_path(href, "sites") and is_clean_org_value(txt):
            site = clean_org_value(txt)
        elif not webserie and (
            is_single_segment_path(href, "webseries")
            or is_single_segment_path(href, "webserie")
        ):
            if is_clean_org_value(txt):
                webserie = clean_org_value(txt)
        elif not network and is_single_segment_path(href, "networks") and is_clean_org_value(txt):
            network = clean_org_value(txt)

        if include_samples and any(
            k in href_low
            for k in ("/studio", "/site", "/webserie", "/series", "/network", "/group", "/name/", "/pornstar")
        ):
            if len(org_samples) < 20:
                org_samples.append({"text": txt, "href": href})

    cast_names = dedupe_strings([n for n in cast_names if is_clean_cast_name(n)])

    row = {
        "scene_id": scene_id,
        "list_id": candidate.get("list_id"),
        "title": title or None,
        "release_date": release_date,
        "duration_min": duration_min,
        "poster_url": poster_url,
        "hd_poster_url": hd_poster_url,
        "cast_names": cast_names,
        "studio": studio or None,
        "webserie": webserie or None,
        "site": site or None,
        "network": network or None,
        "media_group": media_group or None,
        "synopsis": synopsis,
    }
    debug: dict[str, Any] = {
        "http_status": status,
        "page_title": clean_text(soup.title.get_text(" ", strip=True) if soup.title else ""),
        "duration_min": duration_min,
        "duration_source": duration_source,
        "scene_media_imgs": [u for u in dedupe_strings(page_imgs) if is_scene_media_url(u)][:6],
        "imb_imgs": img_debug["imb_imgs"],
        "imb_matched": img_debug["imb_matched"],
       "verified_imb": img_debug["verified_imb"],
        "ajax_imb_used": ajax_imb_used,
        "imb_checks": img_debug["imb_checks"],
        "synopsis_source": synopsis_source,
        "synopsis_preview": (synopsis or "")[:160],
    }
    if include_samples:
        debug["labeled_metadata"] = labeled
        debug["sample_org_and_cast_links"] = org_samples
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
    row["duration_min"] = int(raw["duration_min"]) if raw.get("duration_min") is not None else None
    row["poster_url"] = strip_cdn_prefix(raw.get("poster_url"))
    row["hd_poster_url"] = strip_cdn_prefix(raw.get("hd_poster_url"))
    row["cast_names"] = [str(c).strip() for c in (raw.get("cast_names") or []) if c and str(c).strip()]
    row["synopsis"] = clean_text(raw.get("synopsis")) or None
    row["search_text"] = build_search_text(row)
    row["ingested_at"] = now_iso
    return row


def upsert_scenes(db: psycopg.Connection, rows: list[dict[str, Any]]) -> int:
    if not rows:
        return 0

    now_iso = datetime.now(timezone.utc).isoformat()
    deduped: dict[str, dict[str, Any]] = {}
    for raw in rows:
        if not raw.get("scene_id") or not raw.get("title") or raw.get("list_id") is None:
            print(
                f"[skip] Incomplete scene missing scene_id/title/list_id: "
                f"{raw.get('scene_id')} {raw.get('title')}"
            )
            continue
        norm = normalize_row(raw, now_iso)
        deduped[norm["scene_id"]] = norm

    items = list(deduped.values())
    if not items:
        return 0

    if DRY_RUN:
        print(f"[DRY_RUN] Would upsert {len(items)} scene(s). Sample:\n{json.dumps(items[0], indent=2)}")
        return len(items)

    with db.cursor() as cur:
        for i in range(0, len(items), BATCH_SIZE):
            chunk = items[i : i + BATCH_SIZE]
            values = [tuple(item[col] for col in SCENE_COLUMNS) for item in chunk]
            cur.executemany(UPSERT_SQL, values)
            db.commit()
            print(f"[upsert] Committed batch {i // BATCH_SIZE + 1} ({len(chunk)} row(s))")

    return len(items)


def _inspect_listing_source(
    scraper: requests.Session,
    url: str,
) -> tuple[str, BeautifulSoup, list[dict[str, Any]]]:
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
    if INSPECT_SCENE_URL:
        m = SCENE_URL_REGEX.search(urlparse(INSPECT_SCENE_URL).path)
        scene_id = m.group(1) if m else "0"
        cand = {"scene_id": scene_id, "list_id": None, "data18_url": INSPECT_SCENE_URL}
        row, debug = fetch_scene_detail(scraper, cand, include_samples=True)
        print(f"[inspect:detail_debug] {json.dumps(debug, indent=2)}")
        print(f"[inspect:detail_parsed] {json.dumps(row, indent=2)}")
        return 0

    final_url, soup, candidates = _inspect_listing_source(scraper, build_listing_url(1))
    if not candidates:
        for alt_url in ("https://www.data18.com/", FALLBACK_LOAD_URL):
            if alt_url.rstrip("/") == final_url.rstrip("/"):
                continue
            final_url, soup, candidates = _inspect_listing_source(scraper, alt_url)
            if candidates:
                break

    if not candidates:
        return 1

    print("[inspect:top_candidates]")
    for c in candidates[:5]:
        print(
            f"  - scene_id={c['scene_id']} list_id={c['list_id']} date={c['release_date']} "
            f"title={c['fallback_title']!r} poster={c['fallback_poster']!r}"
        )

    p2_url = build_listing_url(2)
    _, _, p2_candidates = _inspect_listing_source(scraper, p2_url)
    if p2_candidates:
        same_top = p2_candidates[0]["scene_id"] == candidates[0]["scene_id"]
        print(
            f"[inspect:page2] top_scene_id={p2_candidates[0]['scene_id']} "
            f"list_id={p2_candidates[0]['list_id']} repeats_page1={same_top}"
        )

    row, debug = fetch_scene_detail(scraper, candidates[0], include_samples=True)
    print(f"[inspect:detail_debug] {json.dumps(debug, indent=2)}")
    print(f"[inspect:detail_parsed] {json.dumps(row, indent=2)}")
    return 0


def main() -> int:
    scraper = make_scraper_session()

    if INSPECT_ONLY:
        return run_inspect(scraper)

    with make_db_connection() as db:
        max_list_id, known_ids = get_watermark(db)
        print(
            f"[start] max_list_id={max_list_id} known_ids={len(known_ids)} "
            f"max_pages={MAX_PAGES} max_scenes={MAX_SCENES_PER_RUN} "
            f"verify_imb={VERIFY_IMB} synopsis_max={SYNOPSIS_MAX_LEN} "
            f"min_meta_dur={MIN_META_DURATION_MIN} dry_run={DRY_RUN}"
        )

        new_candidates: list[dict[str, Any]] = []
        seen_page_heads: set[str] = set()

        for page in range(1, MAX_PAGES + 1):
            listing_url = build_listing_url(page)
            status, final_url, html_text = fetch_html(scraper, listing_url)
            if looks_blocked(status, html_text):
                print(f"[blocked] HTTP {status} on {final_url}. Snippet: {clean_text(html_text[:300])}")
                return 1
            if status != 200:
                print(f"[error] HTTP {status} on {final_url}")
                return 1

            candidates = parse_listing_candidates(html_text, final_url)
            print(f"[page {page}] found {len(candidates)} scene link(s) at {final_url}")
            if not candidates:
                print("[stop] No scene links matched; run with INSPECT_ONLY=true to check.")
                break

            head_id = candidates[0]["scene_id"]
            if head_id in seen_page_heads:
                print(f"[stop] Page {page} repeated head scene_id={head_id}; pagination URL needs adjustment.")
                break
            seen_page_heads.add(head_id)

            extracted_lids = [c["list_id"] for c in candidates if c.get("list_id") is not None]
            reliable_list_ids = (
                len(extracted_lids) == len(candidates) and len(set(extracted_lids)) == len(extracted_lids)
            )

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
                print(f"[stop] All scenes on page {page} are already in Aiven; caught up.")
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
                row, debug = fetch_scene_detail(scraper, cand)
                if row.get("list_id") is None:
                    row["list_id"] = max_list_id + (total_new - idx)
                parsed_rows.append(row)
                has_imb = "yes" if debug.get("verified_imb") else "no"
                has_syn = "yes" if row.get("synopsis") else "no"
                dur_lbl = f"{row['duration_min']}m" if row.get("duration_min") else "-"
                ws_lbl = row.get("webserie") or "-"
                print(
                    f"[detail {idx + 1}/{total_new}] {row['scene_id']} | list_id={row['list_id']} | "
                    f"{row['release_date']} | dur={dur_lbl} | imb={has_imb} syn={has_syn} | "
                    f"ws={ws_lbl} | {row['title']}"
                )
            except Exception as err:
                print(f"[warn] Skipping {cand['data18_url']}: {err}")
            if idx + 1 < total_new and DETAIL_DELAY_SEC > 0:
                time.sleep(DETAIL_DELAY_SEC)

        total = upsert_scenes(db, parsed_rows)
        print(f"[done] {'Would upsert' if DRY_RUN else 'Upserted'} {total} new scene(s).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
