"""Classification (Phase 1 rungs): local overrides, then GICS from Wikipedia's S&P 500/400/600 lists and its GICS
article's code tree, then Unclassified. Fetched at runtime through the MediaWiki API (revision ids first; only
changed pages are fetched again: a few calls a week), validated, and kept in data/cache/us/taxonomy.json only:
GICS assignments are never committed. GICS® is a registered trademark of MSCI Inc. and S&P Global; Wikipedia's
text is CC BY-SA (attribution in the UI and the API).

Validation: the three lists at least 495/390/590 rows, every sub-industry resolving in the code tree (a row whose
sector disagrees with its sub-industry takes the sub-industry's code: 8 such in the S&P 600 on 2 Dec 2026), and no
more than 2% of the names changing sector from the last good mapping (else that mapping is kept, flagged for
review). Nothing is hard-coded: the 2027 GICS revision may change the tree."""
from __future__ import annotations

import csv
import re
from pathlib import Path

from .htmltables import tables

API = "https://en.wikipedia.org/w/api.php"
PAGES = {"sp500": "List of S&P 500 companies", "sp400": "List of S&P 400 companies",
         "sp600": "List of S&P 600 companies", "gics": "Global Industry Classification Standard"}
MIN_ROWS = {"sp500": 495, "sp400": 390, "sp600": 590}
MAX_SECTOR_CHANGES = 0.02
NOTICE_GICS = ("GICS® is a registered trademark of MSCI Inc. and S&P Global; classifications fetched at runtime "
               "from Wikipedia (CC BY-SA).")


class Invalid(Exception):
    pass


def _norm(s: str) -> str:
    return re.sub(r"[^a-z0-9]+", " ", (s or "").lower().replace("&", "and")).strip()


def parse_tree(gics_html: str) -> dict[str, str]:
    """{code: name} for every sector (2), industry group (4), industry (6) and sub-industry (8) in the article."""
    out: dict[str, str] = {}
    for t in tables(gics_html):
        for r in t:
            for i in range(0, len(r) - 1, 2):
                if re.fullmatch(r"\d{2}|\d{4}|\d{6}|\d{8}", r[i] or "") and r[i + 1]:
                    out.setdefault(r[i], r[i + 1])
    if sum(1 for c in out if len(c) == 8) < 100 or sum(1 for c in out if len(c) == 2) < 10:
        raise Invalid("the GICS article's code tree is not where it was")
    return out


def parse_list(list_html: str) -> list[tuple[str, str, str]]:
    """[(symbol, sector name, sub-industry name)] from an S&P list page's constituents table."""
    for t in tables(list_html):
        if not t:
            continue
        h = t[0]
        sym = next((i for i, c in enumerate(h) if c.startswith("Symbol") or c.startswith("Ticker")), None)
        sub = next((i for i, c in enumerate(h) if "Sub-Industry" in c), None)
        sec = next((i for i, c in enumerate(h) if c.strip() == "GICS Sector"), None)
        if sym is None or sub is None:
            continue
        rows = []
        for r in t[1:]:
            if len(r) > max(sym, sub) and r[sym]:
                rows.append((r[sym].strip().upper().replace("-", "."), r[sec] if sec is not None and len(r) > sec else "",
                             r[sub]))
        return rows
    return []


def build(pages_html: dict[str, str], previous: dict | None = None) -> dict:
    """The taxonomy {tree, stocks, quality} from the four pages' HTML. Raises Invalid when a check fails (the
    caller keeps the last good one)."""
    tree = parse_tree(pages_html["gics"])
    by_sub = {_norm(n): c for c, n in tree.items() if len(c) == 8}
    stocks: dict[str, dict] = {}
    disagree = 0
    sec_names = {_norm(n): c for c, n in tree.items() if len(c) == 2}
    for key in ("sp500", "sp400", "sp600"):
        rows = parse_list(pages_html[key])
        if len(rows) < MIN_ROWS[key]:
            raise Invalid(f"{key}: {len(rows)} rows (at least {MIN_ROWS[key]} expected)")
        for sym, sec, sub in rows:
            code = by_sub.get(_norm(sub))
            if code is None:
                raise Invalid(f"{key}: {sym}'s sub-industry {sub!r} is not in the code tree")
            if sec and sec_names.get(_norm(sec)) not in (None, code[:2]):
                disagree += 1                       # (the sub-industry's code is trusted)
            stocks.setdefault(sym, {"code": code, "source": "gics_wikipedia", "index": key})
    quality = {"rows": {k: sum(1 for s in stocks.values() if s["index"] == k) for k in MIN_ROWS},
               "sector_disagreements": disagree, "review": False}
    if previous and previous.get("stocks"):
        old = previous["stocks"]
        common = [s for s in stocks if s in old]
        moved = sum(1 for s in common if old[s]["code"][:2] != stocks[s]["code"][:2])
        quality["sector_changes"] = moved
        if common and moved / len(common) > MAX_SECTOR_CHANGES:
            raise Invalid(f"{moved} of {len(common)} names changed sector: kept the last good mapping (review)")
    return {"tree": tree, "stocks": stocks, "quality": quality}


def read_overrides(path: Path) -> dict[str, str]:
    """data/us/overrides.csv (git-ignored): `symbol,code` rows (2-8 digits), the user's own."""
    out: dict[str, str] = {}
    try:
        with open(path, newline="", encoding="utf-8") as fh:
            for row in csv.reader(fh):
                if len(row) >= 2 and row[0].strip() and not row[0].startswith("#"):
                    code = row[1].strip()
                    if re.fullmatch(r"\d{2}|\d{4}|\d{6}|\d{8}", code):
                        out[row[0].strip().upper()] = code
    except OSError:
        pass
    return out


def classify(symbols: list[str], taxonomy: dict | None, overrides: dict[str, str],
             approx: dict[str, dict] | None = None) -> dict[str, dict]:
    """{symbol: {code, class_source, class_depth, approx}}: overrides, then GICS (Wikipedia), then an approximate
    label (Finnhub: labels.py), then Unclassified."""
    st = (taxonomy or {}).get("stocks") or {}
    approx = approx or {}
    out = {}
    for s in symbols:
        if s in overrides:
            c = overrides[s]
            out[s] = {"code": c, "class_source": "overrides", "class_depth": len(c) // 2, "approx": False}
        elif s in st:
            c = st[s]["code"]                       # (GICS from Wikipedia; or, without it, sectors.py's)
            out[s] = {"code": c, "class_source": st[s].get("source", "gics_wikipedia"), "class_depth": len(c) // 2,
                      "approx": bool(st[s].get("approx"))}
        elif s in approx:
            c = approx[s]["code"]
            out[s] = {"code": c, "class_source": approx[s]["source"], "class_depth": len(c) // 2, "approx": True}
        else:
            out[s] = {"code": None, "class_source": "unclassified", "class_depth": 0, "approx": False}
    return out


def names(taxonomy: dict | None) -> dict[str, str]:
    """Group id -> name for the tree (tree.Tree's `names`)."""
    from .tree import CODE_LEN, LEVELS, group_id
    out = {}
    for code, name in ((taxonomy or {}).get("tree") or {}).items():
        lv = next((lv for lv in LEVELS if CODE_LEN[lv] == len(code)), None)
        if lv:
            out[group_id(lv, code)] = name
    return out


async def revisions(session, user_agent: str = "moneyflow/1.0") -> dict:
    """{key: revid}: the four pages' current revisions (one small request)."""
    import aiohttp
    hdr = {"User-Agent": user_agent}
    q = {"action": "query", "prop": "revisions", "titles": "|".join(PAGES.values()), "rvprop": "ids",
         "format": "json", "formatversion": "2", "redirects": "1"}
    async with session.get(API, params=q, headers=hdr, timeout=aiohttp.ClientTimeout(total=30)) as r:
        r.raise_for_status()
        j = await r.json(content_type=None)
    by_title = {p.get("title"): (p.get("revisions") or [{}])[0].get("revid") for p in (j.get("query") or {}).get("pages", [])}
    return {key: by_title.get(title) for key, title in PAGES.items()}


async def fetch(session, previous: dict | None, user_agent: str = "moneyflow/1.0",
                revids: dict | None = None) -> tuple[dict, dict]:
    """The four pages' HTML, fetching again only those whose revision changed (`previous` with its `_html`). ({key:
    html}, {key: revid}). `revids`: the revisions asked just before (revisions()), else asked here."""
    import aiohttp
    hdr = {"User-Agent": user_agent}
    if revids is None:
        revids = await revisions(session, user_agent)
    old_html = (previous or {}).get("_html") or {}
    old_rev = (previous or {}).get("revids") or {}
    html = {}
    for key, title in PAGES.items():
        if old_rev.get(key) == revids.get(key) and key in old_html:
            html[key] = old_html[key]
            continue
        p = {"action": "parse", "page": title, "prop": "text|revid", "format": "json", "formatversion": "2",
             "redirects": "1"}
        async with session.get(API, params=p, headers=hdr, timeout=aiohttp.ClientTimeout(total=60)) as r:
            r.raise_for_status()
            jj = await r.json(content_type=None)
        html[key] = (jj.get("parse") or {}).get("text") or ""
    return html, revids
