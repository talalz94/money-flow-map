"""Approximate labels for the stocks Wikipedia's S&P 500/400/600 lists do not classify, and cap weights, from
Finnhub (FINNHUB_KEY; runtime only, kept in data/cache/us/finnhub.json; "Data provided by Finnhub"). Pure, but for
the client at the end.

- Rung 3, the peer vote: Finnhub's peers of a stock (grouping=subIndustry: its US listings); among those the GICS
  taxonomy labels, the deepest level at which at least 3 agree by 60% or more. Used only at the levels a weekly
  leave-one-out test on up to 150 S&P members passes (80% right, out of at least 30 votes; in /status).
- Rung 4: Finnhub's own industry (profile2.finnhubIndustry) through a crosswalk learned from the stocks the
  taxonomy labels: each Finnhub industry's industry group (else sector) when 60% or more of at least 5 agree.
- An ADR's profile is its home listing's (TSM: 2330.TW, in TWD, Taiwanese peers): no peer vote and no cap from it,
  its Finnhub industry still placing it.
- Cap weights: shareOutstanding (millions) x the previous close, where the profile is the stock's own US listing in
  USD; the classes of one company (the same name and shares: GOOGL, GOOG) share its cap by dollars traded; a stock
  without one takes its dollars traded x the median cap per dollar traded. A group reports the share of its weight
  that is a real cap (cap_coverage): "cap" from 90%."""
from __future__ import annotations

import asyncio
from collections import Counter, defaultdict

API = "https://finnhub.io/api/v1"
DEPTHS = (8, 6, 4, 2)                   # code lengths: sub-industry, industry, industry group, sector
MIN_PEERS, MIN_AGREE = 3, 0.6
LOO_PASS, LOO_MIN_N, LOO_N = 0.8, 30, 150
XWALK_MIN = 5
CAP_COVERAGE = 0.9
NOTICE = "Approximate labels (marked approx.) and market caps: data provided by Finnhub."


def peer_vote(peers: list[str], labelled: dict[str, str], depths=DEPTHS) -> tuple[str, int] | None:
    """(code, its length) at the deepest allowed level at which 3 or more labelled peers agree by 60% or more."""
    codes = [labelled[p] for p in peers if p in labelled and labelled[p]]
    if len(codes) < MIN_PEERS:
        return None
    for n in DEPTHS:
        if n not in depths:
            continue
        deep = [c[:n] for c in codes if len(c) >= n]
        if not deep:
            continue
        top, k = Counter(deep).most_common(1)[0]
        if k >= MIN_PEERS and k / len(codes) >= MIN_AGREE:
            return top, n
    return None


def loo_scores(sample: list[str], peers: dict[str, list[str]], labelled: dict[str, str]) -> dict[int, float | None]:
    """Leave-one-out: each sample member's peer vote without itself against its own code; per level, the share
    right of the votes reaching that level (None under LOO_MIN_N votes)."""
    hit = {n: 0 for n in DEPTHS}
    tot = {n: 0 for n in DEPTHS}
    for s in sample:
        own = labelled.get(s)
        if not own or s not in peers:
            continue
        v = peer_vote([p for p in peers[s] if p != s], {k: c for k, c in labelled.items() if k != s})
        if v is None:
            continue
        code, depth = v
        for n in DEPTHS:
            if n <= depth:
                tot[n] += 1
                hit[n] += int(code[:n] == own[:n])
    return {n: (hit[n] / tot[n]) if tot[n] >= LOO_MIN_N else None for n in DEPTHS}


def crosswalk(profiles: dict[str, dict], labelled: dict[str, str]) -> dict[str, str]:
    """Finnhub industry -> the industry group (else sector) 60% or more of at least 5 labelled stocks share."""
    by = defaultdict(list)
    for s, p in profiles.items():
        ind = (p or {}).get("industry")
        if ind and labelled.get(s):
            by[ind].append(labelled[s])
    out = {}
    for ind, codes in by.items():
        if len(codes) < XWALK_MIN:
            continue
        for n in (4, 2):
            top, k = Counter(c[:n] for c in codes).most_common(1)[0]
            if k / len(codes) >= MIN_AGREE:
                out[ind] = top
                break
    return out


def approx_labels(symbols: list[str], labelled: dict[str, str], peers: dict[str, list[str]],
                  profiles: dict[str, dict], scores: dict[int, float | None]) -> dict[str, dict]:
    """{symbol: {code, source}} for the symbols without a label: the peer vote at the levels the gate passes,
    else the crosswalk of Finnhub's industry."""
    allowed = tuple(n for n in DEPTHS if (scores.get(n) or 0.0) >= LOO_PASS)
    xw = crosswalk(profiles, labelled)
    out = {}
    for s in symbols:
        if labelled.get(s):
            continue
        v = peer_vote([p for p in peers.get(s) or [] if p != s], labelled, allowed) if allowed else None
        if v is not None:
            out[s] = {"code": v[0], "source": "finnhub_peers"}
            continue
        ind = (profiles.get(s) or {}).get("industry")
        if ind in xw:
            out[s] = {"code": xw[ind], "source": "finnhub_industry"}
    return out


def own_listing(sym: str, p: dict | None) -> bool:
    """Is the profile the stock's own US listing in USD (not an ADR's home listing)?"""
    if not p or p.get("currency") != "USD":
        return False
    t = (p.get("ticker") or "").upper().replace("-", ".")
    return t == sym.upper().replace("-", ".")


def caps(symbols: list[str], profiles: dict[str, dict], prev_close: list[float], adv: list[float]) -> list[float | None]:
    """Each stock's market cap in USD (None where unknown): its shares x its previous close; the classes of one
    company (the same name and share count) split the company's cap by dollars traded."""
    raw: list[float | None] = []
    for s, pc in zip(symbols, prev_close):
        p = profiles.get(s)
        sh = (p or {}).get("shares")
        raw.append(sh * 1e6 * pc if (own_listing(s, p) and sh and sh > 0 and pc == pc and pc > 0) else None)
    groups = defaultdict(list)
    for i, s in enumerate(symbols):
        p = profiles.get(s) or {}
        if raw[i] is not None and p.get("name"):
            groups[(p["name"], p.get("shares"))].append(i)
    out = list(raw)
    for members in groups.values():
        if len(members) < 2:
            continue
        cap = max(raw[i] for i in members)                    # (one company: its cap once)
        dv = sum(adv[i] for i in members) or float(len(members))
        for i in members:
            out[i] = cap * ((adv[i] / dv) if dv else 1.0 / len(members))
    return out


def weights(cap_list: list[float | None], adv: list[float]) -> tuple[list[float], list[bool]]:
    """(index weights: the cap where known, else dollars traded x the median cap per dollar traded; which are real)."""
    ratios = sorted(c / a for c, a in zip(cap_list, adv) if c and a and a > 0)
    k = ratios[len(ratios) // 2] if ratios else 0.0
    out, real = [], []
    for c, a in zip(cap_list, adv):
        if c:
            out.append(c)
            real.append(True)
        else:
            out.append((a or 0.0) * k if k else (a or 0.0))
            real.append(False)
    return out, real


def loo_sample(labelled_in_universe: list[str], adv_by_symbol: dict[str, float], n: int = LOO_N) -> list[str]:
    """Up to n S&P members, spread over the dollar ranks (every k-th by dollars traded): the same each week."""
    ranked = sorted(labelled_in_universe, key=lambda s: -(adv_by_symbol.get(s) or 0.0))
    if len(ranked) <= n:
        return ranked
    step = len(ranked) / n
    return [ranked[int(j * step)] for j in range(n)]


# ── the client (Finnhub's free plan: 60 calls a minute; this module keeps to its own budget) ─────────────
class Refused(Exception):
    pass


class Limited(Exception):
    pass


class Transient(OSError):
    """A 5xx answer: the provider's side, worth asking again."""


TRANSIENT_WAIT_S = (10.0, 30.0)     # a call that timed out, met the network or a 5xx: asked again after these


def transient(e: BaseException) -> bool:
    """A failure worth asking again: a timeout, the network, a 5xx."""
    import aiohttp
    if isinstance(e, aiohttp.ClientResponseError):
        return e.status >= 500
    return isinstance(e, (asyncio.TimeoutError, aiohttp.ClientError, Transient))


async def retrying(call, acquire=None, sleep=None):
    """`await call()`; a transient failure is asked again after each of TRANSIENT_WAIT_S, through `acquire` (the
    budget) each time; anything else (a refusal, the rate limit, a 4xx) is raised at once. Found in a full first
    run live: one timeout in 2,101 calls had stopped the job for an hour."""
    sleep = sleep or asyncio.sleep
    waits = tuple(TRANSIENT_WAIT_S)
    for attempt in range(len(waits) + 1):
        if acquire is not None:
            await acquire()
        try:
            return await call()
        except Exception as e:  # noqa: BLE001 - sorted below: only a transient one is asked again
            if not transient(e) or attempt == len(waits):
                raise
        await sleep(waits[attempt])


async def get(session, keys, path: str, params: dict, timeout: float = 20.0):
    """One GET: the key in the X-Finnhub-Token header (never in a URL, a message or a log line)."""
    import aiohttp
    from .. import jsonutil
    h = {"X-Finnhub-Token": keys.get("FINNHUB_KEY") or "", "Accept": "application/json", "User-Agent": "moneyflow/1.0"}
    async with session.get(API + path, params=params, headers=h, timeout=aiohttp.ClientTimeout(total=timeout)) as r:
        text = await r.text()
        if r.status == 200:
            return jsonutil.loads(text) if text.strip() else None
        if r.status in (401, 403):
            raise Refused(f"HTTP {r.status}: Finnhub refused the key")
        if r.status == 429:
            raise Limited("HTTP 429: Finnhub's rate limit")
        if r.status >= 500:
            raise Transient(f"HTTP {r.status}: {text[:120]}")
        raise OSError(f"HTTP {r.status}: {text[:120]}")


def profile_of(j) -> dict | None:
    """The fields kept from profile2 (an empty answer: none)."""
    if not isinstance(j, dict) or not j.get("ticker"):
        return None
    sh = j.get("shareOutstanding")
    return {"ticker": j.get("ticker"), "name": j.get("name"), "currency": j.get("currency"),
            "industry": j.get("finnhubIndustry") or None,
            "shares": float(sh) if isinstance(sh, (int, float)) and sh > 0 else None}
