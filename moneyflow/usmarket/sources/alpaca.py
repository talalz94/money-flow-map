"""The US-market module's own Alpaca REST client (market data only, Basic plan): its own requests, never the
map's Connector.get_json or alpaca.fetch_bars, and never the map's stream or its flags (an embargo 403 here
is its own error, never a refusal of the keys the map's REST fallback would act on).

- SipEmbargo: 403 "subscription does not permit querying recent SIP data" (an `end` less than ~15 minutes
  old on the Basic plan). Not a refusal: the caller moves `end` back and asks again.
- AuthRefused: any other 401/403. The module stands by.
- RateLimited: 429, with its Retry-After (seconds) when given.
- BadRequest: 400 (one invalid symbol fails a whole chunk, by design: the caller bisects).
- UrlTooLong: 414/431 (the caller halves its chunk length).
Keys go in the request headers only: never in a URL, a message or a log line."""
from __future__ import annotations

import urllib.parse

from ... import jsonutil

DATA_URL = "https://data.alpaca.markets"
EMBARGO_TEXT = "recent sip data"            # (in the 403's body: "...does not permit querying recent SIP data")


class AlpacaError(Exception):
    def __init__(self, message: str, status: int | None = None):
        super().__init__(message)
        self.status = status


class SipEmbargo(AlpacaError):
    pass


class AuthRefused(AlpacaError):
    pass


class RateLimited(AlpacaError):
    def __init__(self, message: str, retry_after: float | None = None):
        super().__init__(message, 429)
        self.retry_after = retry_after


class BadRequest(AlpacaError):
    pass


class UrlTooLong(AlpacaError):
    pass


def headers(keys) -> dict:
    return {"APCA-API-KEY-ID": keys.get("ALPACA_KEY_ID") or "", "APCA-API-SECRET-KEY": keys.get("ALPACA_SECRET") or "",
            "Accept": "application/json", "User-Agent": "moneyflow/1.0"}


def url_for(path: str, params: dict, base: str = DATA_URL) -> str:
    """The full URL a request would use (its length decides a chunk's size: no keys in it)."""
    q = urllib.parse.urlencode({k: v for k, v in params.items() if v is not None}, safe=",:")
    return f"{base}{path}?{q}" if q else f"{base}{path}"


def classify(status: int, text: str, retry_after: str | None = None) -> AlpacaError:
    """The module's error for a failed answer (pure)."""
    low = (text or "").lower()
    short = (text or "")[:200]
    if status == 403 and EMBARGO_TEXT in low:
        return SipEmbargo(f"HTTP 403: {short}", 403)
    if status in (401, 403):
        return AuthRefused(f"HTTP {status}: Alpaca refused the keys (US view)", status)
    if status == 429:
        try:
            ra = float(retry_after) if retry_after is not None else None
        except ValueError:
            ra = None
        return RateLimited("HTTP 429: rate limited", ra)
    if status == 400:
        return BadRequest(f"HTTP 400: {short}", 400)
    if status in (414, 431):
        return UrlTooLong(f"HTTP {status}: the request is too long", status)
    return AlpacaError(f"HTTP {status}: {short}", status)


async def get(session, path: str, params: dict, keys, *, base: str = DATA_URL, timeout: float = 20.0):
    """GET one page: (parsed JSON, {rate-limit headers}, url length). Raises the module's errors."""
    import aiohttp
    url = url_for(path, params, base)
    async with session.get(url, headers=headers(keys), timeout=aiohttp.ClientTimeout(total=timeout)) as r:
        text = await r.text()
        rl = {k.lower(): v for k, v in r.headers.items() if k.lower().startswith("x-ratelimit")}
        if r.status == 200:
            return jsonutil.loads(text), rl, len(url)
        raise classify(r.status, text, r.headers.get("Retry-After"))


# ── bars, many symbols at a time ───────────────────────────────────────────────────────────────────
MAX_URL = 6000                          # characters; Alpaca documents no limit (the probe: 760 symbols = 3,622)
BARS = "/v2/stocks/bars"


def chunks(symbols: list[str], params: dict, max_url: int = MAX_URL) -> list[list[str]]:
    """Symbols split so each request's URL stays under `max_url` characters."""
    base = len(url_for(BARS, {**params, "symbols": ""}))
    out, cur, n = [], [], base
    for s in symbols:
        add = len(s) + (1 if cur else 0)
        if cur and n + add > max_url:
            out.append(cur)
            cur, n, add = [], base, len(s)
        cur.append(s)
        n += add
    if cur:
        out.append(cur)
    return out


def clean_bar(b: dict) -> dict | None:
    """t, o, h, l, c, v, vw, n kept; prices <= 0 dropped; vw clamped into [low, high] +- 1%."""
    try:
        o, h, l, c = float(b["o"]), float(b["h"]), float(b["l"]), float(b["c"])
        v = float(b.get("v") or 0.0)
    except (KeyError, TypeError, ValueError):
        return None
    if min(o, h, l, c) <= 0 or v < 0:
        return None
    vw = b.get("vw")
    try:
        vw = float(vw) if vw is not None else (h + l + c) / 3.0
    except (TypeError, ValueError):
        vw = (h + l + c) / 3.0
    vw = min(max(vw, l * 0.99), h * 1.01)
    return {"t": b["t"], "o": o, "h": h, "l": l, "c": c, "v": v, "vw": vw, "n": int(b.get("n") or 0)}


async def bars(session, keys, symbols: list[str], *, timeframe: str, feed: str, start: str, end: str | None = None,
               adjustment: str | None = None, limit: int = 10000, max_pages: int = 60, gate=None,
               max_url: int = MAX_URL, note=None) -> tuple[dict, list[str], list[str]]:
    """({symbol: [bar]}, quarantined symbols, failed symbols). Every chunk's pages are followed (up to
    `max_pages`, past which the chunk is split: never silently cut short); a 400 is bisected down to the bad
    symbol (quarantined); a 414/431 halves the chunk; an embargo 403 moves `end` back 60 s and asks once more.
    AuthRefused and RateLimited propagate. `gate()` is awaited before each request (the budget); `note(rl)`
    gets each answer's rate-limit headers."""
    from ... import clock
    params = {"timeframe": timeframe, "feed": feed, "start": start, "end": end, "adjustment": adjustment, "limit": limit}
    out: dict[str, dict] = {}
    bad: list[str] = []
    failed: list[str] = []

    async def page_all(chunk: list[str], end_: str | None, embargo_retry: bool) -> None:
        token, pages = None, 0
        while True:
            if gate is not None:
                await gate()
            p = {**params, "symbols": ",".join(chunk), "end": end_, "page_token": token}
            try:
                j, rl, _ = await get(session, BARS, p, keys)
            except SipEmbargo:
                if embargo_retry and end_ is not None:
                    later = clock.iso(clock.parse_iso(end_) - 60).replace(".000Z", "Z")
                    return await page_all(chunk, later, False)
                raise
            if note is not None:
                note(rl)
            for sym, bs in (j.get("bars") or {}).items():
                d = out.setdefault(sym, {})
                for b in bs or []:
                    cb = clean_bar(b)
                    if cb is not None:
                        d[cb["t"]] = cb                 # (a duplicate: the newest answer's)
            token = j.get("next_page_token")
            pages += 1
            if not token:
                return
            if pages >= max_pages:
                if len(chunk) > 1:                       # too much for one chunk: split, never truncate
                    h = len(chunk) // 2
                    await page_all(chunk[:h], end_, embargo_retry)
                    await page_all(chunk[h:], end_, embargo_retry)
                    return
                raise AlpacaError(f"{chunk[0]}: more than {max_pages} pages", 200)

    async def run(chunk: list[str]) -> None:
        try:
            await page_all(chunk, end, True)
        except BadRequest:
            if len(chunk) == 1:
                bad.append(chunk[0])
                return
            h = len(chunk) // 2
            await run(chunk[:h])
            await run(chunk[h:])
        except UrlTooLong:
            if len(chunk) == 1:
                failed.append(chunk[0])
                return
            h = len(chunk) // 2
            await run(chunk[:h])
            await run(chunk[h:])
        except (AuthRefused, RateLimited):
            raise
        except Exception:  # noqa: BLE001 - the network, a 5xx: the chunk's buckets stay unknown
            failed.extend(chunk)

    for c in chunks(symbols, params, max_url):
        await run(c)
    return ({s: [d[t] for t in sorted(d)] for s, d in out.items()}, bad, failed)
