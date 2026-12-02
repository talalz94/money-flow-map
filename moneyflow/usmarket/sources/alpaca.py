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
