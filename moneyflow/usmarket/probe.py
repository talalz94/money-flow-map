"""python -m moneyflow.usmarket probe: what the keys' Alpaca plan gives the US view, checked once and saved.

Read-only, market data only, REST only (never a websocket: the key allows one stream connection, the map's).
About a dozen requests. It prints its results and never a key, and writes data/cache/us/capabilities.json
(git-ignored). Checks:
- the symbol directory (Nasdaq Trader) and how many candidates it gives;
- a 760-symbol chunk of IEX 1-minute bars: one request? its URL length, the rate-limit headers on a 200;
- the SIP embargo: an `end` 14 minutes old (403, "recent SIP data") against 16 minutes (200);
- most-actives (documented as real-time SIP) and delayed_sip snapshots on this plan;
- corporate actions;
- where the closing auction lands in SIP 1-minute bars around the close;
- from the night session's launch on: SIP night bars, boats history and overnight quotes, and whether a daily
  bar's volume covers the night."""
from __future__ import annotations

import datetime as dt
import json
import os
import time
from pathlib import Path

from .. import clock
from . import universe
from .sources import alpaca as A, reference

CHUNK = 760
SCHEMA = "moneyflow.us.capabilities/1"


def _iso(ts: float) -> str:
    return clock.iso(ts).replace(".000Z", "Z")


def last_regular_close(now: float) -> float | None:
    """The latest regular close whose bars through 10 minutes after it are out of the SIP embargo (16 min)."""
    day = clock.at(now, clock.NY).date()
    for _ in range(12):
        if clock.is_us_trading_day(day):
            h = 13 if day in clock.nyse_early_closes(day.year) else 16
            t = dt.datetime(day.year, day.month, day.day, h, 0, tzinfo=clock.NY).timestamp()
            if t + 26 * 60 <= now:
                return t
        day -= dt.timedelta(days=1)
    return None


def last_night(now: float) -> tuple[float, float] | None:
    """(start, end) of the latest whole night session (21:00-04:00) ended at least 16 minutes before `now`."""
    day = clock.at(now, clock.NY).date()
    for _ in range(12):
        end = dt.datetime(day.year, day.month, day.day, 4, 0, tzinfo=clock.NY).timestamp()
        if end + 16 * 60 <= now and clock.us_equity_session(end - 60) == "overnight":
            prev = day - dt.timedelta(days=1)
            return dt.datetime(prev.year, prev.month, prev.day, 21, 0, tzinfo=clock.NY).timestamp(), end
        day -= dt.timedelta(days=1)
    return None


async def _ask(session, keys, path: str, params: dict, counter: list) -> dict:
    """One request's outcome: its status, URL length, rate-limit headers, and the answer (for the caller)."""
    counter[0] += 1
    try:
        j, rl, n = await A.get(session, path, params, keys)
        return {"ok": True, "status": 200, "url_length": n, "ratelimit": rl, "_json": j}
    except A.AlpacaError as e:
        return {"ok": False, "status": e.status, "error": type(e).__name__, "message": keys.redact(str(e))[:200],
                "url_length": len(A.url_for(path, params))}
    except Exception as e:  # noqa: BLE001 - the network: reported, the probe goes on
        return {"ok": False, "status": None, "error": type(e).__name__, "message": keys.redact(str(e))[:200]}


def _bars(j: dict | None) -> dict:
    return (j or {}).get("bars") or {}


async def run(cfg: dict, keys, *, now: float | None = None, session=None, out_dir: Path | None = None,
              say=print) -> dict:
    now = time.time() if now is None else now
    res = {"schema": SCHEMA, "checked_at": _iso(now), "requests": 0, "checks": {}}
    ck, counter = res["checks"], [0]
    own = session is None
    if own:
        import aiohttp
        # (the threaded resolver, as the map's session: aiohttp's async one fails on this PC)
        session = aiohttp.ClientSession(connector=aiohttp.TCPConnector(resolver=aiohttp.ThreadedResolver()))
    try:
        # the symbol directory
        try:
            cands = universe.parse(*await reference.directory(session))
            ck["directory"] = {"ok": bool(cands), "candidates": len(cands)}
        except Exception as e:  # noqa: BLE001
            cands = []
            ck["directory"] = {"ok": False, "error": type(e).__name__, "message": keys.redact(str(e))[:200]}
        # a 760-symbol chunk of IEX 1-minute bars
        if len(cands) >= CHUNK:
            syms = [c["symbol"] for c in cands[:: max(1, len(cands) // CHUNK)]][:CHUNK]
            r = await _ask(session, keys, "/v2/stocks/bars", {"symbols": ",".join(syms), "timeframe": "1Min", "feed": "iex",
                                                             "start": _iso(now - 15 * 60), "limit": 10000}, counter)
            j = r.pop("_json", None)
            r.update(symbols=len(syms), with_bars=len(_bars(j)), next_page=bool((j or {}).get("next_page_token")))
            ck["chunk_760"] = r
        # the SIP embargo: 14 minutes against 16
        for name, lag in (("sip_end_14min", 14 * 60), ("sip_end_16min", 16 * 60)):
            r = await _ask(session, keys, "/v2/stocks/bars", {"symbols": "SPY", "timeframe": "5Min", "feed": "sip",
                                                             "start": _iso(now - lag - 3600), "end": _iso(now - lag),
                                                             "limit": 100}, counter)
            r.pop("_json", None)
            ck[name] = r
        ck["embargo_text_seen"] = ck["sip_end_14min"].get("error") == "SipEmbargo"
        # most-actives, delayed_sip snapshots, corporate actions
        for name, path, params in (
                ("most_actives", "/v1beta1/screener/stocks/most-actives", {"by": "volume", "top": 10}),
                ("delayed_sip_snapshots", "/v2/stocks/snapshots", {"symbols": "SPY,AAPL", "feed": "delayed_sip"}),
                ("corporate_actions", "/v1/corporate-actions", {"symbols": "AAPL", "types": "forward_split",
                                                               "start": "2020-01-01"})):
            r = await _ask(session, keys, path, params, counter)
            r.pop("_json", None)
            ck[name] = r
        # the closing auction in SIP 1-minute bars
        close = last_regular_close(now)
        if close is not None:
            r = await _ask(session, keys, "/v2/stocks/bars", {"symbols": "SPY,AAPL", "timeframe": "1Min", "feed": "sip",
                                                             "start": _iso(close - 5 * 60), "end": _iso(close + 10 * 60),
                                                             "limit": 1000}, counter)
            j = r.pop("_json", None)
            mins = {}
            for sym, bars in _bars(j).items():
                vols = [(clock.at(clock.parse_iso(b["t"]), clock.NY).strftime("%H:%M"), b.get("v", 0)) for b in bars]
                if vols:
                    top = max(vols, key=lambda x: x[1])
                    mins[sym] = {"max_volume_minute": top[0], "share_of_window": round(top[1] / max(1, sum(v for _, v in vols)), 3)}
            r.update(close=_iso(close), by_symbol=mins)
            ck["closing_auction"] = r
        # the night session, from its launch on
        night = last_night(now)
        if night is None:
            first = clock.US_23X5_FIRST_TRADE_DATE
            ck["night"] = {"ok": False, "checked": False,
                           "why": ("no whole night session yet: the first opens the evening before trade date "
                                   f"{first.isoformat()}" if first else "the night session is off (general.us_23x5_first_trade_date)")}
        else:
            s, e = night
            out = {"checked": True, "start": _iso(s), "end": _iso(e)}
            for name, feed in (("sip", "sip"), ("boats", "boats")):
                r = await _ask(session, keys, "/v2/stocks/bars", {"symbols": "SPY,QQQ", "timeframe": "5Min", "feed": feed,
                                                                 "start": _iso(s), "end": _iso(e), "limit": 1000}, counter)
                j = r.pop("_json", None)
                r.update(bars=sum(len(v) for v in _bars(j).values()))
                out[name] = r
            r = await _ask(session, keys, "/v2/stocks/quotes/latest", {"symbols": "SPY", "feed": "overnight"}, counter)
            r.pop("_json", None)
            out["overnight_quotes"] = r
            # a daily bar's volume against the day's own 1-minute bars (04:00-20:00, then with the night)
            day = clock.at(e, clock.NY).date()
            d0 = dt.datetime(day.year, day.month, day.day, tzinfo=clock.NY).timestamp()
            r = await _ask(session, keys, "/v2/stocks/bars", {"symbols": "SPY", "timeframe": "1Day", "feed": "sip",
                                                             "start": _iso(d0), "end": _iso(d0 + 86400 - 1)}, counter)
            jd = r.pop("_json", None)
            r2 = await _ask(session, keys, "/v2/stocks/bars", {"symbols": "SPY", "timeframe": "1Min", "feed": "sip",
                                                              "start": _iso(s), "end": _iso(min(d0 + 20 * 3600, now - 16 * 60)),
                                                              "limit": 10000}, counter)
            jm = r2.pop("_json", None)
            dv = sum(b.get("v", 0) for b in _bars(jd).get("SPY", []))
            mv = _bars(jm).get("SPY", [])
            day_only = sum(b.get("v", 0) for b in mv if clock.parse_iso(b["t"]) >= d0 + 4 * 3600)
            with_night = sum(b.get("v", 0) for b in mv)
            out["daily_volume_basis"] = {"ok": r["ok"] and r2["ok"], "daily_bar": dv, "day_session_sum": day_only,
                                         "with_night_sum": with_night}
            out["ok"] = any(out[k].get("ok") and out[k].get("bars") for k in ("sip", "boats"))
            ck["night"] = out
    finally:
        if own:
            await session.close()
    res["requests"] = counter[0]
    if out_dir is not None:
        out_dir.mkdir(parents=True, exist_ok=True)
        tmp = out_dir / f"capabilities.json.{os.getpid()}.tmp"
        tmp.write_text(json.dumps(res, indent=2), encoding="utf-8")
        os.replace(tmp, out_dir / "capabilities.json")
    for name, r in ck.items():
        if isinstance(r, dict):
            facts = ", ".join(f"{k}={v}" for k, v in r.items() if k not in ("ok", "message", "ratelimit", "by_symbol")
                              and v not in (None, "", {}))
            say(f"  {'OK  ' if r.get('ok') else '--  '}{name}: {facts}")
            if r.get("ratelimit"):
                say(f"        rate-limit headers: {r['ratelimit']}")
            if r.get("by_symbol"):
                say(f"        {r['by_symbol']}")
        else:
            say(f"  {'OK  ' if r else '--  '}{name}")
    say(f"  {res['requests']} requests")
    return res
