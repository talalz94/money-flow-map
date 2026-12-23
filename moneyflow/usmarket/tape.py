"""python -m moneyflow.usmarket tape: the view's net buying pressure against the tape, on a sample.

The view estimates it from 5-minute bars (bvc.net_flow). The tape has every trade and the quote it met. For a sample of
whole regular sessions of single stocks, taken from the view's own day files, each SIP trade is signed against the best
bid and offer it met (Lee-Ready: above their midpoint bought, below it sold, at it the side of the last price change),
and the signed dollars are set against the view's net over 5 minutes, an hour and the session:
  size       the slope of the tape's net on the view's, both as shares of the dollars traded: 1, $1 of the view's is $1 of
             the trades' net on average (bvc.NET_SIZE was chosen so); under 1, the view's are too large
  agreement  the correlation of the two shares, and how often their signs agree
  typical    the RMS share of each, and of the difference: an error above the tape's own share, and a plain zero would
             have been nearer
for one stock, by its rank in dollars, and for the sum of a session's sampled stocks. The intervals resample whole
sessions: the stocks of one session move together.

Read-only market data, REST only (never a websocket), at most 60 requests a minute: about 20 a stock and session (its
quotes are many), up to 200 for the largest. The answers are summed and dropped; the sums go to data/cache/us/tape.jsonl
(git-ignored) and a later run adds to them."""
from __future__ import annotations

import asyncio
import datetime as dt
import json
import math
import random
from array import array
from bisect import bisect_left
from pathlib import Path

from .. import clock
from . import bvc, store
from .budget import Budget
from .sources import alpaca as A

# a session's stocks: of each rank by its dollars, how many (a run goes through the sessions, a round of these each)
RANKS = (("the 60 largest", 0, 60, 1), ("61st to 150th", 60, 150, 1), ("151st to 500th", 150, 500, 3),
         ("501st to 1,400th", 500, 1400, 3))
SPANS = (("5 minutes", 1), ("an hour", 12), ("the session", 78))
# not an order that met the quote: crosses and official prices (O Q 5 6 M X 9), average, derived or earlier prices
# (W B G 4 P H 7 V), late or out of sequence (Z U L), other settlement (C N R K)
ASIDE = frozenset("O Q 5 6 M X 9 W B G 4 P H 7 V Z U L C N R K".split())
# The quote a trade met, this long before the trade's time (seconds): where most trades are at the bid or the ask. An
# exchange's: 58% of them 0.05 ms before, 54% at the time itself (its own quote change is stamped first); off exchange
# (Alpaca's code D): flat around 1 ms. Signed at the time itself, some buys that lifted the ask read as sells.
QUOTE_AGE, OFF_EXCHANGE_AGE = 5e-5, 1e-3
N = 78                                  # a regular session's buckets
PER_MIN = 60.0


class Side:
    """One stock's trades, signed as they come (its quotes first, both in time order)."""
    __slots__ = ("t", "mid", "last", "side", "net", "signed", "aside")

    def __init__(self):
        self.t, self.mid = array("d"), array("d")
        self.last, self.side = None, 0
        self.net, self.signed, self.aside = [0.0] * N, [0.0] * N, 0.0

    def quote(self, q: dict) -> None:
        bid, ask = q.get("bp") or 0.0, q.get("ap") or 0.0
        if 0.0 < bid <= ask:
            self.t.append(clock.parse_iso(q["t"]))
            self.mid.append((bid + ask) / 2.0)

    def trade(self, x: dict, t0: float) -> None:
        """`t0`: the session's first second (a trade's bucket counts from it)."""
        p, usd = x["p"], x["p"] * x["s"]
        if x.get("u") in ("canceled", "incorrect"):
            return
        if ASIDE.intersection(x.get("c") or ()):
            self.aside += usd
            return
        if self.last is not None and p != self.last:
            self.side = 1 if p > self.last else -1
        self.last = p
        t = clock.parse_iso(x["t"])
        k = int((t - t0) // bvc.BUCKET_S)
        if not 0 <= k < N:
            return
        i = bisect_left(self.t, t - (OFF_EXCHANGE_AGE if x.get("x") == "D" else QUOTE_AGE))
        mid = self.mid[i - 1] if i else None
        side = self.side if mid is None or abs(p - mid) < 1e-9 else 1 if p > mid else -1
        self.signed[k] += usd
        self.net[k] += side * usd


def by_dollars(symbols: list[str], cols: dict) -> list[int]:
    """The stocks that traded in the regular session, the most dollars first (their columns)."""
    usd = [sum(g for g in col if g == g) for col in zip(*cols["gross"][bvc.REG_OPEN_K:bvc.REG_OPEN_K + N])]
    return sorted((j for j in range(len(symbols)) if usd[j] > 0), key=lambda j: -usd[j])


def plan(base: Path, days: list[dt.date], n: int, done: set) -> list[tuple]:
    """The next `n` stocks and sessions not done yet: (session, symbol, rank), every session once before one comes
    again. The same order in every run over the same sessions."""
    rng, out, orders = random.Random(20261223), [], {}
    days = rng.sample(days, len(days))
    for i in range(1000):
        if len(out) >= n:
            break
        d = days[i % len(days)]
        if d not in orders:
            try:
                head, cols = store.read_day(store.day_path(base, d))
            except store.Corrupt:
                head, cols = {"symbols": []}, None       # (set aside: the view fetches it again)
            orders[d] = [head["symbols"][j] for j in by_dollars(head["symbols"], cols)] if cols else []
        order = orders[d]
        for _, lo, hi, m in RANKS:
            hi = min(hi, len(order))
            for r in rng.sample(range(lo, hi), min(m, max(0, hi - lo))) if hi > lo else ():
                if (d.isoformat(), order[r]) not in done:
                    done = done | {(d.isoformat(), order[r])}
                    out.append((d, order[r], r))
    return out[:n]


async def _pages(session, keys, budget: Budget, what: str, params: dict):
    token = None
    while True:
        for n in range(6):
            await budget.acquire("reference")
            try:
                j, rl, _ = await A.get(session, f"/v2/stocks/{what}", {**params, "page_token": token}, keys, timeout=60.0)
                break
            except A.RateLimited as e:
                budget.note_429(e.retry_after)
            except (A.AuthRefused, A.BadRequest):
                raise
            except Exception:  # noqa: BLE001 - the network: asked again, then given up
                if n == 5:
                    raise
                await budget.sleep(2.0 * 2 ** n)
        else:
            raise A.RateLimited("HTTP 429: rate limited, six times over")
        budget.note_headers(rl)
        yield j.get(what) or {}
        token = j.get("next_page_token")
        if not token:
            return


async def one(session, keys, budget: Budget, base: Path, d: dt.date, symbol: str, rank: int) -> dict:
    """A stock's session: per 5-minute bucket the bar's dollars, the view's net (at size 1, whatever bvc.NET_SIZE is by
    the time it is read) and the tape's."""
    t0 = bvc.bucket_start(d, bvc.REG_OPEN_K)
    iso = lambda ts: dt.datetime.fromtimestamp(ts, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    q = {"symbols": symbol, "end": iso(t0 + N * bvc.BUCKET_S - 1e-6), "feed": "sip", "limit": 10000, "sort": "asc"}
    side = Side()
    async for page in _pages(session, keys, budget, "quotes", {**q, "start": iso(t0 - 5.0)}):
        for x in page.get(symbol) or []:
            side.quote(x)
    async for page in _pages(session, keys, budget, "trades", {**q, "start": iso(t0)}):
        for x in page.get(symbol) or []:
            side.trade(x, t0)
    head, cols = store.read_day(store.day_path(base, d))
    j = head["symbols"].index(symbol)
    rows = []
    for k in range(N):
        g, net = cols["gross"][bvc.REG_OPEN_K + k][j], cols["net"][bvc.REG_OPEN_K + k][j]
        g = g if g == g else 0.0
        rows.append([round(g, 2), round(net / bvc.NET_SIZE, 2) if net == net else 0.0, round(side.net[k], 2)])
    return {"date": d.isoformat(), "symbol": symbol, "rank": rank, "buckets": rows}


def _fit(pairs: list[tuple[float, float]]) -> dict | None:
    """(the view's, the tape's) shares: the slope of the second on the first, their correlation, how often the signs
    agree, and the typical (RMS) share of each and of their difference."""
    n = len(pairs)
    if n < 3:
        return None
    mx, my = sum(x for x, _ in pairs) / n, sum(y for _, y in pairs) / n
    sxx, syy = sum((x - mx) ** 2 for x, _ in pairs), sum((y - my) ** 2 for _, y in pairs)
    sxy = sum((x - mx) * (y - my) for x, y in pairs)
    if sxx <= 0:
        return None
    both = [(x > 0) == (y > 0) for x, y in pairs if x and y]
    return {"n": n, "size": sxy / sxx, "corr": sxy / math.sqrt(sxx * syy) if syy > 0 else None,
            "same_sign": sum(both) / len(both) if both else None,
            "view": math.sqrt(sum(x * x for x, _ in pairs) / n), "tape": math.sqrt(sum(y * y for _, y in pairs) / n),
            "error": math.sqrt(sum((x - y) ** 2 for x, y in pairs) / n)}


def _shares(buckets: list, h: int) -> list[tuple[float, float]]:
    """A stock's (or a sum's) shares of the dollars over each `h` buckets: (the view's, the tape's)."""
    out = []
    for k in range(0, len(buckets) - h + 1, h):
        g = sum(b[0] for b in buckets[k:k + h])
        if g > 0:
            out.append((bvc.NET_SIZE * sum(b[1] for b in buckets[k:k + h]) / g, sum(b[2] for b in buckets[k:k + h]) / g))
    return out


def compare(rows: list[dict], draws: int = 400) -> list[dict]:
    """[{who, span, n, size, size_95, corr, same_sign, view, tape, error}] (pure)."""
    days: dict[str, list] = {}
    for r in rows:
        days.setdefault(r["date"], []).append(r)
    sums = {d: [[sum(r["buckets"][k][f] for r in rs) for f in range(3)] for k in range(N)] for d, rs in days.items()}
    one_ = lambda lo, hi, h: {d: [p for r in rs if lo <= r["rank"] < hi for p in _shares(r["buckets"], h)] for d, rs in days.items()}
    asks = [("one stock", span, one_(0, 10 ** 9, h)) for span, h in SPANS]
    asks += [(nm, "the session", one_(lo, hi, N)) for nm, lo, hi, _ in RANKS]
    asks += [("a session's stocks summed", span, {d: _shares(s, h) for d, s in sums.items()}) for span, h in SPANS]
    out = []
    for who, span, by in asks:
        fit = _fit([p for ps in by.values() for p in ps])
        if fit is None:
            continue
        rng, groups, sizes = random.Random(7), [ps for ps in by.values() if ps], []
        for _ in range(draws if len(groups) >= 5 else 0):
            again = _fit([p for ps in rng.choices(groups, k=len(groups)) for p in ps])
            if again is not None:
                sizes.append(again["size"])
        sizes.sort()
        m = len(sizes)
        out.append({"who": who, "span": span, **fit,
                    "size_95": (sizes[int(0.025 * m)], sizes[min(m - 1, int(0.975 * m))]) if m >= 40 else None})
    return out


def lines(rows: list[dict]) -> list[str]:
    out = [f"{len(rows)} stock-sessions of {len({r['date'] for r in rows})} sessions, "
           f"${sum(b[0] for r in rows for b in r['buckets']) / 1e9:.1f}B traded; the view's size: {bvc.NET_SIZE:g}",
           f"{'':27s}{'over':13s}{'size [95%]':21s}{'correlation':>11s}{'same sign':>11s}{'typical: view, tape, error':>30s}"]
    for c in compare(rows):
        ci = f" [{c['size_95'][0]:.2f} {c['size_95'][1]:.2f}]" if c["size_95"] else ""
        corr = "—" if c["corr"] is None else format(c["corr"], ".2f")
        same = "—" if c["same_sign"] is None else format(100 * c["same_sign"], ".0f") + "%"
        out.append(f"{c['who']:27s}{c['span']:13s}{format(c['size'], '.2f') + ci:21s}{corr:>11s}{same:>11s}"
                   f"{100 * c['view']:>13.1f}%, {100 * c['tape']:>4.1f}%, {100 * c['error']:>4.1f}%")
    return out


async def run(keys, base: Path, n: int = 24, *, session=None, budget: Budget | None = None, say=print) -> list[dict]:
    """`n` stock-sessions more, then the comparison over all of them (tape.jsonl's too)."""
    base = Path(base)
    path, have = base / "tape.jsonl", []
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            try:
                have.append(json.loads(line))
            except ValueError:
                continue                                 # (a line cut short: asked again)
    days = [d for d in store.days_on_disk(base) if bvc.regular_close_k(d) == bvc.REG_OPEN_K + N]
    if not days:
        say("no sessions on file yet: run the view once first (its history is what the tape is set against)")
        return have
    budget = budget or Budget(per_min=PER_MIN)
    own = session is None
    if own:
        import aiohttp
        session = aiohttp.ClientSession(connector=aiohttp.TCPConnector(resolver=aiohttp.ThreadedResolver()))
    try:
        todo = plan(base, days, n, {(r["date"], r["symbol"]) for r in have})
        for i, (d, sym, rank) in enumerate(todo, 1):
            r = await one(session, keys, budget, base, d, sym, rank)
            have.append(r)
            with path.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(r, separators=(",", ":")) + "\n")
            say(f"{i}/{len(todo)}  {d.isoformat()}  rank {rank + 1}")
    finally:
        if own:
            await session.close()
    for line in lines(have):
        say(line)
    return have
