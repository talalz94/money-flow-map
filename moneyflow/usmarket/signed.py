"""The sector funds' net from their own trades, in place of the estimate from their bars.

A fund's price follows what it holds, whoever trades the fund: its bars say which way its sector went on volume, not who
bought the fund. Its trades do: each counts as bought when it prints above the last different price, as sold below it (the
tick rule: no quotes needed; crosses, averaged and late prints left out, as in tape.py).

SIP's trades of the regular session, asked for beside the rounds in slices of a few buckets: today's once the confirmed lane
has the bucket, then the newest SESSIONS sessions of history, the flow z's yardstick. The answers are summed and dropped; the
sums, in whole dollars, are kept in data/cache/us/etf/signed/<date>.json (a restart goes on from there)."""
from __future__ import annotations

import datetime as dt
from itertools import accumulate
from pathlib import Path

from .. import clock
from . import bvc, store
from .tape import ASIDE

SESSIONS = 10                   # of history (a flow z needs 8)
SLICE = 6                       # buckets asked for at a time
KEEP = SESSIONS + 6             # day files kept
OPEN = bvc.REG_OPEN_K


class Slice:
    """A day's buckets [day.k, hi), signed as their trades come in: taken into the day only when it is whole."""

    def __init__(self, day: "Day", hi: int):
        self.lo, self.hi = day.k, hi
        t = lambda k: clock.iso(bvc.bucket_start(day.date, k))      # noqa: E731
        self.start, self.end = t(self.lo), t(hi)
        self.ends = [t(k + 1)[:19] for k in range(self.lo, hi)]     # (to the second: as many letters in every time)
        self.net: dict[str, list[float]] = {}
        self.last = dict(day.last)

    def page(self, trades: dict[str, list]) -> None:
        """One answer's trades ({symbol: [trade]}, each symbol's in time order, going on from the page before)."""
        for sym, xs in trades.items():
            net, (last, side) = self.net.setdefault(sym, [0.0] * len(self.ends)), self.last.get(sym, (None, 0))
            j, end = 0, self.ends[0]
            for x in xs or ():
                if x["t"][:19] >= end:
                    j = next((n for n, e in enumerate(self.ends) if x["t"][:19] < e), None)
                    if j is None:
                        break                                       # (at the very end: the next slice's)
                    end = self.ends[j]
                if not ASIDE.isdisjoint(x.get("c") or ()) or x.get("u") in ("canceled", "incorrect"):
                    continue
                p = x["p"]
                if p != last:
                    if last is not None:
                        side = 1 if p > last else -1
                    last = p
                net[j] += side * p * x["s"]
            self.last[sym] = (last, side)


class Day:
    """A session's nets by its trades from 09:30 on, as far as they are in (`k`: the next bucket; the closing auction's is
    nobody's side)."""

    def __init__(self, base: Path, date: dt.date):
        self.date, self.path = date, Path(base) / "signed" / f"{date.isoformat()}.json"
        self.close_k = bvc.regular_close_k(date)
        self.k, self.net = OPEN, {}                                 # {symbol: [whole dollars, by bucket from 09:30]}
        self.last: dict[str, tuple] = {}                            # {symbol: (its last price, the side it was on)}
        self._cum: dict[str, list[float]] = {}
        j = store.read_json(self.path)
        try:
            k, net = int(j["k"]), {str(s): [float(x) for x in xs] for s, xs in j["net"].items()}
            if OPEN < k <= self.close_k and all(len(xs) == k - OPEN for xs in net.values()):
                self.k, self.net = k, net
        except (TypeError, KeyError, ValueError, AttributeError):   # (no file, or not one of these: asked for again)
            pass

    @property
    def whole(self) -> bool:
        return self.k >= self.close_k

    def take(self, got: Slice) -> bool:
        """A slice's nets into the day and its file. False: not the next one any more."""
        if got.lo != self.k:
            return False
        for s in {*self.net, *got.net}:
            row = self.net.setdefault(s, [0.0] * (got.lo - OPEN))
            row += [float(round(x)) for x in got.net.get(s) or [0.0] * len(got.ends)]
        self.k, self.last, self._cum = got.hi, got.last, {}
        self.path.parent.mkdir(parents=True, exist_ok=True)
        store.write_json(self.path, {"k": self.k, "net": {s: [int(x) for x in xs] for s, xs in sorted(self.net.items())}})
        return True

    def cum(self, sym: str) -> list[float] | None:
        """Its net from 09:30 to each bucket's start (0 before, the last one's after it). None: none of its trades."""
        if sym not in self._cum and sym in self.net:
            c = list(accumulate(self.net[sym], initial=0.0))
            self._cum[sym] = [0.0] * OPEN + c + [c[-1]] * (bvc.DAY_BUCKETS - OPEN - len(c) + 1)
        return self._cum.get(sym)


def prune(base: Path, keep: int = KEEP) -> None:
    for p in sorted((Path(base) / "signed").glob("????-??-??.json"))[:-keep]:
        p.unlink(missing_ok=True)
