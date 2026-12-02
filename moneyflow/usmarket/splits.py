"""Stock splits, from Alpaca's corporate actions (runtime only: data/cache/us/splits.json; nothing in the repo).

A day file keeps its session's prices as Alpaca's split-adjusted bars had them when they were fetched: a split whose
ex-date comes after that leaves them on the old scale. Read as they are, a 4:1 split read -75% on its ex-date (the
anchor) and in 1W and 1M for a month, and its session's -75% went into the history index, the sigma samples and the
export. So every day file is read through `factor()`: a symbol's prices are divided by the ratio of each split
after the file's session whose ex-date comes after the file was fetched (`fetched_ts` in its header; its time
written, for a file from before that field). Alpaca adjusts its bars for a split by the ex-date's pre-market: a file
fetched from 04:00 New York on the ex-date on is taken as adjusted already.

The daily bars (daily.bin) are fetched again for a stock with such a split (its year, one request), and a Finnhub
share count from before a split is scaled by it (the cap weights)."""
from __future__ import annotations

import datetime as dt
from collections import defaultdict

from . import bvc

TYPES = "forward_split,reverse_split"
PATH = "/v1/corporate-actions"
LOOKBACK_DAYS = 60                  # calendar days of ex-dates asked (the day files' 28 sessions, with room)


def parse(j) -> list[list]:
    """[[symbol, ex_date (ISO), ratio]] from a corporate-actions answer: the ratio is new shares over old (a price on
    the old scale divided by it is on the new: 4 for a 4:1 split, 1/10 for a 1:10 reverse split)."""
    out = []
    ca = (j or {}).get("corporate_actions") if isinstance(j, dict) else None
    if not isinstance(ca, dict):
        return out
    for kind in ("forward_splits", "reverse_splits"):
        for r in ca.get(kind) or []:
            try:
                old, new = float(r["old_rate"]), float(r["new_rate"])
                sym, ex = str(r["symbol"]).upper(), str(r["ex_date"])
                dt.date.fromisoformat(ex)
            except (KeyError, TypeError, ValueError):
                continue
            if old > 0 and new > 0 and abs(new / old - 1.0) > 1e-9:
                out.append([sym, ex, new / old])
    return out


class Splits:
    """The splits known, by symbol: [(ex_date, ratio)], oldest first."""

    def __init__(self, rows: list | None = None):
        self.by_sym: dict[str, list[tuple[dt.date, float]]] = defaultdict(list)
        seen = set()
        for row in rows or []:
            try:
                sym, ex, q = str(row[0]).upper(), dt.date.fromisoformat(str(row[1])), float(row[2])
            except (IndexError, TypeError, ValueError):
                continue
            if q > 0 and (sym, ex) not in seen:
                seen.add((sym, ex))
                self.by_sym[sym].append((ex, q))
        for v in self.by_sym.values():
            v.sort()

    def __bool__(self) -> bool:
        return bool(self.by_sym)

    def factor(self, sym: str, day: dt.date, fetched_ts: float | None, today: dt.date) -> float:
        """What a price of `sym` in the day file of session `day`, fetched at `fetched_ts`, is divided by to be on
        today's scale: the product of the ratios of its splits with day < ex-date <= today that the fetch came
        before (before 04:00 New York on the ex-date: Alpaca had not adjusted for it yet). 1.0 when none."""
        f = 1.0
        for ex, q in self.by_sym.get(sym, ()):
            if day < ex <= today and (fetched_ts is None or fetched_ts < bvc.day_start(ex)):
                f *= q
        return f

    def since(self, sym: str, ts: float | None, today: dt.date) -> float:
        """The product of the ratios of `sym`'s splits with an ex-date after the moment `ts` (its 04:00 New York
        start: a figure fetched before it is on the old scale) and up to today: what a share count from then is
        multiplied by, and a price from then divided by. 1.0 when none (or ts unknown)."""
        if ts is None:
            return 1.0
        f = 1.0
        for ex, q in self.by_sym.get(sym, ()):
            if ex <= today and ts < bvc.day_start(ex):
                f *= q
        return f

    def symbols_after(self, ts: float | None, today: dt.date) -> list[str]:
        """The symbols with a split whose ex-date's 04:00 comes after `ts` (and is not after today)."""
        if ts is None:
            return []
        return sorted(s for s, v in self.by_sym.items() if any(ex <= today and ts < bvc.day_start(ex) for ex, _ in v))


def adjust(head: dict, cols: dict, day: dt.date, fetched_ts: float | None, splits: Splits, today: dt.date) -> int:
    """A day file's close prices on today's scale (in place): each symbol's divided by its factor. The dollars and
    the net (BVC's returns are within the file) need nothing. Returns how many symbols moved."""
    if not splits:
        return 0
    n = 0
    rows = cols.get("close") or []
    by = head.get("fetched_by") or {}
    for j, s in enumerate(head.get("symbols") or []):
        if s not in splits.by_sym:
            continue
        f = splits.factor(s, day, by.get(s, fetched_ts), today)
        if f == 1.0:
            continue
        for r in rows:
            v = r[j]
            if v == v:
                r[j] = v / f
        n += 1
    return n
