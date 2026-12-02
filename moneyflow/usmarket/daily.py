"""A year of SIP daily bars (split-adjusted) for the universe: 1M's yardsticks (pure, but for fetch()).

The day files hold 22 regular sessions, about one 1M window: its relative volume and its sigma need more. Here,
per stock and session: the close and the dollars traded (v x vw, the whole day as the consolidated tape counts it).
On the current tree, per group: each session's dollars and its return (members' returns weighted as the index is,
those priced on both days). Kept in data/cache/us/daily.bin (the day files' format, the sessions as its rows),
fetched whole weekly (~40 requests at 1,500 stocks) and topped up with each new session (2).

  rvol(g, k)    the last k completed sessions' dollars / the median of the earlier blocks of k (at least 6 of 11)
  returns(g)    the daily returns of the last year (sigma of a month: robust RMS x sqrt k)
  breadth_of(g) as of the last session it holds: members at a 52-week high and low (against the 251 sessions
                before, 200 at least), and the share above their 50-day and 200-day average closes"""
from __future__ import annotations

import datetime as dt
from array import array
from pathlib import Path

from .. import clock
from . import store
from .tree import Tree

NAN = float("nan")
YEAR_DAYS = 370                     # calendar days fetched (about 252 sessions)
MIN_BLOCKS = 6
MAX_BLOCKS = 11


def path(base: Path) -> Path:
    return Path(base) / "daily.bin"


def matrix(bars: dict[str, list[dict]], symbols: list[str]) -> tuple[list[str], dict]:
    """(dates, {"close": [[per symbol] per date], "dollars": [...]}) from 1Day bars by symbol (NaN where none)."""
    by_date: dict[str, dict[str, tuple[float, float]]] = {}
    for sym, bs in bars.items():
        for b in bs:
            d = clock.at(clock.parse_iso(b["t"]), clock.NY).date().isoformat()
            by_date.setdefault(d, {})[sym] = (b["c"], b["v"] * b["vw"])
    dates = sorted(by_date)
    cols = {"close": [], "dollars": []}
    for d in dates:
        row = by_date[d]
        cols["close"].append(array("f", [row.get(s, (NAN, NAN))[0] for s in symbols]))
        cols["dollars"].append(array("f", [row.get(s, (NAN, NAN))[1] for s in symbols]))
    return dates, cols


def merge(old: tuple[dict, dict] | None, dates: list[str], cols: dict, symbols: list[str],
          keep_from: str, only: set | None = None) -> tuple[list[str], dict]:
    """The stored table with newer sessions over it, re-laid on `symbols` (a stock new to the universe is NaN on
    the older sessions until the next whole fetch), sessions before `keep_from` dropped. `only`: the new answer
    replaces these symbols' rows alone (their year fetched again after a split), the others' kept."""
    rows: dict[str, dict[str, tuple[float, float]]] = {}
    if old is not None:
        head, oc = old
        ix = {s: j for j, s in enumerate(head["symbols"])}
        for r, d in enumerate(head.get("dates") or []):
            rows[d] = {s: (oc["close"][r][ix[s]], oc["dollars"][r][ix[s]]) for s in symbols if s in ix}
    if only is not None:
        for d in rows:
            for s in only:
                rows[d].pop(s, None)
    for r, d in enumerate(dates):
        new = {s: (cols["close"][r][j], cols["dollars"][r][j]) for j, s in enumerate(symbols)
               if only is None or s in only}
        rows[d] = {**rows.get(d, {}), **new} if only is not None else new
    keep = sorted(d for d in rows if d >= keep_from)
    out = {"close": [array("f", [rows[d].get(s, (NAN, NAN))[0] for s in symbols]) for d in keep],
           "dollars": [array("f", [rows[d].get(s, (NAN, NAN))[1] for s in symbols]) for d in keep]}
    return keep, out


async def fetch(session, keys, symbols: list[str], start: float, end: float, gate=None, note=None):
    """1Day SIP bars (split-adjusted) for [start, end]: ({symbol: [bar]}, quarantined, failed)."""
    from .sources import alpaca as A
    z = lambda t: clock.iso(t).replace(".000Z", "Z")    # noqa: E731
    return await A.bars(session, keys, symbols, timeframe="1Day", feed="sip", start=z(start), end=z(end),
                        adjustment="split", gate=gate, note=note)


class DailyTable:
    """The daily bars on the current tree: per group, each session's dollars and its weighted return."""

    def __init__(self, tree: Tree, head: dict, cols: dict, sym_index: dict[str, int], weights):
        self.dates = [dt.date.fromisoformat(d) for d in head.get("dates") or []]
        K, G = len(self.dates), len(tree)
        gross = [array("d", [0.0]) * K for _ in range(G)]
        num = [array("d", [0.0]) * K for _ in range(G)]
        den = [array("d", [0.0]) * K for _ in range(G)]
        for j, s in enumerate(head["symbols"]):
            i = sym_index.get(s)
            if i is None:
                continue
            anc = tree.anc[i]
            w = weights[i] if i < len(weights) and weights[i] and weights[i] > 0 else 0.0
            prev = NAN
            for d in range(K):
                c, v = cols["close"][d][j], cols["dollars"][d][j]
                if v == v and v > 0:
                    for a in anc:
                        gross[a][d] += v
                if c == c and c > 0:
                    if prev == prev and w > 0:
                        r = c / prev - 1.0
                        for a in anc:
                            num[a][d] += w * r
                            den[a][d] += w
                    prev = c
        self.gross = gross
        self.ret_day = [array("d", [(num[g][d] / den[g][d]) if den[g][d] > 0 else NAN for d in range(K)])
                        for g in range(G)]
        self.ret = [[r for r in self.ret_day[g] if r == r] for g in range(G)]
        # 52-week highs and lows, moving-average breadth: per group, as of the last session
        acc = [[0, 0, 0, 0, 0, 0] for _ in range(G)]      # priced, at a high, at a low, 50-day n, above, 200-day above
        n200 = [0] * G
        for j, s in enumerate(head["symbols"]):
            i = sym_index.get(s)
            if i is None or K == 0:
                continue
            closes = [cols["close"][d][j] for d in range(K)]
            last = closes[-1]
            if not (last == last and last > 0):
                continue
            valid = [c for c in closes if c == c and c > 0]
            prior = [c for c in closes[-252:-1] if c == c and c > 0]
            for a in tree.anc[i]:
                acc[a][0] += 1
                if len(prior) >= 200:
                    acc[a][1] += int(last >= max(prior))
                    acc[a][2] += int(last <= min(prior))
                if len(valid) >= 50:
                    acc[a][3] += 1
                    acc[a][4] += int(last > sum(valid[-50:]) / 50.0)
                if len(valid) >= 200:
                    n200[a] += 1
                    acc[a][5] += int(last > sum(valid[-200:]) / 200.0)
        self.as_of = self.dates[-1].isoformat() if self.dates else None
        self.breadth = [{"as_of": self.as_of, "priced": a[0], "new_highs": a[1], "new_lows": a[2],
                         "above_50dma_pct": (a[4] / a[3] * 100.0) if a[3] else None,
                         "above_200dma_pct": (a[5] / n200[g] * 100.0) if n200[g] else None}
                        for g, a in enumerate(acc)]

    def __len__(self) -> int:
        return len(self.dates)

    def returns(self, g: int) -> list[float]:
        return self.ret[g]

    def breadth_of(self, g: int) -> dict | None:
        return self.breadth[g] if g < len(self.breadth) and self.breadth[g]["priced"] else None

    def excess(self, g: int, p: int) -> list[float]:
        """g's daily returns less its parent p's, on the sessions both are priced."""
        a, b = self.ret_day[g], self.ret_day[p]
        return [x - y for x, y in zip(a, b) if x == x and y == y]

    def rvol(self, g: int, k: int) -> float | None:
        x = self.gross[g]
        n = len(x)
        if n < k * (MIN_BLOCKS + 1) or k <= 0:
            return None
        last = sum(x[n - k:])
        blocks = [sum(x[n - (b + 2) * k:n - (b + 1) * k]) for b in range(min(MAX_BLOCKS, n // k - 1))]
        blocks = sorted(v for v in blocks if v > 0)
        if len(blocks) < MIN_BLOCKS:
            return None
        m = len(blocks)
        med = blocks[m // 2] if m % 2 else 0.5 * (blocks[m // 2 - 1] + blocks[m // 2])
        return last / med if med > 0 else None


def load(base: Path, tree: Tree, sym_index: dict[str, int], weights) -> DailyTable | None:
    p = path(base)
    if not p.exists():
        return None
    try:
        head, cols = store.read_day(p)
    except store.Corrupt:
        return None
    return DailyTable(tree, head, cols, sym_index, weights)
