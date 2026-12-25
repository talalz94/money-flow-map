"""History tables (pure): the previous sessions' day files re-aggregated with the current tree (a taxonomy change
re-groups history), and the baselines a window is read against.

Per session d and group g: cumulative dollars and net by bucket, and a fixed-weight price index on the regular
session (each member's last regular close against its previous session's close, weights at that close; 1.0 at
the previous close). For a window [k0, k1) of today:
  rvol         today's dollars / the median of the same clock window's over the sessions (at least 3 with
               dollars in it)
  share_usual  the median of the group's share of the market's dollars in that window
  flow z       phi today / the robust RMS of the same window's phi over the sessions (at least 8)
  sigma, z     the robust RMS of the index's return over the same window (at least 8 sessions); z = return / sigma
Robust RMS: the map's (stats.robust_rms: one one-off day capped). Stocks get the same at hourly marks.

1W and 1M add whole regular sessions (span_read): flow z = the window's phi / (the robust RMS of the sessions'
daily phi / sqrt k), an iid approximation (persistent flow makes it understate sigma) from 14 sessions; rvol = the
window's dollars / the median of the earlier blocks of k sessions, each cut at the same clock time on its last
session (at least 3; 1M: a year of daily bars, completed sessions); z = return / (robust RMS of daily index returns
x sqrt k): a year of daily bars from 30 sessions, else the sessions' own from 14."""
from __future__ import annotations

import math
from array import array
from dataclasses import dataclass, field
from itertools import accumulate

from .. import stats
from . import bvc
from .tree import Tree, plus

NAN = float("nan")
MIN_RVOL_DAYS, MIN_Z_DAYS = 3, 8
MIN_SPAN_DAYS, MIN_RVOL_BLOCKS, MIN_DAILY_YEAR = 14, 3, 30


class Rows:
    """Rows of equal width in one contiguous float32 block: rows[g] is a memoryview of row g (indexed as an array)."""
    __slots__ = ("_mv", "_w", "_n")

    def __init__(self, block: array, width: int):
        self._mv, self._w, self._n = memoryview(block), width, (len(block) // width if width else 0)

    def __getitem__(self, g: int):
        if not 0 <= g < self._n:
            raise IndexError(g)
        return self._mv[g * self._w:(g + 1) * self._w]

    def __len__(self) -> int:
        return self._n

    def __iter__(self):
        for g in range(self._n):
            yield self[g]


class Row:
    """A stock's row over buckets [lo, lo + len): indexed by the absolute bucket (before lo: `before`, its value
    there: 0 for a cumulative row, the previous close for a carried price; after it: its last value, carried)."""
    __slots__ = ("_mv", "_lo", "_before")

    def __init__(self, mv, lo: int, before: float):
        self._mv, self._lo, self._before = mv, lo, before

    def __getitem__(self, k: int) -> float:
        j = k - self._lo
        if j < 0:
            return self._before
        n = len(self._mv)
        if j >= n:
            return self._mv[n - 1] if n else self._before
        return self._mv[j]

    def __len__(self) -> int:
        return self._lo + len(self._mv)


class StockRows:
    """symbol -> its Row (None for a stock not in the session's file): the rows in one contiguous float32 block,
    by the tree's stock index."""
    __slots__ = ("_ix", "_rows", "_have", "_lo", "_before")

    def __init__(self, ix: dict, block: array, width: int, have: bytearray, lo: int, before=None):
        self._ix, self._rows, self._have, self._lo, self._before = ix, Rows(block, width), have, lo, before

    def get(self, sym: str, default=None):
        j = self._ix.get(sym)
        if j is None or not self._have[j]:
            return default
        b = self._before[j] if self._before is not None else 0.0
        return Row(self._rows[j], self._lo, b)

    def __contains__(self, sym: str) -> bool:
        j = self._ix.get(sym)
        return j is not None and bool(self._have[j])

    def __bool__(self) -> bool:
        return any(self._have)


class StockVals:
    """symbol -> a stock's value in the session (its previous close, its regular net): an array by the tree's stock
    index, a dict's reads (get, [], in, values, items, len)."""
    __slots__ = ("_ix", "_a", "_have")

    def __init__(self, ix: dict, a: array, have: bytearray):
        self._ix, self._a, self._have = ix, a, have

    def get(self, sym: str, default=None):
        j = self._ix.get(sym)
        return self._a[j] if (j is not None and self._have[j]) else default

    def __getitem__(self, sym: str) -> float:
        j = self._ix.get(sym)
        if j is None or not self._have[j]:
            raise KeyError(sym)
        return self._a[j]

    def __contains__(self, sym: str) -> bool:
        j = self._ix.get(sym)
        return j is not None and bool(self._have[j])

    def __len__(self) -> int:
        return sum(self._have)

    def __bool__(self) -> bool:
        return any(self._have)

    def items(self):
        for s, j in self._ix.items():
            if self._have[j]:
                yield s, self._a[j]

    def values(self):
        for _, v in self.items():
            yield v


@dataclass
class DayAgg:
    """One past session aggregated on the current tree, compact: the groups in contiguous float32 blocks (cum_g[g],
    cum_n[g]: K+1 cumulative dollars and net; idx[g]: K index values of the regular session), each stock's rows over
    its regular session only (stock_cum: cumulative dollars, stock_px: its carried regular closes, the previous
    close before 09:30), its previous close and regular net by symbol."""
    date: object
    close_k: int                                    # the regular close bucket (the auction bucket)
    cum_g: Rows = None
    cum_n: Rows = None
    idx: Rows = None
    stock_cum: StockRows = None
    stock_px: StockRows = None
    stock_prev: StockVals = None
    stock_net: StockVals = None
    ext: bool = False                               # it holds the pre- and post-market too
    late_k: int = 192                               # the late session's end bucket


def traded(gs, ns) -> tuple[list, list]:
    """A stock's dollars and net by bucket, 0 where it did not trade (NaN > 0 is false)."""
    return [g if g > 0 else 0.0 for g in gs], [n if g > 0 and n == n else 0.0 for g, n in zip(gs, ns)]


def cumulative(cols: list, K: int) -> Rows:
    """Each group's series (None: nothing) as K + 1 cumulative values, from 0."""
    out = array("f", [0.0]) * (len(cols) * (K + 1))
    for g, row in enumerate(cols):
        if row is not None:
            b = g * (K + 1) + 1
            out[b:b + K] = array("f", accumulate(row))
    return Rows(out, K + 1)


def aggregate(head: dict, cols: dict, tree: Tree, sym_index: dict[str, int], weights, prev_close: dict) -> DayAgg:
    """A day file (store.read_day) on the current tree. `sym_index`: symbol -> stock index in the tree;
    `weights[i]`: index weights; `prev_close`: symbol -> the previous session's regular close."""
    import datetime as dt
    date = dt.date.fromisoformat(head["date"])
    K = head["buckets"]
    G = len(tree)
    S = (max(sym_index.values()) + 1) if sym_index else 0
    close_k = bvc.regular_close_k(date)
    lo = bvc.REG_OPEN_K
    R = max(0, min(close_k + 1, K) - lo)            # the regular session's buckets (the auction's included)
    gross, net, num, den = [None] * G, [None] * G, [None] * G, [0.0] * G    # (at the last groups, then rolled up)
    s_cum = array("f", [0.0]) * (S * (R + 1))       # each stock: cumulative regular dollars, from 09:30 (0 there)
    s_px = array("f", [NAN]) * (S * R)              # ...and its carried regular close
    s_prev, s_net = array("d", [NAN]) * S, array("d", [0.0]) * S
    have = bytearray(S)
    for s, gs, ns, cs in zip(head["symbols"], zip(*cols["gross"]), zip(*cols["net"]), zip(*cols["close"])):
        i = sym_index.get(s)                        # (the columns are by bucket: zip(*) gives each stock's own)
        if i is None:
            continue
        have[i], leaf = 1, tree.anc[i][-1]
        gv, nv = traded(gs, ns)
        plus(gross, leaf, gv)
        plus(net, leaf, nv)
        s_cum[i * (R + 1) + 1:(i + 1) * (R + 1)] = array("f", accumulate(gv[lo:lo + R]))
        s_net[i] = sum(nv[lo:lo + R])
        s_prev[i] = last = p0 = prev_close.get(s, NAN)
        px = [last := c if c > 0 else last for c in cs[lo:lo + R]]          # (the close carried; NaN > 0 is false)
        s_px[i * R:(i + 1) * R] = array("f", px)
        w = weights[i] if i < len(weights) else 0.0
        if p0 > 0 and w and w > 0:                  # the index: sum of w * P(k)/P(prev close), per group
            f = w / p0
            plus(num, leaf, [p * f for p in px])
            den[leaf] += w
    for x in (gross, net, num):
        tree.roll_up(x)
    for g, p in tree.up:
        den[p] += den[g]
    ix = array("f", [NAN]) * (G * K)
    for g in range(G):
        if den[g] > 0:                              # (1.0 before 09:30; the close carried after the session)
            row = [x / den[g] for x in num[g]]
            ix[g * K:(g + 1) * K] = array("f", ([1.0] * lo + row + [row[-1] if row else 1.0] * K)[:K])
    agg = DayAgg(date, close_k, ext=bool(head.get("ext")), late_k=bvc.late_end_k(date))
    agg.cum_g, agg.cum_n, agg.idx = cumulative(gross, K), cumulative(net, K), Rows(ix, K)
    agg.stock_cum = StockRows(sym_index, s_cum, R + 1, have, lo)
    agg.stock_px = StockRows(sym_index, s_px, R, have, lo, before=s_prev)
    agg.stock_prev, agg.stock_net = StockVals(sym_index, s_prev, have), StockVals(sym_index, s_net, have)
    return agg


def upto(cum, k0: int, k1: int, frac: float = 1.0) -> float:
    """A cumulative array's sum over buckets [k0, k1), the last bucket counted `frac` of (a window's bucket in
    progress, as far as its data cover it: the baselines then cover what the figures do)."""
    k1 = min(k1, len(cum) - 1)
    if k1 <= k0:
        return 0.0
    if frac >= 1.0:
        return cum[k1] - cum[k0]
    return cum[k1 - 1] - cum[k0] + max(0.0, frac) * (cum[k1] - cum[k1 - 1])


def like(close: int | None, d: "DayAgg", runs: list[tuple[int, int]]) -> list[tuple[int, int]] | None:
    """Today's buckets (runs [k0, k1)) on a past session: the same clock, unless one of the two closed at 13:00 (`close`:
    today's closing auction's bucket). Then its auction stands against the other's, what follows against as long after
    the other's, and a last hour up to it against the other's last hour. None: that session has nothing like it (a day
    in progress at 14:00 against one that was over at 13:00)."""
    if close is None or close == d.close_k:
        return runs
    by, out = d.close_k - close, []
    for k0, k1 in runs:
        if k1 > close and k0 > bvc.REG_OPEN_K:          # up to the close from a point after the open, or after it
            out.append((k0 + by, k1 + by))
            continue
        b = min(k1, close)
        if b > d.close_k:
            return None
        if b > k0:
            out.append((k0, b))
        if k1 > close:
            out.append((d.close_k, k1 + by))
    return out or runs[:1]                              # (a window with nothing in it yet: the same nothing)


def part(cum, runs: list[tuple[int, int]], frac: float = 1.0) -> float:
    """A cumulative array's sum over runs of buckets, the last one's last bucket counted `frac` of."""
    return sum(upto(cum, a, b, frac if j == len(runs) - 1 else 1.0) for j, (a, b) in enumerate(runs))


def index_return(idx, k0: int, k1: int) -> float:
    """The index's return over buckets [k0, k1): from the end of bucket k0-1 (1.0 = the previous close when the
    window starts at the open) to the end of bucket k1-1."""
    a = 1.0 if k0 <= bvc.REG_OPEN_K else idx[k0 - 1]
    b = idx[min(k1, len(idx)) - 1]
    if not (a == a and b == b) or a <= 0:
        return NAN
    return b / a - 1.0


class Tables:
    def __init__(self, tree: Tree, days: list[DayAgg], set_name: str = "sessions with extended hours"):
        self.tree, self.days, self.set_name = tree, days, set_name      # (what read_set's sessions are called)
        self._stock_days: dict[str, tuple] = {}                          # (_stock_yards, asked again each read)

    def __len__(self) -> int:
        return len(self.days)

    def baselines(self, g: int, k0: int, k1: int, frac: float = 1.0, close: int | None = None) -> dict:
        """The previous sessions' figures for group g over the same buckets (the last one `frac` of; `close`: today's
        closing auction's bucket, for a day that closed early: like())."""
        gross, phis, shares, rets = [], [], [], []
        for d in self.days:
            runs = like(close, d, [(k0, k1)])
            if runs is None:
                continue
            gr, ne, mg = part(d.cum_g[g], runs, frac), part(d.cum_n[g], runs, frac), part(d.cum_g[0], runs, frac)
            if gr > 0:
                gross.append(gr)
                phis.append(ne / gr)
                if mg > 0:
                    shares.append(gr / mg)
            r = index_return(d.idx[g], runs[0][0], min(runs[0][1], d.close_k + 1))
            if r == r:
                rets.append(r)
        return {"gross": gross, "phi": phis, "share": shares, "ret": rets, "sessions": len(self.days)}

    def read(self, g: int, k0: int, k1: int, gross_today: float, net_today: float, ret_today: float | None,
             frac: float = 1.0, close: int | None = None) -> dict:
        b = self.baselines(g, k0, k1, frac, close)
        med = _median(b["gross"]) if len(b["gross"]) >= MIN_RVOL_DAYS else None
        phi_t = (net_today / gross_today) if gross_today > 0 else None
        rms_phi = stats.robust_rms(b["phi"]) if len(b["phi"]) >= MIN_Z_DAYS else None
        sig = stats.robust_rms(b["ret"]) if len(b["ret"]) >= MIN_Z_DAYS else None
        return {
            "rvol": (gross_today / med) if med else None,
            "share_usual": _median(b["share"]) if len(b["share"]) >= MIN_RVOL_DAYS else None,
            "flow_z": (phi_t / rms_phi) if (phi_t is not None and rms_phi) else None,
            "flow_sigma_method": f"same clock window, {len(b['phi'])} sessions" if rms_phi else None,
            "sigma_pct": (sig * 100.0) if sig else None,
            "z": (ret_today / sig) if (sig and ret_today is not None and ret_today == ret_today) else None,
            "baseline_sessions": len(b["gross"]),
        }

    def stock_read(self, sym: str, k0: int, k1: int, gross_today: float, ret_today: float | None,
                   frac: float = 1.0, close: int | None = None) -> dict:
        """A stock's rvol and z over the same window (its own day files)."""
        gross, rets = [], []
        for d in self.days:
            cg, runs = d.stock_cum.get(sym), like(close, d, [(k0, k1)])
            if cg is None or runs is None:
                continue
            v = part(cg, runs, frac)
            if v > 0:
                gross.append(v)
            px, p0 = d.stock_px.get(sym), d.stock_prev.get(sym)
            if px is not None:
                a = p0 if runs[0][0] <= bvc.REG_OPEN_K else px[runs[0][0] - 1]
                b = px[min(runs[0][1], d.close_k + 1) - 1]
                if a and a == a and a > 0 and b == b:
                    rets.append(b / a - 1.0)
        med = _median(gross) if len(gross) >= MIN_RVOL_DAYS else None
        sig = stats.robust_rms(rets) if len(rets) >= MIN_Z_DAYS else None
        return {"rvol": (gross_today / med) if med else None,
                "z": (ret_today / sig) if (sig and ret_today is not None) else None,
                "sigma_pct": (sig * 100.0) if sig else None}

    # ── EXT and ALL: the sessions that hold their extended hours ────────────────────────────────
    def read_set(self, g: int, ranges: list[tuple[int, int]], gross_today: float, net_today: float,
                 frac: float = 1.0, close: int | None = None) -> dict:
        """A pre/post-market (or whole-day) window's baselines, from the sessions that hold their extended hours (a
        night's, from the nights before it: night.py):
        rvol (3 or more), the usual share, and flow z (8 or more, and only when 70% or more of them traded in the
        30 minutes before the window's end: thin extended hours otherwise make a yardstick of noise). No price
        z: the extended hours' prices are indicative only."""
        days = [(d, runs) for d in self.days if d.ext and (runs := like(close, d, ranges)) is not None]
        gross, phis, shares, near = [], [], [], 0
        for d, runs in days:
            end = max(k1 for _, k1 in runs) if runs else 0
            gr = ne = mg = 0.0
            for k0, k1 in runs:
                k1d = min(k1, d.late_k)
                if k1d <= k0:
                    continue
                f = frac if k1d == end else 1.0              # (the window's last bucket: as far as today's data)
                gr += upto(d.cum_g[g], k0, k1d, f)
                ne += upto(d.cum_n[g], k0, k1d, f)
                mg += upto(d.cum_g[0], k0, k1d, f)
            e = min(end, d.late_k)
            if e > 0 and d.cum_g[g][e] - d.cum_g[g][max(0, e - 6)] > 0:
                near += 1
            if gr > 0:
                gross.append(gr)
                phis.append(ne / gr)
                if mg > 0:
                    shares.append(gr / mg)
        med = _median(gross) if len(gross) >= MIN_RVOL_DAYS else None
        phi_t = (net_today / gross_today) if gross_today > 0 else None
        ok_near = bool(days) and near / len(days) >= 0.7
        rms_phi = stats.robust_rms(phis) if (len(phis) >= MIN_Z_DAYS and ok_near) else None
        return {"rvol": (gross_today / med) if med else None,
                "share_usual": _median(shares) if len(shares) >= MIN_RVOL_DAYS else None,
                "flow_z": (phi_t / rms_phi) if (phi_t is not None and rms_phi) else None,
                "flow_sigma_method": f"same clock window, {len(phis)} {self.set_name}" if rms_phi else None,
                "sigma_pct": None, "z": None, "baseline_sessions": len(gross)}

    # ── 1W / 1M: whole regular sessions ─────────────────────────────────────────────────────────
    @staticmethod
    def day_reg(d: DayAgg, g: int, k1: int | None = None, frac: float = 1.0,
                close: int | None = None) -> tuple[float, float, float]:
        """A session's regular totals for group g, to bucket k1 (default: its close, the auction included; the last
        bucket `frac` of when cut at k1; `close`: k1's own day's, when it closed early: like()): (dollars, net, the
        index's return)."""
        if k1 is not None and close is not None and close != d.close_k:
            runs = like(close, d, [(bvc.REG_OPEN_K, k1)]) or [(bvc.REG_OPEN_K, d.close_k + 1)]
            return (part(d.cum_g[g], runs, frac), part(d.cum_n[g], runs, frac),
                    index_return(d.idx[g], bvc.REG_OPEN_K, runs[0][1]))
        end = d.close_k + 1 if k1 is None else min(k1, d.close_k + 1)
        end = min(end, len(d.cum_g[g]) - 1)
        f = frac if (k1 is not None and end == k1) else 1.0
        gr = upto(d.cum_g[g], bvc.REG_OPEN_K, end, f)
        ne = upto(d.cum_n[g], bvc.REG_OPEN_K, end, f)
        return gr, ne, index_return(d.idx[g], bvc.REG_OPEN_K, end)

    def _blocks(self, first, k: int, k1_last: int, value) -> list[float]:
        """The earlier blocks of k sessions before `first`, newest first, each summed by value(day, k1): its
        newest session cut at k1_last (the window's own last session may be in progress), the others whole."""
        before = [d for d in self.days if first is None or d.date < first][::-1]
        out = []
        for b in range(len(before) // k):
            blk = before[b * k:(b + 1) * k]
            out.append(value(blk[0], k1_last) + sum(value(d, None) for d in blk[1:]))
        return out

    def span_read(self, g: int, first, k: int, k1_last: int, gross_w: float, net_w: float, ret_w: float | None,
                  daily=None, frac: float = 1.0, close: int | None = None) -> dict:
        """Group g's 1W / 1M baselines. `first`: the window's first session (earlier blocks are before it), `k`:
        its sessions, `k1_last`: the bucket its last session runs to, `daily`: a year of daily bars (daily.py)."""
        phis, rets = [], []
        for d in self.days:
            gr, ne, r = self.day_reg(d, g)
            if gr > 0:
                phis.append(ne / gr)
            if r == r:
                rets.append(r)
        bg = self._blocks(first, k, k1_last, lambda d, k1: self.day_reg(d, g, k1, frac, close)[0])
        bm = self._blocks(first, k, k1_last, lambda d, k1: self.day_reg(d, 0, k1, frac, close)[0])
        out = {"rvol": None, "rvol_basis": None, "share_usual": None, "flow_z": None, "flow_sigma_method": None,
               "sigma_pct": None, "z": None, "baseline_sessions": len(phis)}
        if len(bg) >= MIN_RVOL_BLOCKS:
            med = _median(bg)
            if med:
                out["rvol"] = gross_w / med
                out["rvol_basis"] = f"the {len(bg)} blocks of {k} sessions before it"
            shares = [a / b for a, b in zip(bg, bm) if b > 0]
            if len(shares) >= MIN_RVOL_BLOCKS:
                out["share_usual"] = _median(shares)
        elif daily is not None:
            rv = daily.rvol(g, k)
            if rv is not None:
                out["rvol"], out["rvol_basis"] = rv, f"daily bars: the last {k} completed sessions against the blocks before"
        if len(phis) >= MIN_SPAN_DAYS and gross_w > 0:
            s = stats.robust_rms(phis) / math.sqrt(k)
            if s > 0:
                out["flow_z"] = (net_w / gross_w) / s
                out["flow_sigma_method"] = f"iid approx: daily phi over {len(phis)} sessions / sqrt {k}"
        dr = daily.returns(g) if daily is not None else []
        sig = None
        if len(dr) >= MIN_DAILY_YEAR:
            sig = stats.robust_rms(dr) * math.sqrt(k)
        elif len(rets) >= MIN_SPAN_DAYS:
            sig = stats.robust_rms(rets) * math.sqrt(k)
        if sig:
            out["sigma_pct"] = sig * 100.0
            out["z"] = (ret_w / sig) if (ret_w is not None and ret_w == ret_w) else None
        return out

    # ── rotation: a group against its parent ────────────────────────────────────────────────────
    def rel_read(self, g: int, p: int, k0: int, k1: int, excess: float | None, close: int | None = None) -> float | None:
        """rel_z over a TODAY / 1H window: g's return less its parent p's, over the robust RMS of the same clock
        window's excess on the sessions (at least 8)."""
        if excess is None or excess != excess:
            return None
        xs = []
        for d in self.days:
            runs = like(close, d, [(k0, k1)])
            if runs is None:
                continue
            k0d, k1d = runs[0][0], min(runs[0][1], d.close_k + 1)
            a, b = index_return(d.idx[g], k0d, k1d), index_return(d.idx[p], k0d, k1d)
            if a == a and b == b:
                xs.append(a - b)
        if len(xs) < MIN_Z_DAYS:
            return None
        s = stats.robust_rms(xs)
        return excess / s if s > 0 else None

    def rel_span(self, g: int, p: int, k: int, excess: float | None, daily=None) -> float | None:
        """rel_z over a 1W / 1M window: the excess over the robust RMS of daily excess returns x sqrt k (a year of
        daily bars from 30, else the sessions' own from 14)."""
        if excess is None or excess != excess:
            return None
        xs = daily.excess(g, p) if daily is not None else []
        if len(xs) < MIN_DAILY_YEAR:
            xs = []
            for d in self.days:
                a, b = self.day_reg(d, g)[2], self.day_reg(d, p)[2]
                if a == a and b == b:
                    xs.append(a - b)
            if len(xs) < MIN_SPAN_DAYS:
                return None
        s = stats.robust_rms(xs) * math.sqrt(k)
        return excess / s if s > 0 else None

    def span_steps(self, g: int, dates, step: int) -> dict:
        """Group g's index steps over the window's history sessions: `step` buckets each (6: 30 minutes), or a
        whole session's return when step is 0. Keys (date, j)."""
        out = {}
        for d in self.days:
            if d.date not in dates:
                continue
            idx = d.idx[g]
            if step <= 0:
                r = index_return(idx, bvc.REG_OPEN_K, d.close_k + 1)
                if r == r:
                    out[(d.date, 0)] = r
                continue
            prev = 1.0                                            # (the index at the previous close)
            for j, k in enumerate(range(bvc.REG_OPEN_K, d.close_k + 1, step)):
                end = min(k + step, d.close_k + 1) - 1
                v = idx[end]
                if v == v and prev == prev and prev > 0:
                    out[(d.date, j)] = v / prev - 1.0
                prev = v
        return out

    @staticmethod
    def _stock_gross(d: DayAgg, sym: str, k1: int | None = None, frac: float = 1.0, close: int | None = None) -> float:
        """A stock's regular dollars of a session, cut as day_reg cuts a group's."""
        cg = d.stock_cum.get(sym)
        if cg is None:
            return 0.0
        if k1 is not None and close is not None and close != d.close_k:
            return part(cg, like(close, d, [(bvc.REG_OPEN_K, k1)]) or [(bvc.REG_OPEN_K, d.close_k + 1)], frac)
        end = d.close_k + 1 if k1 is None else min(k1, d.close_k + 1)
        return upto(cg, bvc.REG_OPEN_K, end, frac if (k1 is not None and end == k1) else 1.0)

    def _stock_yards(self, sym: str) -> tuple[float | None, float | None]:
        """A stock's day: the robust RMS of its daily returns and of its daily phi (None: under 14 sessions)."""
        if sym not in self._stock_days:
            rets, phis = [], []
            for d in self.days:
                px, p0 = d.stock_px.get(sym), d.stock_prev.get(sym)
                if px is not None and p0 and p0 == p0 and p0 > 0:
                    c = px[d.close_k]
                    if c == c and c > 0:
                        rets.append(c / p0 - 1.0)
                gr = self._stock_gross(d, sym)
                if gr > 0:
                    phis.append(d.stock_net.get(sym, 0.0) / gr)
            self._stock_days[sym] = tuple(stats.robust_rms(x) if len(x) >= MIN_SPAN_DAYS else None for x in (rets, phis))
        return self._stock_days[sym]

    def stock_span_read(self, sym: str, first, k: int, k1_last: int, gross_w: float, net_w: float,
                        ret_w: float | None, frac: float = 1.0, close: int | None = None) -> dict:
        """A stock's 1W / 1M rvol (its earlier blocks), flow z (its daily phi, iid) and z (its daily returns x
        sqrt k), each from 14 sessions."""
        bg = self._blocks(first, k, k1_last, lambda d, k1: self._stock_gross(d, sym, k1, frac, close))
        med = _median(bg) if len(bg) >= MIN_RVOL_BLOCKS else None
        day, day_phi = self._stock_yards(sym)
        sig = None if day is None else day * math.sqrt(k)
        fs = 0.0 if day_phi is None else day_phi / math.sqrt(k)
        return {"rvol": (gross_w / med) if med else None,
                "z": (ret_w / sig) if (sig and ret_w is not None) else None,
                "sigma_pct": (sig * 100.0) if sig else None,
                "flow_z": ((net_w / gross_w) / fs) if (fs > 0 and gross_w > 0) else None}


def _median(xs: list[float]) -> float | None:
    if not xs:
        return None
    s = sorted(xs)
    n = len(s)
    return s[n // 2] if n % 2 else 0.5 * (s[n // 2 - 1] + s[n // 2])


def u_profile(days_returns: list[list[float]]) -> list[float]:
    """The market's time-of-day profile of the regular session: per bucket, the median over the sessions of the
    cross-section's |r| / s, smoothed and scaled to RMS 1 (bvc.smooth_normalise). `days_returns[d][slot]`: the
    cross-sectional median |r|/s of session d's slot."""
    if not days_returns:
        return bvc.generic_u()
    n = len(days_returns[0])
    med = [(_median([d[s] for d in days_returns if d[s] == d[s]]) or 0.0) for s in range(n)]
    if not any(med):
        return bvc.generic_u(n)
    return bvc.smooth_normalise(med)
