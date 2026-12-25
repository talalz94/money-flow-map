"""Today's book (pure): every stock's 5-minute buckets of the day session (04:00-20:00, 192), each with its open,
close, dollars traded and net buying pressure, and a state:

  PENDING   nothing yet
  EST       the live lane's estimate (IEX dollars scaled to the whole market; "LIVE est.")
  SIP       the confirmed lane's full-market bar (SIP, every venue, 16-21 minutes late)
  SIP_ZERO  the confirmed lane covered the bucket and the stock had no bar: it did not trade (0 dollars)
  UNKNOWN   the confirmed fetch for it failed (never taken as 0)

An estimate never overwrites SIP; SIP replaces an estimate and leaves nothing of it; a re-read overwrites (late
prints). Each change adds its difference to the stock's groups (tree.Sums per bucket), so a group's figures are
always the sum of its members'. Columns are bucket-major arrays (no Instrument per stock)."""
from __future__ import annotations

import datetime as dt
import math
from array import array
from operator import add

from . import bvc
from .tree import Sums, Tree

PENDING, EST, SIP, SIP_ZERO, UNKNOWN = 0, 1, 2, 3, 4
NAN = float("nan")
FIELDS = ("gross", "net", "est", "net_est", "auction")      # est, net_est: the estimated part


class TodayBook:
    K = bvc.DAY_BUCKETS             # its buckets (the night session's book has its own clock: night.NightBook)
    open_k = bvc.REG_OPEN_K         # a window that starts at or before this bucket is measured from the last close

    def __init__(self, trade_date: dt.date, tree: Tree, n: int, sums: bool = True):
        """`sums=False`: no group sums (a history session built only to be written to its day file)."""
        self.date, self.tree, self.n = trade_date, tree, n
        K = self.K
        # (float32, as the day files keep them: half the memory of doubles; the group sums stay doubles)
        self.o = [array("f", [NAN]) * n for _ in range(K)]
        self.c = [array("f", [NAN]) * n for _ in range(K)]
        self.gross = [array("f", [0.0]) * n for _ in range(K)]
        self.net = [array("f", [0.0]) * n for _ in range(K)]
        self.sig = [array("f", [0.0]) * n for _ in range(K)]        # the sigma5 each bucket's net was measured by
        self.state = [bytearray(n) for _ in range(K)]
        self.groups = [Sums(tree, FIELDS) for _ in range(K)] if sums else None    # per-bucket group sums
        self.auction_k, self.segs = self.closing_k(), self.segments()
        self.gen = 0

    # ── its clock ─────────────────────────────────────────────────────────────────
    def bucket_of(self, ts: float) -> int | None:
        return bvc.bucket_of(ts, self.date)

    def segments(self) -> list[str | None]:
        """Each bucket's segment (asked twice a bar: worked out once)."""
        return [bvc.segment(self.date, k) for k in range(self.K)]

    def closing_k(self) -> int:
        """The closing auction's bucket (-1: none)."""
        return bvc.regular_close_k(self.date)

    def regroup(self, tree: Tree) -> "TodayBook":
        """The same buckets on another tree (a new classification of the same stocks, in the same order): a new
        book sharing this one's per-stock columns (this one is not used after), its group sums rebuilt."""
        nb = object.__new__(type(self))
        nb.__dict__.update(self.__dict__)
        nb.tree = tree
        nb.sum_groups()
        nb.gen = self.gen + 1
        return nb

    def over(self, k0: int, k1: int) -> "TodayBook":
        """A copy to write on in buckets [k0, k1), this book left as it is (the other buckets are shared)."""
        nb = object.__new__(type(self))
        nb.__dict__.update(self.__dict__)
        for name in ("o", "c", "gross", "net", "sig", "state", "groups"):
            cols = list(getattr(self, name))
            cols[k0:k1] = [x.copy() if isinstance(x, Sums) else x[:] for x in cols[k0:k1]]
            setattr(nb, name, cols)
        return nb

    def sum_groups(self) -> None:
        """Every bucket's group sums, from the stocks' columns (what adding each change gives): at the stocks' last
        groups, then rolled up."""
        leaf, up, self.groups = [a[-1] for a in self.tree.anc], self.tree.up, []
        for k in range(self.K):
            sums = Sums(self.tree, FIELDS)
            G, N, E, NE, A = (sums.f[f] for f in FIELDS)
            auction = k == self.auction_k
            for st, g, n, a in zip(self.state[k], self.gross[k], self.net[k], leaf):
                if g > 0 and (st == SIP or st == EST):
                    G[a] += g
                    N[a] += n
                    if st == EST:
                        E[a] += g
                        NE[a] += n
                    if auction:
                        A[a] += g
            for g, p in up:
                if G[g]:
                    G[p] += G[g]
                    N[p] += N[g]
                    E[p] += E[g]
                    NE[p] += NE[g]
                    A[p] += A[g]
            self.groups.append(sums)

    # ── reading ──────────────────────────────────────────────────────────────────────────────────
    def last_close(self, i: int, k: int) -> tuple[float | None, int | None]:
        """The stock's last close before bucket k in the same segment within 30 minutes (the gap rule)."""
        segs = self.segs
        for j in range(k - 1, max(-1, k - 1 - bvc.SEGMENT_GAP_S // bvc.BUCKET_S), -1):
            if segs[j] != segs[k]:
                break
            c = self.c[j][i]
            if c == c:
                return c, j
        return None, None

    def price_at(self, i: int, k: int, lo: int = 0) -> float:
        """The stock's last close at or before bucket k today, from bucket lo on (NaN if none: a regular-session
        window from 09:30, never a pre-market print). The closing auction's bucket gives its first print, the
        cross: its close is the last post-market trade before 16:05 (a move on after-hours news booked to the
        session)."""
        ak = self.auction_k
        for j in range(k, lo - 1, -1):
            if j == ak:
                c = self.o[j][i]
                if c == c and c > 0:
                    return c
            c = self.c[j][i]
            if c == c:
                return c
        return NAN

    # ── writing ──────────────────────────────────────────────────────────────────────────────────
    def apply(self, i: int, k: int, o: float, c: float, dollars: float, lane: str, sigma5: float,
              est_dollars: float = 0.0) -> bool:
        """One bucket's bar for stock i: lane "sip" (confirmed; dollars = its own) or "live" (an estimate:
        `dollars` the scaled estimate). Returns False when it changes nothing (an estimate over SIP)."""
        st0 = self.state[k][i]
        if lane == "live" and st0 in (SIP, SIP_ZERO):
            return False
        self.o[k][i], self.c[k][i] = o, c
        new_state = SIP if lane == "sip" else EST
        self._set(i, k, dollars, new_state, sigma5)
        # The next bucket's return is against this close: it is measured again, unless it was loaded from a day
        # file (which keeps no sigma: its net stays as written, as 09:30's when the pre-market is merged in later).
        nxt = k + 1
        if nxt < self.K and self.state[nxt][i] in (EST, SIP) and self.sig[nxt][i] > 0:
            self._set(i, nxt, self.gross[nxt][i], self.state[nxt][i], None)
        return True

    def zero(self, i: int, k: int) -> None:
        """The confirmed lane covered bucket k and stock i had no bar: no trade."""
        st = self.state[k][i]
        if st in (PENDING, UNKNOWN):                # (nothing booked there: its state alone changes)
            self.state[k][i] = SIP_ZERO
            self.gen += 1
        elif st != SIP_ZERO:
            self.o[k][i] = self.c[k][i] = NAN
            self._set(i, k, 0.0, SIP_ZERO, None)

    def unknown(self, i: int, k: int) -> None:
        """The confirmed fetch for this bucket failed: unknown, never 0 (an estimate stays as it was)."""
        if self.state[k][i] in (PENDING,):
            self.state[k][i] = UNKNOWN

    def _set(self, i: int, k: int, dollars: float, state: int, sigma5: float | None) -> None:
        g0, n0, st0 = self.gross[k][i], self.net[k][i], self.state[k][i]
        auction = k == self.auction_k
        if sigma5 is None:
            sigma5 = self.sig[k][i]
        else:
            self.sig[k][i] = sigma5
        net = 0.0
        if state in (EST, SIP) and dollars > 0:
            prev_c, prev_k = self.last_close(i, k)
            o, c = self.o[k][i], self.c[k][i]
            r = bvc.bucket_return(o, c, prev_c, prev_k, k, True) if (o == o and c == c) else 0.0
            net = bvc.net_flow(dollars, r, sigma5, auction)
        self.gross[k][i], self.net[k][i], self.state[k][i] = dollars, net, state
        dollars, net = self.gross[k][i], self.net[k][i]             # (as stored: the sums move by the same)
        if self.groups is not None:
            est0 = g0 if st0 == EST else 0.0
            est1 = dollars if state == EST else 0.0
            ne0 = n0 if st0 == EST else 0.0
            ne1 = net if state == EST else 0.0
            auc0 = g0 if (auction and st0 in (EST, SIP)) else 0.0
            auc1 = dollars if (auction and state in (EST, SIP)) else 0.0
            self.groups[k].add(i, gross=dollars - g0, net=net - n0, est=est1 - est0, net_est=ne1 - ne0,
                               auction=auc1 - auc0)
        self.gen += 1

    # ── sums ─────────────────────────────────────────────────────────────────────────────────────
    def window(self, k0: int, k1: int, g: int, keep=None) -> dict:
        """Group g's sums over buckets [k0, k1) (`keep(k)`: only those buckets)."""
        out = {f: 0.0 for f in FIELDS}
        for k in range(max(0, k0), min(self.K, k1)):
            if keep is not None and not keep(k):
                continue
            col = self.groups[k].f
            for f in FIELDS:
                out[f] += col[f][g]
        return out

    def stock_sums(self, k0: int, k1: int, keep=None) -> list[dict]:
        """Every stock's sums over buckets [k0, k1) (`keep(k)`: only those buckets), and whether one of them is
        unknown: a bucket at a time over all the stocks (stock by stock, 1,500 of them took 0.4 s a read)."""
        gross, net, est, net_est = ([0.0] * self.n for _ in range(4))
        unknown = [False] * self.n
        for k in range(max(0, k0), min(self.K, k1)):
            if keep is not None and not keep(k):
                continue
            g, n, state = self.gross[k], self.net[k], self.state[k]
            gross, net = list(map(add, gross, g)), list(map(add, net, n))
            i = state.find(EST)
            while i >= 0:
                est[i] += g[i]
                net_est[i] += n[i]
                i = state.find(EST, i + 1)
            i = state.find(UNKNOWN)
            while i >= 0:
                unknown[i] = True
                i = state.find(UNKNOWN, i + 1)
        return [{"gross": a, "net": b, "est": c, "net_est": d, "unknown": u}
                for a, b, c, d, u in zip(gross, net, est, net_est, unknown)]


def phi(net: float, gross: float) -> float | None:
    """Net as a share of the dollars traded, in [-1, 1] (None without dollars)."""
    return None if gross <= 0 else max(-1.0, min(1.0, net / gross))


def sqrt_elapsed(now: float, bucket_start: float) -> float:
    return math.sqrt(max(0.0, min(1.0, (now - bucket_start) / bvc.BUCKET_S)))
