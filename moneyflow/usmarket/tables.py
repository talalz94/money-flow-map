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
Robust RMS: the map's (stats.robust_rms: one one-off day capped). Stocks get the same at hourly marks."""
from __future__ import annotations

import math
from array import array
from dataclasses import dataclass, field

from .. import stats
from . import bvc
from .tree import Tree

NAN = float("nan")
MIN_RVOL_DAYS, MIN_Z_DAYS = 3, 8


@dataclass
class DayAgg:
    """One past session aggregated on the current tree."""
    date: object
    close_k: int                                    # the regular close bucket (the auction bucket)
    cum_g: list = field(default_factory=list)       # [g] -> array('d') of K+1 cumulative dollars
    cum_n: list = field(default_factory=list)       # [g] -> array('d') of K+1 cumulative net
    idx: list = field(default_factory=list)         # [g] -> array('d') of K index values (regular session)
    stock_cum: dict = field(default_factory=dict)   # symbol -> array('d') of K+1 cumulative dollars (hourly use)
    stock_px: dict = field(default_factory=dict)    # symbol -> array('d') of K carried regular closes
    stock_prev: dict = field(default_factory=dict)  # symbol -> the previous session's regular close


def aggregate(head: dict, cols: dict, tree: Tree, sym_index: dict[str, int], weights, prev_close: dict) -> DayAgg:
    """A day file (store.read_day) on the current tree. `sym_index`: symbol -> stock index in the tree;
    `weights[i]`: index weights; `prev_close`: symbol -> the previous session's regular close."""
    import datetime as dt
    date = dt.date.fromisoformat(head["date"])
    K = head["buckets"]
    G = len(tree)
    close_k = bvc.regular_close_k(date)
    syms = head["symbols"]
    gross_b = [array("d", [0.0]) * G for _ in range(K)]
    net_b = [array("d", [0.0]) * G for _ in range(K)]
    agg = DayAgg(date, close_k)
    num = [array("d", [0.0]) * G for _ in range(K)]
    den = array("d", [0.0]) * G
    priced = []
    for j, s in enumerate(syms):
        i = sym_index.get(s)
        if i is None:
            continue
        anc = tree.anc[i]
        cg = array("d", [0.0]) * (K + 1)
        px = array("d", [NAN]) * K
        last = prev_close.get(s, NAN)
        run = 0.0
        for k in range(K):
            g = cols["gross"][k][j]
            n = cols["net"][k][j]
            if g == g and g > 0:
                run += g
                for a in anc:
                    gross_b[k][a] += g
                    if n == n:
                        net_b[k][a] += n
            cg[k + 1] = run
            c = cols["close"][k][j]
            if bvc.REG_OPEN_K <= k <= close_k and c == c and c > 0:
                last = c
            px[k] = last
        agg.stock_cum[s] = cg
        agg.stock_px[s] = px
        agg.stock_prev[s] = prev_close.get(s, NAN)
        p0 = prev_close.get(s)
        w = weights[i] if i < len(weights) else 0.0
        if p0 and p0 > 0 and w and w > 0:
            priced.append((anc, w, p0, px))
            for a in anc:
                den[a] += w
    for anc, w, p0, px in priced:                    # the index: sum of w * P(k)/P(prev close), per group
        for k in range(K):
            p = px[k]
            r = (p / p0) if p == p else 1.0
            for a in anc:
                num[k][a] += w * r
    for g in range(G):
        cgs, cns = array("d", [0.0]) * (K + 1), array("d", [0.0]) * (K + 1)
        rg = rn = 0.0
        for k in range(K):
            rg += gross_b[k][g]
            rn += net_b[k][g]
            cgs[k + 1], cns[k + 1] = rg, rn
        agg.cum_g.append(cgs)
        agg.cum_n.append(cns)
        agg.idx.append(array("d", [(num[k][g] / den[g]) if den[g] > 0 else NAN for k in range(K)]))
    return agg


def index_return(idx, k0: int, k1: int) -> float:
    """The index's return over buckets [k0, k1): from the end of bucket k0-1 (1.0 = the previous close when the
    window starts at the open) to the end of bucket k1-1."""
    a = 1.0 if k0 <= bvc.REG_OPEN_K else idx[k0 - 1]
    b = idx[min(k1, len(idx)) - 1]
    if not (a == a and b == b) or a <= 0:
        return NAN
    return b / a - 1.0


class Tables:
    def __init__(self, tree: Tree, days: list[DayAgg]):
        self.tree, self.days = tree, days

    def __len__(self) -> int:
        return len(self.days)

    def _window(self, d: DayAgg, g: int, k0: int, k1: int) -> tuple[float, float]:
        cg, cn = d.cum_g[g], d.cum_n[g]
        k1 = min(k1, len(cg) - 1)
        return cg[k1] - cg[k0], cn[k1] - cn[k0]

    def baselines(self, g: int, k0: int, k1: int) -> dict:
        """The previous sessions' figures for group g over the same buckets."""
        gross, phis, shares, rets = [], [], [], []
        for d in self.days:
            gr, ne = self._window(d, g, k0, k1)
            mg, _ = self._window(d, 0, k0, k1)
            if gr > 0:
                gross.append(gr)
                phis.append(ne / gr)
                if mg > 0:
                    shares.append(gr / mg)
            r = index_return(d.idx[g], k0, min(k1, d.close_k + 1))
            if r == r:
                rets.append(r)
        return {"gross": gross, "phi": phis, "share": shares, "ret": rets, "sessions": len(self.days)}

    def read(self, g: int, k0: int, k1: int, gross_today: float, net_today: float, ret_today: float | None) -> dict:
        b = self.baselines(g, k0, k1)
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

    def stock_read(self, sym: str, k0: int, k1: int, gross_today: float, ret_today: float | None) -> dict:
        """A stock's rvol and z over the same window (its own day files)."""
        gross, rets = [], []
        for d in self.days:
            cg = d.stock_cum.get(sym)
            if cg is None:
                continue
            kk = min(k1, len(cg) - 1)
            if cg[kk] - cg[k0] > 0:
                gross.append(cg[kk] - cg[k0])
            px, p0 = d.stock_px.get(sym), d.stock_prev.get(sym)
            if px is not None:
                a = p0 if k0 <= bvc.REG_OPEN_K else px[k0 - 1]
                b = px[min(k1, d.close_k + 1) - 1]
                if a and a == a and a > 0 and b == b:
                    rets.append(b / a - 1.0)
        med = _median(gross) if len(gross) >= MIN_RVOL_DAYS else None
        sig = stats.robust_rms(rets) if len(rets) >= MIN_Z_DAYS else None
        return {"rvol": (gross_today / med) if med else None,
                "z": (ret_today / sig) if (sig and ret_today is not None) else None,
                "sigma_pct": (sig * 100.0) if sig else None}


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
