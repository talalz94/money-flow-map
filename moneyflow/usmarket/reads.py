"""A window's figures for each group (pure): dollars traded, net buying pressure and phi, share of the market's
dollars, breadth, concentration, return. Read from today's book over a set of buckets; history-based baselines
(rvol, share_usual, sigma, z, flow z) come from the tables when they exist (None until then: "warming up").

- Return: a fixed-weight index (weights at the previous close: liquidity weights in Phase 1), each member priced
  against its previous regular close, carried while it does not trade; and the equal-weight return beside it.
- Breadth: advancers, decliners, unchanged by the window's return (a dead band of 0.01% before a stock's sigma
  is known), the share of dollars in advancers (up-volume), the share of members with net > 0.
- Concentration: the top 3 by |net| (their share of the group's |net| and of its dollars), the top stock's share
  of dollars, the HHI; `dominated` past 50%; the group without its top stock (ex_top); `thin` at 3 traded
  members or fewer."""
from __future__ import annotations

from . import bvc
from .book import TodayBook, phi

DEAD_BAND = 1e-4


def stock_return(book: TodayBook, i: int, k0: int, k1: int, prev_close: float, reg: bool = False) -> float | None:
    """A stock's return over buckets [k0, k1): its last price by the window's end against its price at the window's
    start. TODAY (REG's from the open, EXT's and ALL's from 04:00) starts at the previous regular close, as the
    history tables' index does (REG never at a pre-market print); a later start (1H, before the open too) at its last
    close before k0 (else the previous close). One that has not traded is unchanged (its start carried). None without
    a previous close. `reg`: a regular-session window, priced from the regular session only (before its first regular
    bucket it read the pre-market's move)."""
    lo = bvc.REG_OPEN_K if reg else 0
    end = book.price_at(i, k1 - 1, lo)
    if end != end:
        end = prev_close
    start = book.price_at(i, k0 - 1, lo) if k0 > (book.open_k if reg else 0) else float("nan")
    if start != start:
        start = prev_close
    if not start or start != start or start <= 0:
        return None
    return end / start - 1.0


def lane_sums(w: dict, lane: str) -> tuple[float, float, float]:
    """(dollars, net, estimated dollars) of a window's sums: the live lane includes the estimate, the confirmed
    lane leaves it out (only SIP)."""
    est = w["est"] if abs(w["est"]) > 1e-9 * max(1.0, abs(w["gross"])) else 0.0   # (the running sums' residue)
    if lane == "confirmed":
        return w["gross"] - est, w["net"] - (w["net_est"] if est else 0.0), 0.0
    return w["gross"], w["net"], est


def stock_rows(book: TodayBook, k0: int, k1: int, prev_close, keep=None, lane: str = "live") -> list[tuple]:
    """Every stock's ({gross, net, est}, return, whether a bucket is unknown) over buckets [k0, k1) (`keep(k)`: the
    session set's buckets only; `prev_close[i]`: its previous regular close). A read of the market needs each stock for
    the market, its group and the labels' shares."""
    out = []
    for i, s in enumerate(book.stock_sums(k0, k1, keep)):
        g, n, e = lane_sums(s, lane)
        out.append(({"gross": g, "net": n, "est": e},
                    stock_return(book, i, k0, k1, prev_close[i], reg=keep is None), s["unknown"]))
    return out


def group_read(book: TodayBook, g: int, k0: int, k1: int, prev_close, weights, symbols, market_gross: float,
               keep=None, lane: str = "live", stocks: list | None = None) -> dict:
    """The figures of group g over buckets [k0, k1) (`keep(k)`: the session set's buckets only). `prev_close[i]`,
    `weights[i]`: each stock's previous regular close and index weight; `symbols[i]`: its symbol; `stocks`: the
    window's stock_rows, where the caller has them."""
    t = book.tree
    sums = book.window(k0, k1, g, keep)
    gross, net, est = lane_sums(sums, lane)
    if stocks is None:
        stocks = stock_rows(book, k0, k1, prev_close, keep, lane)
    return figures(t, g, [(i, *stocks[i][:2]) for i in t.members[g]],
                   {"gross": gross, "net": net, "est": est, "auction": sums["auction"]}, weights, symbols, market_gross)


def span_group(t, g: int, stock_rows: list, weights, symbols, market_gross: float) -> dict:
    """Group g's figures over a 1W / 1M window, from each stock's window totals: `stock_rows[i]` = ({"gross",
    "net", "est"}, return) (the sessions' regular totals, today's included while it runs)."""
    rows = [(i, stock_rows[i][0], stock_rows[i][1]) for i in t.members[g]]
    w = {"gross": sum(sw["gross"] for _, sw, _ in rows), "net": sum(sw["net"] for _, sw, _ in rows),
         "est": sum(sw["est"] for _, sw, _ in rows), "auction": 0.0}
    return figures(t, g, rows, w, weights, symbols, market_gross)


def figures(t, g: int, rows: list, w: dict, weights, symbols, market_gross: float) -> dict:
    """Breadth, concentration and the returns of group g from its members' rows [(i, {gross, net, est}, return)]
    and its totals `w` (gross, net, est, auction)."""
    members = t.members[g]
    traded = [x for x in rows if x[1]["gross"] > 0]
    adv = sum(1 for _, _, r in rows if r is not None and r > DEAD_BAND)
    dec = sum(1 for _, _, r in rows if r is not None and r < -DEAD_BAND)
    unch = sum(1 for _, _, r in rows if r is not None and -DEAD_BAND <= r <= DEAD_BAND)
    up_dollars = sum(sw["gross"] for _, sw, r in rows if r is not None and r > DEAD_BAND)
    net_pos = sum(1 for _, sw, _ in traded if sw["net"] > 0)
    # return: the fixed-weight index (members priced at both ends), and equal weight
    num = den = 0.0
    eq = []
    for i, _, r in rows:
        if r is None:
            continue
        wi = weights[i] if weights[i] and weights[i] > 0 else 0.0
        num += wi * r
        den += wi
        eq.append(r)
    priced_w = den
    total_w = sum((weights[i] or 0.0) for i in members) or 0.0
    # concentration
    abs_net = sum(abs(sw["net"]) for _, sw, _ in traded) or 0.0
    by_net = sorted(traded, key=lambda x: -abs(x[1]["net"]))[:3]
    gross = w["gross"]
    shares = [sw["gross"] / gross for _, sw, _ in traded] if gross > 0 else []
    top1 = max(shares) if shares else 0.0
    top_i = by_net[0][0] if by_net else None
    ex = None
    if top_i is not None and len(traded) > 1:
        tsw = next(sw for i, sw, _ in traded if i == top_i)
        ex = {"net_usd": w["net"] - tsw["net"], "phi": phi(w["net"] - tsw["net"], gross - tsw["gross"])}
    return {
        "id": t.ids[g], "name": t.name[g], "level": t.level[g],
        "parent": None if t.parent[g] is None else t.ids[t.parent[g]],
        "members": len(members), "traded": len(traded),
        "gross_usd": gross, "net_usd": w["net"], "phi": phi(w["net"], gross),
        "est_usd": w["est"], "est_share": (max(0.0, w["est"]) / gross) if gross > 0 else 0.0, "auction_usd": w["auction"],
        "share": (gross / market_gross) if market_gross > 0 else None,
        "ret_pct": (num / den * 100.0) if den > 0 else None,
        "ret_ew_pct": (sum(eq) / len(eq) * 100.0) if eq else None,
        "price_coverage": (priced_w / total_w) if total_w > 0 else None,
        "breadth": {"adv": adv, "dec": dec, "unch": unch,
                    "up_volume_pct": (up_dollars / gross * 100.0) if (gross > 0 and adv + dec + unch) else None,
                    "pct_net_pos": (net_pos / len(traded) * 100.0) if traded else None},
        "top": [{"symbol": symbols[i], "net_usd": sw["net"],
                 "share_of_net": (abs(sw["net"]) / abs_net) if abs_net > 0 else None,
                 "share_of_gross": (sw["gross"] / gross) if gross > 0 else None} for i, sw, _ in by_net],
        "dominance": {"top1_gross_share": top1, "hhi": sum(s * s for s in shares), "dominated": top1 > 0.5,
                      "ex_top": ex},
        "thin": len(traded) <= 3,
    }
