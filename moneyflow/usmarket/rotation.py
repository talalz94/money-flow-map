"""Rotation among sibling groups (pure): which groups dollars left and which they went to, as the map draws its
arrows (moneyflow.flow.infer_edges, unchanged), from each group's move in its own sigma, the correlation of the
groups' excess step returns, and their net buying pressure. Inferred, never observed.

- Siblings: the rows of a level under a parent (the 11 sectors under the market, or a group's children).
- basis: relative (rel_z: the group's return less its parent's, over that excess's own typical move; the
  default), absolute (z), flow (flow z), or none.
- Left out: Unclassified and "other" pseudo-groups, a group whose top stock carries over 80% of its dollars,
  and one priced under 80% of its weight.
- Correlation: of the groups' excess step returns (each step's return less the parent's): 5-minute steps for
  TODAY and 1H, 30-minute for 1W, whole sessions for 1M; fewer than 8 common steps count as unknown (0.5).
- An edge is flow-confirmed when the source's net buying pressure is negative and the destination's positive:
  drawn solid; dashed when it rests on prices only."""
from __future__ import annotations

from .. import flow, stats

THETA, MAX_EDGES, PER_NODE, MIN_WEIGHT = 0.5, 8, 3, 0.3
BASES = ("relative", "absolute", "flow", "none")
KEY = {"relative": "rel_z", "absolute": "z", "flow": "flow_z"}
DOMINATED, MIN_COVERAGE = 0.8, 0.8
NAN = float("nan")
EXCLUDED_TEXT = {
    "unclassified": "No arrow: not a classified group (Unclassified and \"other\" groups are left out of rotation).",
    "dominated": "No arrow: one stock carries over 80% of its dollars, so its move is that stock's, not the group's.",
    "coverage": "No arrow: under 80% of its weight was priced in this window.",
    "no_value": "No arrow: its move has no yardstick yet (history warming up).",
    "session": "No arrow: outside the regular session prices are thin, so a group's move has no yardstick.",
}


def eligible(rows: list[dict], basis: str) -> tuple[dict[str, float], dict[str, str]]:
    """({id: the basis' value} of the rows that take part, {id: why one is left out})."""
    key = KEY[basis]
    out, left = {}, {}
    for r in rows:
        gid = r["id"]
        if gid.endswith(":00") or gid.endswith("x"):
            left[gid] = "unclassified"
        elif ((r.get("dominance") or {}).get("top1_gross_share") or 0.0) > DOMINATED:
            left[gid] = "dominated"
        elif (r.get("price_coverage") or 0.0) < MIN_COVERAGE:
            left[gid] = "coverage"
        elif r.get(key) is None:
            left[gid] = "no_value"
        else:
            out[gid] = r[key]
    return out, left


def edges(rows: list[dict], basis: str, steps: dict[str, dict], parent: str = "its parent") -> tuple[list[dict], dict]:
    """The arrows among `rows` (group reads, each with id, name, net_usd and the basis' value) and the reason for
    each row without one. `steps`: {id: {step key: excess step return}}; `parent`: what the texts call the parent."""
    if basis == "none" or not rows:
        return [], {}
    z, left = eligible(rows, basis)
    why: dict = {}

    def corr(a, b):
        return stats.corr(steps.get(a) or {}, steps.get(b) or {})
    es = flow.infer_edges(z, corr, theta=THETA, max_edges=MAX_EDGES, per_node=PER_NODE, min_weight=MIN_WEIGHT,
                          why=why)
    by_id = {r["id"]: r for r in rows}
    names = {r["id"]: r.get("name", r["id"]) for r in rows}
    out = []
    for e in es:
        d = e.as_dict()
        src, dst = by_id[e.src], by_id[e.dst]
        d.update(basis=basis, from_net_usd=src.get("net_usd"), to_net_usd=dst.get("net_usd"),
                 flow_confirmed=bool((src.get("net_usd") or 0.0) < 0.0 < (dst.get("net_usd") or 0.0)))
        out.append(d)
    no_edge = {gid: {**{k: v for k, v in r.items() if k in ("code", "z", "partner", "weight", "corr")},
                     "text": no_edge_text(r, names, basis, parent)} for gid, r in why.items()}
    for gid, code in left.items():
        no_edge[gid] = {"code": code, "text": EXCLUDED_TEXT[code]}
    return out, no_edge


def no_edge_text(r: dict, names: dict[str, str], basis: str = "relative", parent: str = "its parent") -> str:
    """The plain-language reason a group has no arrow (the map's codes, this view's words: a price's move rose or
    fell; only net buying pressure, the flow basis, was bought or sold)."""
    nm = lambda i: names.get(i, i)  # noqa: E731
    c, z = r["code"], r.get("z")
    by, vs = f"{z or 0.0:+.1f}", f" against {parent}" if basis == "relative" else ""
    by = "0.0" if float(by) == 0 else by                                  # (never -0.0)
    if c == "neutral":
        return (f"No arrow: it moved {by}σ{vs}, inside ±{r['theta']:g}σ: too small to count as "
                f"dollars moving in or out.")
    if c == "no_counterpart":
        words = ("was sold", "was bought") if basis == "flow" else ("fell", "rose")
        mine, other = words if r["side"] == "out" else words[::-1]
        return (f"No arrow: it {mine}{vs} ({by}σ), but no group at this level {other} by {r['theta']:g}σ or more to "
                f"pair it with.")
    if c == "co_moved":
        return (f"No arrow: its best match, {nm(r['partner'])}, moved in step with it (ρ {r['corr']:+.2f}). "
                f"Groups that move together are not a rotation, so the arrow would weigh only {r['weight']:.2f} "
                f"(minimum {r['min_weight']:g}).")
    return (f"No arrow: its strongest possible arrow ({'to' if z < 0 else 'from'} {nm(r['partner'])}) weighs "
            f"{r['weight']:.2f}, under the {r['min_weight']:g} minimum.")


def book_steps(book, tree, weights, prev_close, groups: list[int], parent: int, k0: int, k1: int,
               step: int = 1, reg: bool = True) -> dict[int, dict[int, float]]:
    """Each group's (and the parent's) index steps over buckets [k0, k1) of a book: `step` buckets a step (1: 5
    minutes, 6: 30 minutes, 0: the whole window), each member's price carried while it does not trade and weighted
    as the index weights it; a regular session's window (`reg`) from the open, and any other from its first bucket,
    starts at the previous close. {group: {step: return}}."""
    if k1 <= k0:
        return {g: {} for g in groups + [parent]}
    span = (k1 - k0) if step <= 0 else step
    nsteps = (k1 - k0 + span - 1) // span
    want = set(groups)
    acc = {g: [[0.0, 0.0] for _ in range(nsteps)] for g in groups + [parent]}
    for i in tree.members[parent]:
        w = weights[i] if i < len(weights) and weights[i] and weights[i] > 0 else 0.0
        if w <= 0.0:
            continue
        own = next((a for a in tree.anc[i] if a in want), None)
        last = book.price_at(i, k0 - 1) if k0 > (book.open_k if reg else 0) else NAN
        if last != last:
            last = prev_close[i]
        price = last
        for j in range(nsteps):
            for k in range(k0 + j * span, min(k1, k0 + (j + 1) * span)):
                c = book.c[k][i]
                if c == c and c > 0:
                    price = c
            if last == last and last > 0 and price == price:
                r = price / last - 1.0
                for g in (own, parent):
                    if g is not None:
                        a = acc[g][j]
                        a[0] += w * r
                        a[1] += w
            last = price
    return {g: {j: a[0] / a[1] for j, a in enumerate(rows) if a[1] > 0} for g, rows in acc.items()}


def excess(series: dict, groups: list, parent) -> dict:
    """{group: {key: its step less the parent's}} on the keys both have."""
    ps = series.get(parent) or {}
    return {g: {k: v - ps[k] for k, v in (series.get(g) or {}).items() if k in ps} for g in groups}
