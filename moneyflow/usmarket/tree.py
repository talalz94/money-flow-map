"""The classification tree (pure): the market, 11 sectors, 25 industry groups, 74 industries, 163 sub-industries
(GICS, fetched at runtime: never committed), and every stock at its deepest known level. Below that level a stock
sits in its parent's "other (approx.)" pseudo-group (id suffix `x`), so each stock has exactly one group at every
level and a change to it is added to its 4 ancestors and the market in O(1) (precomputed ancestor indices).
Unclassified stocks go to `us:sec:00`, always shown with their share.

Ids (opaque to clients): us:mkt, us:sec:<code>, us:igp:<code>, us:ind:<code>, us:sub:<code>, pseudo-groups
ending in x, us:stk:<SYM>."""
from __future__ import annotations

from array import array
from operator import add

LEVELS = ("sector", "industry_group", "industry", "sub_industry")
PREFIX = {"sector": "us:sec:", "industry_group": "us:igp:", "industry": "us:ind:", "sub_industry": "us:sub:"}
CODE_LEN = {"sector": 2, "industry_group": 4, "industry": 6, "sub_industry": 8}
MARKET = "us:mkt"
UNCLASSIFIED = "us:sec:00"


def group_id(level: str, code: str) -> str:
    return PREFIX[level] + code


def path_for(code: str | None) -> tuple[str, str, str, str]:
    """The 4 group ids of a stock classified to `code` (2-8 digits, or None/"" for Unclassified): its known
    levels' own groups, then "other" pseudo-groups under the deepest known one."""
    code = (code or "").strip()
    known = [lv for lv in LEVELS if len(code) >= CODE_LEN[lv]]
    out, parent = [], None
    for lv in LEVELS:
        if lv in known:
            parent = group_id(lv, code[:CODE_LEN[lv]])
        elif parent is None:                        # unclassified: under us:sec:00, "other" all the way down
            parent = UNCLASSIFIED
        else:
            parent = PREFIX[lv] + parent.split(":")[-1].rstrip("x") + "x"
        out.append(parent)
    return tuple(out)


class Tree:
    """Groups by index (0 = the market), each stock's 5 ancestor indices (market, then sector..sub-industry)."""

    def __init__(self, names: dict[str, str], stock_codes: list[str | None]):
        """`names`: group id -> name for the real groups (the taxonomy); `stock_codes`: each stock's code."""
        paths = [path_for(c) for c in stock_codes]
        ids = {MARKET}
        for p in paths:
            ids.update(p)
        ids |= {i for i in names if i != MARKET}
        self.ids = [MARKET] + sorted(i for i in ids if i != MARKET)
        self.index = {g: n for n, g in enumerate(self.ids)}
        self.level = [("market" if g == MARKET else _level_of(g)) for g in self.ids]
        self.parent = [None] * len(self.ids)
        for p in paths:
            prev = MARKET
            for g in p:
                self.parent[self.index[g]] = self.index[prev]
                prev = g
        for g in names:                             # real groups with no stock yet: under their code's parent
            n = self.index.get(g)
            if n is not None and self.parent[n] is None and g != MARKET:
                self.parent[n] = self.index[_parent_id(g)] if _parent_id(g) in self.index else 0
        self.name = [names.get(g) or _pseudo_name(g, names) for g in self.ids]
        self.anc = [array("i", [0] + [self.index[g] for g in p]) for p in paths]
        self.children: list[list[int]] = [[] for _ in self.ids]
        for n, p in enumerate(self.parent):
            if p is not None:
                self.children[p].append(n)
        self.members: list[list[int]] = [[] for _ in self.ids]
        for i, a in enumerate(self.anc):
            for g in a:
                self.members[g].append(i)
        # (group, parent), the children before their parents. A total over many buckets is added up at each stock's
        # last group alone (its sub-industry: anc[i][-1]) and rolled up once: a tenth of the time of adding every
        # bucket of every stock to its five groups
        depth = {lv: n for n, lv in enumerate(("market",) + LEVELS)}
        self.up = sorted(((g, p) for g, p in enumerate(self.parent) if p is not None),
                         key=lambda x: -depth[self.level[x[0]]])

    def __len__(self) -> int:
        return len(self.ids)

    def roll_up(self, cols: list) -> None:
        """`cols[g]`: a series (a list) at the stocks' last groups, None elsewhere. In place: every group's own."""
        for g, p in self.up:
            if cols[g] is not None:
                plus(cols, p, cols[g])


def plus(cols: list, g: int, row: list) -> None:
    """A series added to group g's (None: none yet). A new list each time: a child's can be its parent's too."""
    cols[g] = row if cols[g] is None else list(map(add, cols[g], row))


def _level_of(g: str) -> str:
    return next(lv for lv, p in PREFIX.items() if g.startswith(p))


def _parent_id(g: str) -> str:
    lv = _level_of(g)
    i = LEVELS.index(lv)
    if i == 0:
        return MARKET
    code = g.split(":")[-1].rstrip("x")
    return group_id(LEVELS[i - 1], code[:CODE_LEN[LEVELS[i - 1]]])


def _pseudo_name(g: str, names: dict) -> str:
    if g == MARKET:
        return "US market"
    if g == UNCLASSIFIED:
        return "Unclassified"
    if g.endswith("x"):
        lv = _level_of(g)
        code = g.split(":")[-1].rstrip("x")
        up = next((names[group_id(p, code[:CODE_LEN[p]])] for p in reversed(LEVELS)
                   if len(code) >= CODE_LEN[p] and group_id(p, code[:CODE_LEN[p]]) in names), None)
        return f"{up or 'Unclassified'} · other (approx.)" if lv != "sector" else "Unclassified"
    return g


class Sums:
    """Per-group running sums of named fields (gross, net, est, ...), fed by stock deltas: each delta is added to
    the stock's 5 ancestors. Children add up to their parent by construction."""

    def __init__(self, tree: Tree, fields: tuple[str, ...]):
        self.tree = tree
        self.f = {name: array("d", [0.0]) * len(tree) for name in fields}

    def copy(self) -> "Sums":
        s = Sums(self.tree, ())
        s.f = {name: col[:] for name, col in self.f.items()}
        return s

    def add(self, i: int, **deltas: float) -> None:
        anc = self.tree.anc[i]
        for name, d in deltas.items():
            if d:
                col = self.f[name]
                for g in anc:
                    col[g] += d

    def get(self, name: str, g: int) -> float:
        return self.f[name][g]
