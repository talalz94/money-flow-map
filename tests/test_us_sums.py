"""The tables' sums (tree.roll_up: at the stocks' last groups, then up) against the plain way: every bucket of every
stock added to each of its five groups. Random sessions with what the day files hold: no bar (NaN), no net, stocks of
another universe, no weight, no previous close, a half day."""
import datetime as dt
import math
import random
from array import array

import pytest

from moneyflow.usmarket import book as B, bvc, daily, night, tables, tree as T

NAN = float("nan")
CODES = ["45301020", "45301010", "45102010", "45103010", "4530", "45", "10102020", "10101010", "1010", "40101010",
         "40203010", None, "", "55", "60101010", "6010"]


def _world(seed: int, n: int = 40):
    rnd = random.Random(seed)
    codes = [rnd.choice(CODES) for _ in range(n)]
    names = {T.group_id("sector", "45"): "IT", T.group_id("sector", "20"): "Industrials (no stock)",
             T.group_id("industry_group", "2010"): "Capital goods (no stock)"}
    tr = T.Tree(names, codes)
    syms = [f"S{i}" for i in range(n)]
    order = syms + ["GONE1", "GONE2"]                       # (the file: another order, two stocks no longer followed)
    rnd.shuffle(order)
    ix = {s: i for i, s in enumerate(syms) if i != 3}       # (one stock not in the index)
    return rnd, tr, syms, order, ix


def _cols(rnd, order, K):
    g = [[rnd.choice([NAN, 0.0, rnd.uniform(1e3, 5e7)]) if rnd.random() < .4 else rnd.uniform(1e3, 5e7) for _ in order] for _ in range(K)]
    n = [[NAN if rnd.random() < .05 else rnd.uniform(-1, 1) * (x if x == x else 1e6) for x in row] for row in g]
    c = [[NAN if (rnd.random() < .3 or not x > 0) else rnd.uniform(5, 500) for x in row] for row in g]
    quiet = order.index(rnd.choice(order))                  # (one with no bar at all)
    for k in range(K):
        g[k][quiet], n[k][quiet], c[k][quiet] = NAN, NAN, NAN
    return {f: [array("f", r) for r in x] for f, x in (("gross", g), ("net", n), ("close", c))}


def _near(a, b, what):
    a, b = list(a), list(b)
    assert len(a) == len(b), what
    for k, (x, y) in enumerate(zip(a, b)):
        assert (x != x and y != y) or math.isclose(x, y, rel_tol=2e-6, abs_tol=1e-9 + 1e-7 * abs(y)), (what, k, x, y)


@pytest.mark.parametrize("seed,day", [(1, "2026-12-08"), (2, "2026-11-27"), (3, "2026-12-22")])    # (27 Nov: a half day)
def test_a_sessions_tables_are_the_plain_sums(seed, day):
    rnd, tr, syms, order, ix = _world(seed)
    K, lo, d = bvc.DAY_BUCKETS, bvc.REG_OPEN_K, dt.date.fromisoformat(day)
    cols, close_k = _cols(rnd, order, K), bvc.regular_close_k(d)
    weights = [rnd.choice([0.0, None, rnd.uniform(1, 900)]) if rnd.random() < .3 else rnd.uniform(1, 900) for _ in syms]
    prev = {s: rnd.uniform(5, 500) for s in order if rnd.random() < .85}
    a = tables.aggregate({"date": day, "symbols": order, "buckets": K, "ext": True}, cols, tr, ix, weights, prev)
    G = len(tr)
    gross, net = [[0.0] * K for _ in range(G)], [[0.0] * K for _ in range(G)]
    num, den = [[0.0] * K for _ in range(G)], [0.0] * G
    for j, s in enumerate(order):
        i = ix.get(s)
        if i is None:
            assert s not in a.stock_cum and a.stock_net.get(s) is None
            continue
        last, run, nreg, p0, w = prev.get(s, NAN), 0.0, 0.0, prev.get(s), weights[i]
        priced = bool(p0 and w and w > 0)
        cum, px = a.stock_cum.get(s), a.stock_px.get(s)
        for k in range(K):
            g, n, c = (cols[f][k][j] for f in ("gross", "net", "close"))
            if g == g and g > 0:
                for x in tr.anc[i]:
                    gross[x][k] += g
                    net[x][k] += n if n == n else 0.0
                if lo <= k <= close_k:
                    run, nreg = run + g, nreg + (n if n == n else 0.0)
            if lo <= k <= close_k and c == c and c > 0:
                last = c
            if lo <= k <= close_k:
                _near([cum[k + 1], px[k]], [run, last], (s, k))
            if priced:
                for x in tr.anc[i]:
                    num[x][k] += w * (last / p0 if k >= lo else 1.0)
        if priced:
            for x in tr.anc[i]:
                den[x] += w
        _near([a.stock_net[s], a.stock_prev[s]], [nreg, prev.get(s, NAN)], s)
    assert any(den) and any(x == 0.0 for x in den)
    for g in range(G):
        for rows, plain in ((a.cum_g, gross), (a.cum_n, net)):
            run, want = 0.0, [0.0]
            for x in plain[g]:
                run += x
                want.append(run)
            assert all(abs(x - y) <= 1e-6 * max(1.0, sum(gross[g])) for x, y in zip(rows[g], want)) and len(rows[g]) == K + 1
        _near(a.idx[g], [num[g][k] / den[g] if den[g] else NAN for k in range(K)], ("index", tr.ids[g]))


def test_a_nights_table_and_a_books_sums_are_the_plain_sums():
    rnd, tr, syms, order, ix = _world(7)
    cols = _cols(rnd, order, night.K)
    a = night.aggregate({"date": "2026-12-23", "symbols": order, "buckets": night.K}, cols, tr, ix)
    from moneyflow.usmarket.service import _load_day_into
    bk = night.NightBook(dt.date(2026, 12, 23), tr, len(syms))
    _load_day_into(bk, {"symbols": order, "buckets": night.K}, cols, ix)
    for g in range(len(tr)):
        want = [sum(x for j, s in enumerate(order) if s in ix and g in tr.anc[ix[s]]
                    and (x := cols["gross"][k][j]) > 0) for k in range(night.K)]
        _near([bk.groups[k].f["gross"][g] for k in range(night.K)], want, tr.ids[g])
        assert a.cum_g[g][night.K] == pytest.approx(sum(want), rel=1e-6)
        assert a.cum_n[g][40] == pytest.approx(sum(bk.groups[k].f["net"][g] for k in range(40)), rel=1e-5, abs=100)


def test_a_books_sums_built_at_once_are_those_of_its_changes():
    """An estimate, its confirmation, a bucket without a trade, the auction: added change by change, and rebuilt."""
    rnd, tr, syms, _order, _ix = _world(9)
    bk = B.TodayBook(dt.date(2026, 12, 8), tr, len(syms))
    for i in range(len(syms)):
        for k in range(60, bk.auction_k + 3):
            x = rnd.random()
            if x < .3:
                bk.apply(i, k, rnd.uniform(9, 11), rnd.uniform(9, 11), rnd.uniform(1e4, 1e6), "live", .003)
            if .2 < x < .8:
                bk.apply(i, k, rnd.uniform(9, 11), rnd.uniform(9, 11), rnd.uniform(1e4, 1e6), "sip", .003)
            elif x >= .8:
                bk.zero(i, k)
            elif x < .05:
                bk.zero(i, k)                               # (an estimate the confirmed lane found no trade for)
    before = [{f: list(s.f[f]) for f in B.FIELDS} for s in bk.groups]
    assert any(s["est"][0] for s in before) and before[bk.auction_k]["auction"][0] > 0
    gen = bk.gen
    bk.unknown(0, 5)
    bk.zero(0, 5)                                           # (nothing booked there: its state alone)
    assert bk.state[5][0] == B.SIP_ZERO and bk.gen == gen + 1 and bk.gross[5][0] == 0
    bk.sum_groups()
    for k, was in enumerate(before):
        for f in B.FIELDS:
            assert all(abs(x - y) <= 1e-6 * max(1.0, was["gross"][0]) for x, y in zip(bk.groups[k].f[f], was[f])), (k, f)


def test_the_daily_tables_are_the_plain_sums():
    rnd, tr, syms, order, ix = _world(11, n=24)
    K = 260
    start = dt.date(2025, 12, 1)
    dates = [(start + dt.timedelta(days=x)).isoformat() for x in range(K)]
    close, dollars = [], []
    px = {s: rnd.uniform(20, 200) for s in order}
    new = {order[1]: 230, order[2]: 150}                    # (listed late: no year, no 200-day average)
    for d in range(K):
        for s in order:
            px[s] *= 1 + rnd.gauss(0, .02)
        ok = {s: d >= new.get(s, 0) and rnd.random() > .02 for s in order}
        close.append(array("f", [px[s] if ok[s] else NAN for s in order]))
        dollars.append(array("f", [rnd.uniform(1e6, 1e9) if ok[s] else NAN for s in order]))
    weights = [0.0 if i == 5 else rnd.uniform(1, 900) for i in range(len(syms))]
    t = daily.DailyTable(tr, {"dates": dates, "symbols": order}, {"close": close, "dollars": dollars}, ix, weights)
    for g in range(len(tr)):
        mine = [(j, ix[s]) for j, s in enumerate(order) if s in ix and g in tr.anc[ix[s]]]
        _near(t.gross[g], [sum(dollars[d][j] for j, _ in mine if dollars[d][j] > 0) for d in range(K)], tr.ids[g])
        last, num, den = {}, [0.0] * K, [0.0] * K
        for d in range(K):
            for j, i in mine:
                c = close[d][j]
                if c > 0:
                    if j in last and weights[i] > 0:
                        num[d] += weights[i] * (c / last[j] - 1)
                        den[d] += weights[i]
                    last[j] = c
        assert all((x != x) if not w else abs(x - n / w) < 1e-9 for x, n, w in zip(t.ret_day[g], num, den)), tr.ids[g]
        b = {"priced": 0, "hi": 0, "lo": 0, "n50": 0, "a50": 0, "n200": 0, "a200": 0}
        for j, _ in mine:
            cs = [close[d][j] for d in range(K)]
            if not cs[-1] > 0:
                continue
            v, prior = [c for c in cs if c > 0], [c for c in cs[-252:-1] if c > 0]
            b["priced"] += 1
            b["hi"] += len(prior) >= 200 and cs[-1] >= max(prior)
            b["lo"] += len(prior) >= 200 and cs[-1] <= min(prior)
            for m in (50, 200):
                if len(v) >= m:
                    b[f"n{m}"] += 1
                    b[f"a{m}"] += cs[-1] > sum(v[-m:]) / m
        got = t.breadth[g]
        assert (got["priced"], got["new_highs"], got["new_lows"]) == (b["priced"], b["hi"], b["lo"]), tr.ids[g]
        assert got["above_50dma_pct"] == (pytest.approx(100 * b["a50"] / b["n50"]) if b["n50"] else None)
        assert got["above_200dma_pct"] == (pytest.approx(100 * b["a200"] / b["n200"]) if b["n200"] else None)
    assert t.breadth[0]["priced"] and any(x["priced"] == 0 for x in t.breadth)
