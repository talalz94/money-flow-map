"""The US view's pure core: buckets and buying pressure (BVC), the classification tree, and today's book. Synthetic
codes (T1, T11, T111, T1111 style: 2/4/6/8-digit codes made up here) and synthetic prices only: no GICS or
provider data in the repo."""
import datetime as dt
import math
import random

import pytest

from moneyflow.usmarket import book as B, bvc, tree as T

D = dt.date(2026, 12, 8)                    # a Tuesday
EARLY = dt.date(2026, 12, 24)               # Christmas Eve: an early close


# ── buckets and BVC ──────────────────────────────────────────────────────────────────────────────
def test_the_day_sessions_buckets():
    assert bvc.bucket_of(bvc.day_start(D), D) == 0 and bvc.bucket_of(bvc.day_start(D) + 16 * 3600 - 1, D) == 191
    assert bvc.bucket_of(bvc.day_start(D) - 1, D) is None
    assert [bvc.segment(D, k) for k in (0, 65, 66, 143, 144, 191)] == ["pre", "pre", "regular", "regular", "post", "post"]
    assert bvc.is_auction(D, 144) and not bvc.is_auction(D, 143)
    assert bvc.regular_close_k(EARLY) == 108 and bvc.is_auction(EARLY, 108)
    assert bvc.segment(EARLY, 155) == "post" and bvc.segment(EARLY, 156) is None    # the late session ends at 17:00


def test_bvc_bounds_symmetry_and_zero():
    s = 0.002
    up, down = bvc.net_flow(1e6, 0.003, s), bvc.net_flow(1e6, -0.003, s)
    size = bvc.NET_SIZE * 1e6                                                      # the most a bucket can book
    assert 0 < up < size and down == pytest.approx(-up)
    assert bvc.net_flow(1e6, 0.0, s) == 0.0 and bvc.net_flow(0.0, 0.01, s) == 0.0
    assert bvc.net_flow(1e6, 1.0, s) == pytest.approx(size) and bvc.net_flow(1e6, -1.0, s) == pytest.approx(-size)
    assert bvc.net_flow(1e6, 0.01, s, auction=True) == 0.0                         # the closing auction: no pressure
    assert bvc.net_flow(1e6, 0.002, s) == pytest.approx(size * (2 * 0.5 * (1 + math.erf(1 / math.sqrt(2))) - 1))


def test_the_gap_rule():
    assert bvc.bucket_return(10.0, 10.5, 10.0, 5, 6, True) == pytest.approx(math.log(1.05))
    assert bvc.bucket_return(10.4, 10.5, 10.0, 0, 7, True) == pytest.approx(math.log(10.5 / 10.4))   # 35 min old
    assert bvc.bucket_return(10.4, 10.5, 10.0, 65, 66, False) == pytest.approx(math.log(10.5 / 10.4))  # a new segment


def test_sigma5_floor_and_partial_bucket():
    assert bvc.sigma5(0.001, 1.0, 100.0) == pytest.approx(0.001)
    assert bvc.sigma5(0.0, 1.0, 100.0) == pytest.approx(0.5 * 0.01 / 100.0)          # half a tick
    assert bvc.sigma5(0.001, 1.0, 100.0, partial=0.25) == pytest.approx(0.0005)
    u = bvc.generic_u()
    assert len(u) == 78 and math.sqrt(sum(v * v for v in u) / 78) == pytest.approx(1.0) and u[0] > u[40]


# ── the tree ─────────────────────────────────────────────────────────────────────────────────────
NAMES = {"us:sec:10": "S10", "us:igp:1010": "G1010", "us:ind:101010": "I101010", "us:sub:10101010": "U10101010",
         "us:sub:10101020": "U10101020", "us:sec:20": "S20", "us:igp:2010": "G2010"}


def test_paths_and_pseudo_groups():
    assert T.path_for("10101010") == ("us:sec:10", "us:igp:1010", "us:ind:101010", "us:sub:10101010")
    assert T.path_for("2010") == ("us:sec:20", "us:igp:2010", "us:ind:2010x", "us:sub:2010x")
    assert T.path_for(None) == ("us:sec:00", "us:igp:00x", "us:ind:00x", "us:sub:00x")
    t = T.Tree(NAMES, ["10101010", "10101020", "2010", None])
    assert t.name[t.index["us:sub:2010x"]] == "G2010 · other (approx.)" and t.name[t.index["us:sec:00"]] == "Unclassified"
    assert t.parent[t.index["us:ind:2010x"]] == t.index["us:igp:2010"] and t.parent[t.index["us:sec:10"]] == 0
    assert sorted(t.members[t.index["us:ind:101010"]]) == [0, 1] and t.members[0] == [0, 1, 2, 3]


def test_children_add_up_to_their_parent():
    rnd = random.Random(7)
    codes = [rnd.choice(["10101010", "10101020", "2010", "20", None]) for _ in range(60)]
    t = T.Tree(NAMES, codes)
    s = T.Sums(t, ("gross",))
    for _ in range(500):
        s.add(rnd.randrange(60), gross=rnd.uniform(-5, 10))
    for g in range(len(t)):
        if t.children[g]:
            assert sum(s.get("gross", c) for c in t.children[g]) == pytest.approx(s.get("gross", g))


# ── today's book ─────────────────────────────────────────────────────────────────────────────────
def _book(codes=("10101010", "10101020", None)):
    t = T.Tree(NAMES, list(codes))
    return t, B.TodayBook(D, t, len(codes))


def test_sip_replaces_an_estimate_and_leaves_nothing_of_it():
    t, bk = _book()
    k = 70
    assert bk.apply(0, k, 100.0, 100.3, 5e5, "live", 0.002)
    w = bk.window(k, k + 1, 0)
    assert w["est"] == 5e5 and w["gross"] == 5e5 and w["net"] > 0
    assert bk.apply(0, k, 100.0, 100.1, 7e5, "sip", 0.002)
    w = bk.window(k, k + 1, 0)
    assert w["est"] == 0.0 and w["gross"] == 7e5 and bk.state[k][0] == B.SIP
    assert not bk.apply(0, k, 100.0, 90.0, 9e9, "live", 0.002)            # an estimate never overwrites SIP
    assert bk.window(k, k + 1, 0)["gross"] == 7e5
    # laid over a copy (the sector funds' trades ahead of the minute lane): what it gives there, this one left as it is
    was = (bk.window(0, 192, 0), [list(c) for c in bk.gross], [bytes(x) for x in bk.state])
    up = bk.over(k, k + 3)
    assert up.apply(0, k + 1, 100.1, 100.4, 3e5, "live", 0.002) and up.apply(1, k + 2, 50.0, 49.0, 1e5, "live", 0.002)
    assert (bk.window(0, 192, 0), [list(c) for c in bk.gross], [bytes(x) for x in bk.state]) == was
    assert up.window(0, 192, 0)["gross"] == pytest.approx(was[0]["gross"] + 4e5) and up.window(0, 192, 0)["est"] == pytest.approx(4e5)
    assert bk.apply(0, k + 1, 100.1, 100.4, 3e5, "live", 0.002) and bk.apply(1, k + 2, 50.0, 49.0, 1e5, "live", 0.002)
    assert bk.window(0, 192, 0) == up.window(0, 192, 0) and bk.net == up.net


def test_no_trade_is_zero_a_failed_fetch_is_unknown():
    t, bk = _book()
    bk.zero(1, 80)
    bk.unknown(2, 80)
    assert bk.state[80][1] == B.SIP_ZERO and bk.state[80][2] == B.UNKNOWN
    assert [x["unknown"] for x in bk.stock_sums(80, 81)][:3] == [False, False, True]


def test_the_closing_auction_counts_as_traded_not_as_pressure():
    t, bk = _book()
    bk.apply(0, 143, 100.0, 100.2, 1e6, "sip", 0.002)
    bk.apply(0, 144, 100.2, 101.0, 4e6, "sip", 0.002)                    # 16:00-16:05: the closing cross
    w = bk.window(144, 145, 0)
    assert w["gross"] == 4e6 and w["net"] == 0.0 and w["auction"] == 4e6


def test_a_group_is_the_sum_of_its_members_after_any_sequence():
    rnd = random.Random(3)
    codes = [rnd.choice(["10101010", "10101020", "2010", None]) for _ in range(30)]
    t, bk = _book(codes)
    for _ in range(400):
        i, k = rnd.randrange(30), rnd.randrange(60, 150)
        lane = rnd.choice(["live", "sip", "zero"])
        if lane == "zero":
            bk.zero(i, k)
        else:
            p = 100 * (1 + rnd.uniform(-0.01, 0.01))
            bk.apply(i, k, p, p * (1 + rnd.uniform(-0.003, 0.003)), rnd.uniform(0, 1e6), lane, 0.002)
    for g in range(len(t)):
        w = bk.window(0, 192, g)
        members = [bk.stock_sums(0, 192)[i] for i in t.members[g]]
        assert w["gross"] == pytest.approx(sum(m["gross"] for m in members))
        assert w["net"] == pytest.approx(sum(m["net"] for m in members), abs=1e-6)
        assert w["est"] == pytest.approx(sum(m["est"] for m in members))


# ── a window's group figures ─────────────────────────────────────────────────────────────────────
def test_a_groups_read_breadth_concentration_and_return():
    from moneyflow.usmarket import reads
    codes = ["10101010"] * 4 + ["2010"]
    t, bk = _book(codes)
    prev = [100.0] * 5
    w = [4.0, 3.0, 2.0, 1.0, 1.0]
    for i, (end, dollars) in enumerate([(101.0, 8e6), (100.5, 1e6), (99.0, 1e6), (100.0, 0.0), (102.0, 1e6)]):
        bk.apply(i, 66, 100.0, 100.0, dollars / 2 if dollars else 0.0, "sip", 0.002)
        if dollars:
            bk.apply(i, 67, 100.0, end, dollars / 2, "sip", 0.002)
    g = t.index["us:sub:10101010"]
    mkt = bk.window(66, 68, 0)["gross"]
    r = reads.group_read(bk, g, 66, 68, prev, w, ["A", "B", "C", "D", "E"], mkt)
    assert r["members"] == 4 and r["traded"] == 3 and r["gross_usd"] == 1e7
    assert r["share"] == pytest.approx(1e7 / 1.1e7)
    assert (r["breadth"]["adv"], r["breadth"]["dec"], r["breadth"]["unch"]) == (2, 1, 1)
    assert r["ret_pct"] == pytest.approx((4 * 1.0 + 3 * 0.5 + 2 * -1.0 + 1 * 0.0) / 10)
    assert r["ret_ew_pct"] == pytest.approx((1.0 + 0.5 - 1.0 + 0.0) / 4)
    assert r["top"][0]["symbol"] == "A" and r["dominance"]["dominated"] and r["dominance"]["top1_gross_share"] == 0.8
    assert r["dominance"]["ex_top"]["net_usd"] == pytest.approx(r["net_usd"] - bk.stock_sums(66, 68)[0]["net"])
    assert r["thin"] is True and r["phi"] == pytest.approx(r["net_usd"] / r["gross_usd"])


# ── windows ──────────────────────────────────────────────────────────────────────────────────────
def test_today_follows_the_trade_date_and_pins_the_last_session():
    from conftest import ny_ts
    from moneyflow.usmarket import sessions as S
    w = S.today_window(ny_ts(2026, 12, 8, 11, 0))
    assert (w.trade_date, w.k0, w.k1, w.pinned) == (D, 66, 85, False) and "since 09:30" in w.label
    w = S.today_window(ny_ts(2026, 12, 8, 8, 0))                         # pre-market: Monday's session, final
    assert (w.trade_date, w.k0, w.k1, w.pinned) == (dt.date(2026, 12, 7), 66, 145, True)
    assert w.label == "LAST SESSION · Mon 7 Dec · regular · final"
    w = S.today_window(ny_ts(2026, 12, 8, 16, 10))                        # live until the auction is confirmed
    assert (w.k1, w.pinned) == (145, False)
    w = S.today_window(ny_ts(2026, 12, 8, 16, 30))
    assert (w.trade_date, w.k1, w.pinned) == (D, 145, True)
    w = S.today_window(ny_ts(2026, 12, 12, 12, 0))                        # Saturday: Friday's session
    assert (w.trade_date, w.pinned) == (dt.date(2026, 12, 11), True)
    w = S.today_window(ny_ts(2026, 12, 24, 14, 0))                        # an early close (13:00)
    assert (w.trade_date, w.k1, w.pinned) == (EARLY, 109, True)
    assert w.label == "LAST SESSION · Thu 24 Dec · regular to 13:00 · final"
    assert S.hour_window(ny_ts(2026, 12, 26, 12, 0)).label == "LAST SESSION'S LAST HOUR · Thu 24 Dec · to 13:00 · final"
    assert [S.today_window(ny_ts(2026, 12, d, 21, 0), "all").label for d in (23, 24)] == [
        "LAST SESSION · Wed 23 Dec · 04:00-20:00 · final", "LAST SESSION · Thu 24 Dec · 04:00-17:00 · final"]
    for s in ("ext", "all"):                                              # the extended day's last hour, once it is over
        w = S.hour_window(ny_ts(2026, 12, 24, 16, 59), s)
        assert (w.k0, w.k1, w.pinned, w.label) == (144, 156, False, "the last hour")
        for h, m in ((17, 0), (19, 30), (23, 0)):
            w = S.hour_window(ny_ts(2026, 12, 24, h, m), s)
            assert (w.k0, w.k1, w.pinned) == (144, 156, True) and w.label == "LAST SESSION'S LAST HOUR · Thu 24 Dec · to 17:00 · final"
        w = S.hour_window(ny_ts(2026, 12, 26, 12, 0), s)
        assert (w.trade_date, w.k0, w.k1, w.pinned) == (EARLY, 144, 156, True)
        w = S.hour_window(ny_ts(2026, 12, 23, 20, 5), s)
        assert (w.k0, w.k1, w.pinned) == (180, 192, True) and w.label == "LAST SESSION'S LAST HOUR · Wed 23 Dec · to 20:00 · final"
    w = S.today_window(ny_ts(2026, 12, 8, 8, 0), "ext")
    assert (w.trade_date, w.k0, w.k1, w.pinned) == (D, 0, 49, False)
    assert S.in_set("ext", D, 10) and not S.in_set("ext", D, 100) and S.in_set("ext", D, 150) and not S.in_set("ext", D, 144)
    assert S.in_set("reg", D, 144) and not S.in_set("reg", D, 145)


def test_the_hour_window():
    from conftest import ny_ts
    from moneyflow.usmarket import sessions as S
    w = S.hour_window(ny_ts(2026, 12, 8, 11, 0))
    assert (w.k0, w.k1, w.pinned) == (73, 85, False)
    w = S.hour_window(ny_ts(2026, 12, 9, 2, 0))                           # the night: the session's last hour
    assert (w.trade_date, w.k0, w.k1, w.pinned) == (D, 133, 145, True)
    w = S.hour_window(ny_ts(2026, 12, 9, 7, 0))                           # pre-market: the last session's, as TODAY
    assert (w.trade_date, w.k0, w.k1, w.pinned) == (D, 133, 145, True)
    w = S.hour_window(ny_ts(2026, 12, 9, 7, 0), "ext")                    # ...EXT: today's last hour
    assert (w.trade_date, w.k0, w.k1, w.pinned) == (dt.date(2026, 12, 9), 25, 37, False)


# ── the store and the history tables ─────────────────────────────────────────────────────────────
def _day_cols(n, close_fn, gross_fn, net_fn, K=192):
    from array import array
    return {"close": [array("f", [close_fn(i, k) for i in range(n)]) for k in range(K)],
            "gross": [array("f", [gross_fn(i, k) for i in range(n)]) for k in range(K)],
            "net": [array("f", [net_fn(i, k) for i in range(n)]) for k in range(K)]}


def test_day_files_round_trip_and_a_corrupt_one_is_set_aside(tmp_path):
    from moneyflow.usmarket import store
    base = store.us_dir(tmp_path)
    nan = float("nan")
    cols = _day_cols(3, lambda i, k: 100.0 + i if 66 <= k < 145 else nan, lambda i, k: 1e5 * (i + 1), lambda i, k: 1e3)
    p = store.write_day(base, D, ["AA", "BB", "CC"], cols)
    head, got = store.read_day(p)
    assert head["symbols"] == ["AA", "BB", "CC"] and got["gross"][70][2] == pytest.approx(3e5)
    assert math.isnan(got["close"][10][0]) and got["close"][70][1] == pytest.approx(101.0)
    raw = bytearray(p.read_bytes())
    raw[-1] ^= 0xFF                                                       # one flipped byte
    p.write_bytes(bytes(raw))
    with pytest.raises(store.Corrupt):
        store.read_day(p)
    assert not p.exists() and p.with_suffix(".bad").exists() and store.days_on_disk(base) == []


def test_baselines_rvol_flow_z_and_price_z():
    from moneyflow.usmarket import tables
    t = T.Tree(NAMES, ["10101010", "10101010"])
    days, prev = [], {"AA": 100.0, "BB": 50.0}
    rnd = random.Random(11)
    for d in range(10):
        moves = [rnd.choice([-1, 1]) * (0.001 + 0.0005 * d % 3 * 0.001) for _ in range(2)]
        head = {"date": (D - dt.timedelta(days=14 - d)).isoformat(), "buckets": 192, "symbols": ["AA", "BB"]}
        cols = _day_cols(2, lambda i, k: (prev["AA" if i == 0 else "BB"] * (1 + moves[i])) if 66 <= k < 145 else float("nan"),
                         lambda i, k: 1e6 if 66 <= k < 145 else 0.0,
                         lambda i, k: (2e5 if d % 2 else -2e5) if 66 <= k < 145 else 0.0)
        days.append(tables.aggregate(head, cols, t, {"AA": 0, "BB": 1}, [1.0, 1.0], dict(prev)))
    tb = tables.Tables(t, days)
    g = t.index["us:sub:10101010"]
    b = tb.baselines(g, 66, 78)                                          # the first hour
    assert len(b["gross"]) == 10 and b["gross"][0] == pytest.approx(2 * 12 * 1e6)
    assert all(p == pytest.approx(0.2) or p == pytest.approx(-0.2) for p in b["phi"])
    r = tb.read(g, 66, 78, gross_today=4.8e7, net_today=4.8e6, ret_today=0.004)
    assert r["rvol"] == pytest.approx(2.0) and r["flow_z"] == pytest.approx(0.1 / 0.2) and r["share_usual"] == 1.0
    assert r["sigma_pct"] is not None and r["z"] == pytest.approx(0.004 / (r["sigma_pct"] / 100))
    assert tables.Tables(t, days[:5]).read(g, 66, 78, 4.8e7, 4.8e6, 0.004)["flow_z"] is None    # warming up (<8)


def test_an_early_close_is_compared_with_its_like():
    """Christmas Eve 2026, after its 13:00 close: the after-hours trading stood against the other days' regular trading
    at the same clock (EXT 0.07x usual, its last hour 0.01x), and the closing auction against an ordinary 5 minutes.
    Auction against auction now, what follows against as long after the other's, the last hour against the last hour;
    and an ordinary afternoon is not measured against a day that was over at 13:00."""
    from moneyflow.usmarket import tables
    t = T.Tree(NAMES, ["10101010"])

    def day(d):                                   # pre 1, regular 10, the auction 100, post 3 (millions a bucket)
        ck, late = bvc.regular_close_k(d), bvc.late_end_k(d)
        head = {"date": d.isoformat(), "buckets": 192, "symbols": ["AA"], "ext": True}
        cols = _day_cols(1, lambda i, k: 100.0 + (d.day % 3) * 0.1 * (k >= 66), lambda i, k: (
            1e6 if k < 66 else 1e7 if k < ck else 1e8 if k == ck else 3e6 if k < late else 0.0), lambda i, k: 0.0)
        return tables.aggregate(head, cols, t, {"AA": 0}, [1.0], {"AA": 100.0})
    whole, short = [day(dt.date(2026, 12, n)) for n in (8, 9, 10, 11, 14, 15, 16, 17, 18)], day(dt.date(2026, 11, 27))
    tb = tables.Tables(t, [short] + whole)
    assert (short.close_k, whole[0].close_k, short.late_k) == (108, 144, 156)
    for k0, k1, usd in ((66, 109, 5.2e8), (97, 109, 2.1e8), (66, 78, 1.2e8)):       # TODAY, the last hour, the first
        r = tb.read(0, k0, k1, usd, 0.0, 0.001, close=108)
        assert (r["rvol"], r["share_usual"], r["baseline_sessions"]) == (pytest.approx(1.0), 1.0, 10), (k0, k1)
        assert tb.stock_read("AA", k0, k1, usd, 0.001, close=108)["rvol"] == pytest.approx(1.0)
    ext, after = [(0, 66), (109, 156)], [(120, 132)]
    for runs, usd in ((ext, 2.07e8), ([(0, 66), (109, 121)], 1.02e8), (after, 3.6e7), ([(0, 156)], 7.27e8)):
        r = tb.read_set(0, runs, usd, 0.0, close=108)
        assert (r["rvol"], r["baseline_sessions"]) == (pytest.approx(1.0), 10), runs
    assert tb.read_set(0, after, 3.6e7, 0.0)["rvol"] == pytest.approx(0.3)          # (as it was: the same clock)
    # an ordinary day, one of its past sessions a short one: left out where it has nothing like it
    n = lambda k0, k1: tb.baselines(0, k0, k1, close=144)["gross"]                   # noqa: E731
    assert len(n(66, 100)) == 10 and len(n(66, 120)) == 9 and len(n(66, 145)) == 9 and len(n(109, 121)) == 9
    assert n(133, 145) == [pytest.approx(2.1e8)] * 10                                # (its own last hour)
    assert tb.read_set(0, [(0, 66), (145, 192)], 2.07e8, 0.0, close=144)["baseline_sessions"] == 10
    assert tb.read_set(0, [(0, 192)], 1.0, 0.0, close=144)["baseline_sessions"] == 9
    # nothing of today's session in yet (its first 20 minutes on the confirmed lane): nothing of theirs, and no error
    for c in (108, 144):
        assert tb.baselines(0, 66, 66, close=c)["gross"] == [] and tb.baselines(0, 66, 66, close=c)["ret"] == [0.0] * 10
        assert tb.read(0, 66, 66, 0.0, 0.0, 0.0, close=c)["rvol"] is None
        assert tb.stock_read("AA", 66, 66, 0.0, 0.0, close=c)["rvol"] is None and tb.rel_read(0, 0, 66, 66, 0.0, close=c) is None
        assert tb.read_set(0, [], 0.0, 0.0, close=c)["baseline_sessions"] == 0
    assert tables.Tables.day_reg(short, 0, 66, 1.0, 144)[0] == 0.0
    # 1W: a block's last session cut where today stands; a short one is whole by then
    assert tables.Tables.day_reg(whole[0], 0, 109, 1.0, 108)[0] == pytest.approx(5.2e8)
    assert tables.Tables.day_reg(short, 0, 120, 1.0, 144)[0] == pytest.approx(5.2e8)
    assert tb.rel_read(0, 0, 97, 109, 0.0, close=108) is None                        # (no excess of itself: no sigma)


# ── fixes found by the live run ──────────────────────────────────────────────────────────────────
def test_a_regular_windows_return_is_from_the_previous_close_never_a_pre_market_print():
    """TODAY's REG return (and its z) is against the previous regular close, as the history tables' index is: a
    stock up 2% pre-market and flat since read +2%, not 0% (and a 1H window starts at its own first bucket)."""
    from moneyflow.usmarket import reads, rotation
    t, bk = _book(("10101010",))
    bk.apply(0, 30, 100.0, 102.0, 1e5, "sip", 0.002)                    # 06:30: up 2% pre-market
    bk.apply(0, 70, 102.0, 102.0, 1e6, "sip", 0.002)                    # 09:50: unchanged since
    assert reads.stock_return(bk, 0, 66, 71, 100.0, reg=True) == pytest.approx(0.02)
    assert reads.stock_return(bk, 0, 0, 71, 100.0) == pytest.approx(0.02)
    assert reads.stock_return(bk, 0, 68, 71, 100.0) == pytest.approx(0.0)
    assert reads.stock_return(bk, 0, 66, 71, float("nan"), reg=True) is None
    # 1H before the open (EXT, ALL): from its last price an hour ago, not yesterday's close (it read the whole
    # pre-market's move); a stock's first trade of the day: still from the previous close
    bk.apply(0, 40, 102.0, 103.02, 1e5, "sip", 0.002)                   # 07:20: 1% more
    assert reads.stock_return(bk, 0, 31, 43, 100.0) == pytest.approx(0.01, rel=1e-4)
    assert reads.stock_return(bk, 0, 60, 72, 100.0) == pytest.approx(102.0 / 103.02 - 1, rel=1e-4)       # (ALL, 10:00)
    assert reads.stock_return(bk, 0, 20, 32, 100.0) == pytest.approx(0.02)
    steps = lambda reg: sum(rotation.book_steps(bk, t, [1.0], [100.0], [0], 0, 31, 43, 1, reg)[0].values())  # noqa: E731
    assert steps(False) == pytest.approx(0.01, rel=1e-3) and steps(True) > 0.025


def test_every_stocks_sums_in_one_pass_are_its_own_added_bucket_by_bucket():
    """The same bits as adding each stock's buckets in turn, in any window and session set, estimates and unknown
    buckets included; and a group's figures are the same from them as from its own reading."""
    from moneyflow.usmarket import reads, sessions as S
    rnd = random.Random(5)
    t, bk = _book([rnd.choice(["10101010", "10101020", "2010", None]) for _ in range(25)])
    for _ in range(1500):
        i, k, x = rnd.randrange(25), rnd.randrange(0, 192), rnd.random()
        if x < 0.1:
            bk.unknown(i, k)
        elif x < 0.2:
            bk.zero(i, k)
        else:
            p = 100 * (1 + rnd.uniform(-0.01, 0.01))
            bk.apply(i, k, p, p * (1 + rnd.uniform(-0.003, 0.003)), rnd.uniform(0, 1e6), "sip" if x < 0.7 else "live", 0.002)
    prev, w = [100.0 + i for i in range(25)], [1.0 + i for i in range(25)]
    for k0, k1, session in ((66, 145, "reg"), (0, 192, "ext"), (0, 192, "all"), (133, 145, "reg"), (180, 192, "ext"), (70, 70, "reg"),
                            (150, 192, "all")):
        keep = None if session == "reg" else S.in_set_by_k(session, D).__getitem__
        ks = [k for k in range(k0, k1) if keep is None or S.in_set(session, D, k)]
        sums = bk.stock_sums(k0, k1, keep)
        for i, got in enumerate(sums):
            own = {"gross": 0.0, "net": 0.0, "est": 0.0, "net_est": 0.0}
            for k in ks:
                own["gross"] += bk.gross[k][i]
                own["net"] += bk.net[k][i]
                if bk.state[k][i] == B.EST:
                    own["est"] += bk.gross[k][i]
                    own["net_est"] += bk.net[k][i]
            assert got == {**own, "unknown": any(bk.state[k][i] == B.UNKNOWN for k in ks)}
        for lane in ("live", "confirmed"):
            rows = reads.stock_rows(bk, k0, k1, prev, keep, lane)
            assert [r[0]["gross"] for r in rows] == [reads.lane_sums(x, lane)[0] for x in sums]
            for g in range(len(t)):
                a = (bk, g, k0, k1, prev, w, [str(i) for i in range(25)], 1e9, keep, lane)
                assert reads.group_read(*a, stocks=rows) == reads.group_read(*a)
    assert [S.in_set_by_k("night", D)[k] for k in (0, 83, 84)] == [True, True, False]


def test_a_new_classification_regroups_the_book_without_a_fetch():
    """The same stocks under a new tree keep their buckets; the group sums are rebuilt (no catch-up again)."""
    t, bk = _book(("10101010", "10101020", None))
    bk.apply(0, 70, 100.0, 100.4, 1e6, "sip", 0.002)
    bk.apply(1, 70, 50.0, 49.8, 5e5, "live", 0.002)
    bk.apply(2, 144, 20.0, 20.1, 2e5, "sip", 0.002)
    t2 = T.Tree(NAMES, ["2010", "10101010", "10101020"])
    nb = bk.regroup(t2)
    for g in range(len(t2)):
        w = nb.window(0, 192, g)
        members = [nb.stock_sums(0, 192)[i] for i in t2.members[g]]
        assert w["gross"] == pytest.approx(sum(m["gross"] for m in members))
        assert w["est"] == pytest.approx(sum(m["est"] for m in members))
    assert nb.window(0, 192, t2.index["us:sec:20"])["gross"] == pytest.approx(1e6)
    assert nb.window(144, 145, 0)["auction"] == pytest.approx(2e5) and nb.window(0, 192, 0)["est"] == pytest.approx(5e5)
    hist = B.TodayBook(D, t, 3, sums=False)                              # (a history session: no group sums)
    hist.apply(0, 70, 100.0, 100.4, 1e6, "sip", 0.002)
    assert hist.groups is None and hist.gross[70][0] == 1e6


def test_the_budget_serves_the_lanes_before_history():
    """History beside the lanes: with a lane's request waiting, a history request waits for it, though it asked
    first (the live lane is never held up behind a session of ~55 history requests)."""
    import asyncio
    from moneyflow.usmarket.budget import Budget
    clock_ = [0.0]

    async def go():
        async def sleep(s):
            await asyncio.sleep(0)                                    # (the test moves the clock)

        async def spin(n=10):
            for _ in range(n):
                await asyncio.sleep(0)
        b = Budget(per_min=60, burst=1, now=lambda: clock_[0], sleep=sleep)
        order = []

        async def ask(lane, tag):
            await b.acquire(lane)
            order.append(tag)
        await ask("backfill", "h0")                                   # the burst's one token
        tasks = [asyncio.create_task(ask("backfill", "h1")), asyncio.create_task(ask("backfill", "h2"))]
        await spin()                                                  # both waiting for a token
        tasks.append(asyncio.create_task(ask("live", "L")))
        await spin()
        clock_[0] += 1.0                                              # one token: the live lane's
        await spin(20)
        assert order == ["h0", "L"]
        for _ in range(5):
            clock_[0] += 1.0
            await spin()
        assert all(t.done() for t in tasks) and sorted(order[2:]) == ["h1", "h2"] and b.waiting == [0] * 5
    asyncio.run(go())


# ── 1W and 1M ────────────────────────────────────────────────────────────────────────────────────
def test_the_week_and_month_windows_count_whole_sessions():
    """1W / 1M: the regular sessions whose trade date falls in the last 7 / 30 days, today's once it has opened."""
    from conftest import ny_ts
    from moneyflow.usmarket import sessions as S
    w = S.span_window(ny_ts(2026, 12, 9, 11, 0), "1w")                    # Wednesday 11:00: Thu-Wed, live
    assert [d.day for d in w.dates] == [3, 4, 7, 8, 9] and not w.pinned and (w.k0, w.k1) == (66, 85)
    assert w.label.startswith("LAST 7 DAYS · 5 sessions · Thu 3 Dec - Wed 9 Dec · regular · since 09:30")
    w = S.span_window(ny_ts(2026, 12, 9, 8, 0), "1w")                     # before the open: to Tuesday's close
    assert [d.day for d in w.dates] == [3, 4, 7, 8] and w.pinned and w.k1 == 145 and w.trade_date == D
    w = S.span_window(ny_ts(2026, 12, 12, 12, 0), "1w")                   # Saturday: Monday to Friday, final
    assert [d.day for d in w.dates] == [7, 8, 9, 10, 11] and w.pinned and w.label.endswith("final")
    w = S.span_window(ny_ts(2026, 11, 27, 11, 0), "1w")                   # Thanksgiving week: 4, the half day live
    assert [d.day for d in w.dates] == [23, 24, 25, 27] and not w.pinned
    w = S.span_window(ny_ts(2026, 11, 27, 13, 30), "1w")                  # ...its close at 13:00 (and the auction)
    assert w.k1 == 109 and w.pinned
    m = S.span_window(ny_ts(2026, 12, 9, 11, 0), "1m")
    assert len(m.dates) == 21 and m.dates[0] == dt.date(2026, 11, 10) and m.dates[-1] == dt.date(2026, 12, 9)


def test_week_and_month_baselines_from_whole_sessions():
    """flow z: the window's phi over the daily phi's RMS / sqrt k (iid); rvol: against the earlier blocks of k
    sessions, the newest of each cut at the window's clock; z: daily index returns x sqrt k."""
    from moneyflow.usmarket import tables
    t = T.Tree(NAMES, ["10101010", "10101010"])
    days, prev = [], {"AA": 100.0, "BB": 50.0}
    for d in range(20):
        sign = 1 if d % 2 else -1
        mv = [sign * 0.01, sign * 0.01]
        date = D - dt.timedelta(days=40 - 2 * d)
        head = {"date": date.isoformat(), "buckets": 192, "symbols": ["AA", "BB"]}
        cols = _day_cols(2, lambda i, k: (prev["AA" if i == 0 else "BB"] * (1 + mv[i])) if 66 <= k < 145 else float("nan"),
                         lambda i, k: 1e6 if 66 <= k < 145 else 0.0,
                         lambda i, k: (sign * 1e5) if 66 <= k < 145 else 0.0)
        days.append(tables.aggregate(head, cols, t, {"AA": 0, "BB": 1}, [1.0, 1.0], dict(prev)))
    tb = tables.Tables(t, days)
    g = t.index["us:sub:10101010"]
    assert days[0].stock_net["AA"] == pytest.approx(79 * -1e5)
    gr, ne, r = tb.day_reg(days[3], g)
    assert gr == pytest.approx(2 * 79 * 1e6) and ne == pytest.approx(2 * 79 * 1e5) and r == pytest.approx(0.01)
    first = days[15].date                                                 # a window of the last 5 sessions
    win_g = 5 * 2 * 79 * 1e6
    out = tb.span_read(g, first, 5, 145, win_g * 1.5, win_g * 1.5 * 0.05, 0.02)
    assert out["rvol"] == pytest.approx(1.5) and "3 blocks of 5" in out["rvol_basis"]
    assert out["share_usual"] == pytest.approx(1.0)
    assert out["flow_z"] == pytest.approx(0.05 / (0.1 / math.sqrt(5)))   # daily phi +-0.1
    assert out["z"] == pytest.approx(0.02 / (0.01 * math.sqrt(5)))
    cut = tb.span_read(g, first, 5, 76, win_g, 0.0, None)                # the window's last session at 10:20
    assert cut["rvol"] == pytest.approx(win_g / (4 * 2 * 79 * 1e6 + 2 * 10 * 1e6))
    st = tb.stock_span_read("AA", first, 5, 145, 5 * 79 * 1e6, 5 * 79 * 1e5, 0.0)
    assert st["rvol"] == pytest.approx(1.0) and st["flow_z"] == pytest.approx(0.1 / (0.1 / math.sqrt(5)))
    assert tables.Tables(t, days[:10]).span_read(g, None, 5, 145, 1.0, 0.0, 0.0)["flow_z"] is None   # (<14)


def test_a_year_of_daily_bars_gives_a_months_rvol_and_returns(tmp_path):
    from array import array
    from moneyflow.usmarket import daily as DY, store
    t = T.Tree(NAMES, ["10101010", "10101020"])
    syms, K = ["AA", "BB"], 160
    dates = [(D - dt.timedelta(days=K - d)).isoformat() for d in range(K)]
    close = [array("f", [100.0 * (1.001 ** d), 50.0]) for d in range(K)]
    dollars = [array("f", [2e6 if d >= K - 21 else 1e6, 1e6]) for d in range(K)]
    store.write_table(DY.path(tmp_path), syms, {"close": close, "dollars": dollars}, dates=dates)
    tbl = DY.load(tmp_path, t, {"AA": 0, "BB": 1}, [1.0, 1.0])
    g = t.index["us:sub:10101010"]
    assert len(tbl) == K and tbl.rvol(g, 21) == pytest.approx(2.0) and tbl.rvol(0, 21) == pytest.approx(1.5)
    assert len(tbl.returns(g)) == K - 1 and tbl.returns(g)[-1] == pytest.approx(0.001, rel=1e-3)
    assert tbl.rvol(g, 40) is None                                        # (fewer than 6 earlier blocks)
    new_dates, new_cols = DY.matrix({"AA": [{"t": "2026-12-09T05:00:00Z", "c": 120.0, "v": 1e4, "vw": 120.0}]}, syms)
    head, cols = store.read_day(DY.path(tmp_path))
    kept, merged = DY.merge((head, cols), new_dates, new_cols, syms, dates[10])
    assert kept[-1] == "2026-12-09" and kept[0] == dates[10] and math.isnan(merged["close"][-1][1])


# ── rotation ─────────────────────────────────────────────────────────────────────────────────────
def _rot_row(gid, name, net, rel_z, top1=0.3, cov=1.0):
    return {"id": gid, "name": name, "net_usd": net, "rel_z": rel_z, "z": rel_z, "flow_z": rel_z,
            "price_coverage": cov, "dominance": {"top1_gross_share": top1}}


def test_rotation_arrows_between_sibling_groups():
    """The map's edge rule on siblings' rel_z; Unclassified, a dominated group and a thinly priced one left out;
    solid (flow-confirmed) only when the source's net is negative and the destination's positive."""
    from moneyflow.usmarket import rotation
    rows = [_rot_row("us:sec:10", "Energy", -5e6, -1.8), _rot_row("us:sec:45", "Tech", 9e6, 1.6),
            _rot_row("us:sec:20", "Industrials", 1e6, 0.2), _rot_row("us:sec:00", "Unclassified", 1e6, 2.5),
            _rot_row("us:sec:55", "Utilities", 2e6, -1.0, top1=0.9), _rot_row("us:sec:50", "Comm", 3e6, -0.9, cov=0.5)]
    steps = {"us:sec:10": {k: (-1) ** k * 0.001 for k in range(12)}, "us:sec:45": {k: -(-1) ** k * 0.001 for k in range(12)}}
    es, why = rotation.edges(rows, "relative", steps)
    assert [(e["from"], e["to"]) for e in es] == [("us:sec:10", "us:sec:45")]
    e = es[0]
    assert e["flow_confirmed"] and e["corr"] == pytest.approx(-1.0) and e["weight"] == pytest.approx(math.sqrt(1.8 * 1.6), abs=1e-3)
    assert e["from_net_usd"] == -5e6 and e["to_net_usd"] == 9e6 and e["basis"] == "relative"
    assert {k: v["code"] for k, v in why.items()} == {"us:sec:20": "neutral", "us:sec:00": "unclassified",
                                                       "us:sec:55": "dominated", "us:sec:50": "coverage"}
    assert "+0.2σ against its parent" in why["us:sec:20"]["text"]
    # a riser with nobody that fell: its price rose (it was not "bought": its net may be negative); flow z: bought
    lone = [_rot_row("us:sec:10", "Energy", -5e6, 0.7), _rot_row("us:sec:45", "Tech", 9e6, -0.02)]
    es, w = rotation.edges(lone, "relative", steps, "the market")
    assert es == [] and "it rose against the market (+0.7σ), but no group at this level fell by 0.5σ" in w["us:sec:10"]["text"]
    assert "it moved 0.0σ against the market" in w["us:sec:45"]["text"]                # (never -0.0)
    assert "it was bought (+0.7σ), but no group at this level was sold" in rotation.edges(lone, "flow", steps)[1]["us:sec:10"]["text"]
    rows[0]["net_usd"] = 5e6                                              # the source bought too: price only
    assert not rotation.edges(rows, "relative", steps)[0][0]["flow_confirmed"]
    assert rotation.edges(rows, "none", steps) == ([], {})


def test_rotation_steps_from_the_book():
    """Each group's index steps (prices carried, the window from the open starting at the previous close), less
    the parent's; a whole-window step for 1M's today."""
    from moneyflow.usmarket import rotation
    t, bk = _book(("10101010", "10101020", "2010"))
    for k in range(66, 72):
        bk.apply(0, k, 100.0, 100.0 * 1.001 ** (k - 65), 1e6, "sip", 0.002)
        bk.apply(1, k, 50.0, 50.0 * 0.999 ** (k - 65), 1e6, "sip", 0.002)
        bk.apply(2, k, 20.0, 20.0, 1e6, "sip", 0.002)
    sa, sb = t.index["us:sub:10101010"], t.index["us:sub:10101020"]
    prev = [100.0, 50.0, 20.0]
    s = rotation.book_steps(bk, t, [1.0, 1.0, 1.0], prev, [sa, sb], 0, 66, 72, 1)
    # (the book keeps float32 prices, as its day files do: a step to about 1e-7 of the price)
    assert s[sa][0] == pytest.approx(0.001, rel=1e-4) and s[sb][1] == pytest.approx(-0.001, rel=1e-4)
    assert s[0][0] == pytest.approx(0.0, abs=1e-6)
    x = rotation.excess(s, [sa, sb], 0)
    assert len(x[sa]) == 6 and x[sa][3] == pytest.approx(0.001, abs=1e-6)
    whole = rotation.book_steps(bk, t, [1.0, 1.0, 1.0], prev, [sa], 0, 66, 72, 0)
    assert whole[sa] == {0: pytest.approx(1.001 ** 6 - 1, rel=1e-4)}


# ── approximate labels and cap weights (Finnhub) ─────────────────────────────────────────────────
def test_the_peer_vote_the_gate_and_the_crosswalk():
    from moneyflow.usmarket import labels as LB
    lab = {"A": "10101010", "B": "10101020", "C": "10102010", "D": "20101010", "E": "10101010"}
    assert LB.peer_vote(["A", "B", "C", "X"], lab) == ("1010", 4)          # 3 of 3 at the group, not deeper
    assert LB.peer_vote(["A", "E", "B"], lab) == ("101010", 6)
    assert LB.peer_vote(["A", "E", "B"], lab, depths=(4, 2)) == ("1010", 4)
    assert LB.peer_vote(["A", "D", "C"], lab) is None                       # 2 of 3 at the sector: under 3
    assert LB.peer_vote(["A", "B", "X", "Y"], lab) is None                  # 2 labelled peers
    profiles = {s: {"industry": "Software"} for s in ("P1", "P2", "P3", "P4", "P5")}
    codes = {"P1": "45103010", "P2": "45103020", "P3": "45102010", "P4": "45101010", "P5": "45201020"}
    assert LB.crosswalk(profiles, codes) == {"Software": "4510"}            # 4 of 5 (80%) at the group
    assert LB.crosswalk({k: v for k, v in profiles.items() if k != "P5"}, codes) == {}   # under 5 labelled


def test_the_leave_one_out_gate(monkeypatch):
    from moneyflow.usmarket import labels as LB
    monkeypatch.setattr(LB, "LOO_MIN_N", 2)
    lab = {"A": "10101010", "B": "10101010", "C": "10101010", "D": "10101020", "E": "20101010"}
    peers = {"A": ["B", "C", "D"], "B": ["A", "C", "D"], "C": ["A", "B", "D"], "E": ["A", "B", "C"]}
    sc = LB.loo_scores(["A", "B", "C", "E"], peers, lab)
    assert sc[2] == pytest.approx(3 / 4) and sc[6] == pytest.approx(3 / 4)   # E's peers say 10, it is 20
    assert sc[8] is None                                                   # (2 of 3 at the sub-industry: no vote)
    out = LB.approx_labels(["X", "Y"], lab, {"X": ["A", "B", "C"], "Y": ["A", "B", "C"]},
                           {"Y": {"industry": "Banks"}}, {6: 0.9, 4: 0.9, 2: 0.9, 8: None})
    assert out["X"] == {"code": "101010", "source": "finnhub_peers"}
    assert LB.approx_labels(["X"], lab, {"X": ["A", "B", "C"]}, {}, {6: 0.5, 4: 0.5, 2: 0.5}) == {}   # gate shut


def test_cap_weights_adrs_and_share_classes():
    """An ADR's profile is its home listing's (no cap from it: imputed); two classes of one company share its cap by
    dollars traded."""
    from moneyflow.usmarket import labels as LB
    syms = ["GOOGL", "GOOG", "TSM", "AAPL"]
    prof = {"GOOGL": {"ticker": "GOOGL", "name": "Alphabet Inc", "currency": "USD", "shares": 12000.0},
            "GOOG": {"ticker": "GOOG", "name": "Alphabet Inc", "currency": "USD", "shares": 12000.0},
            "TSM": {"ticker": "2330.TW", "name": "TSMC", "currency": "TWD", "shares": 25932.0},
            "AAPL": {"ticker": "AAPL", "name": "Apple Inc", "currency": "USD", "shares": 15000.0}}
    caps = LB.caps(syms, prof, [170.0, 171.0, 150.0, 200.0], [5e9, 3e9, 2e9, 10e9])
    company = 12000e6 * 171.0
    assert caps[0] == pytest.approx(company * 5 / 8) and caps[1] == pytest.approx(company * 3 / 8)
    assert caps[2] is None and caps[3] == pytest.approx(3e12)
    w, real = LB.weights(caps, [5e9, 3e9, 2e9, 10e9])
    assert real == [True, True, False, True] and w[2] == pytest.approx(2e9 * company / 8e9)
    assert not LB.own_listing("TSM", prof["TSM"]) and LB.own_listing("BRK.B", {"ticker": "BRK-B", "currency": "USD"})


def test_a_year_of_daily_bars_gives_52_week_and_moving_average_breadth(tmp_path):
    """As of the last session: a member at a 52-week high or low, and above or below its 50- and 200-day averages."""
    from array import array
    from moneyflow.usmarket import daily as DY, store
    t = T.Tree(NAMES, ["10101010", "10101010", "10101010"])
    K = 260
    dates = [(D - dt.timedelta(days=K - d)).isoformat() for d in range(K)]
    up = [100.0 * 1.002 ** d for d in range(K)]                       # a new high, above both averages
    down = [100.0 * 0.998 ** d for d in range(K)]                     # a new low, below both
    flat = [50.0 + 2 * (d % 2) for d in range(K - 1)] + [50.5]        # neither: inside its year, under its averages (51)
    close = [array("f", [up[d], down[d], flat[d]]) for d in range(K)]
    dollars = [array("f", [1e6, 1e6, 1e6]) for _ in range(K)]
    store.write_table(DY.path(tmp_path), ["UP", "DN", "FL"], {"close": close, "dollars": dollars}, dates=dates)
    tbl = DY.load(tmp_path, t, {"UP": 0, "DN": 1, "FL": 2}, [1.0, 1.0, 1.0])
    b = tbl.breadth_of(t.index["us:sub:10101010"])
    assert b["as_of"] == dates[-1] and b["priced"] == 3 and b["new_highs"] == 1 and b["new_lows"] == 1
    assert b["above_50dma_pct"] == pytest.approx(100 / 3) and b["above_200dma_pct"] == pytest.approx(100 / 3)


def test_the_flow_validation_tool_on_a_synthetic_recording(tmp_path, capsys):
    """tools/us_validate_flow.py: BVC against the tick rule on a recording's trades (synthetic here: a symbol
    rising in its odd buckets and falling in its even ones, every trade a tick in the bucket's direction)."""
    import gzip
    import importlib.util
    import json as _json
    from pathlib import Path as _P
    rec = tmp_path / "rec.jsonl.gz"
    t0 = 1796310000.0                                                    # (a bucket's start)
    with gzip.open(rec, "wt", encoding="utf-8") as fh:
        p = 100.0
        for b in range(12):
            up = b % 2 == 1
            for j in range(20):
                p *= 1.0005 if up else 0.9995
                msg = [{"T": "t", "S": "SPY", "p": round(p, 4), "s": 100, "t": _iso_ts(t0 + b * 300 + j * 10)},
                       {"T": "q", "S": "SPY", "bp": p, "ap": p}]
                fh.write(_json.dumps({"c": "alpaca", "t": t0, "d": _json.dumps(msg)}) + "\n")
            fh.write(_json.dumps({"c": "binance_spot", "t": t0, "d": "{}"}) + "\n")
    spec = importlib.util.spec_from_file_location("vf", _P(__file__).resolve().parents[1] / "tools" / "us_validate_flow.py")
    vf = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(vf)
    tr = vf.trades(rec)
    assert list(tr) == ["SPY"] and len(tr["SPY"]) == 240
    c = vf.compare(vf.buckets(tr["SPY"]))
    assert c["buckets"] == 12 and c["sign_agreement"] == 1.0 and c["corr"] > 0.9
    assert vf.main([str(rec)]) == 0 and "SPY" in capsys.readouterr().out
    assert vf.main([str(tmp_path / "none.jsonl.gz")]) == 2


def _iso_ts(t):
    from moneyflow import clock
    return clock.iso(t)



def test_sic_codes_map_to_sectors():
    from moneyflow.usmarket import sec
    assert [sec.sector_of_sic(c) for c in (2834, 3674, 6798, 6021, 4911, 1311, 7372, 5411, 3711)] == \
        ["35", "45", "60", "40", "55", "10", "45", "30", "25"]
    assert sec.sector_of_sic(9999) is None and sec.sector_of_sic(None) is None and sec.sector_of_sic("x") is None
    assert sec.ciks_of({"0": {"cik_str": 1067983, "ticker": "BRK-B"}, "1": {"bad": 1}}) == {"BRK.B": 1067983}



def test_nowcast_error_is_the_true_median():
    """The estimate's error in the status line: the median of the buckets measured (two buckets: their mean)."""
    from collections import deque
    from types import SimpleNamespace
    from moneyflow.usmarket.service import UsMarketService
    fake = SimpleNamespace(book=None, confirmed_k=None, state="ready", live_through=None, active=True,
                           nowcast_err=deque([0.02, 0.04]), nowcast_err_sec=deque([0.10, 0.30, 0.20]),
                           hot=lambda: False, night=SimpleNamespace(book=None, open=lambda: False, off=lambda: False))
    f = UsMarketService.freshness(fake)
    assert abs(f["nowcast_median_err_pct"] - 3.0) < 1e-9 and abs(f["nowcast_sector_median_err_pct"] - 20.0) < 1e-9
    assert f["nowcast_buckets"] == 2



def test_selftest_never_starts_the_us_view_unasked(monkeypatch):
    """tools/selftest.py reads a US view already running; one not started in this run is left alone (starting it
    would begin a first run's downloads) unless --us asks for it."""
    import importlib.util
    from pathlib import Path
    from types import SimpleNamespace
    spec = importlib.util.spec_from_file_location("selftest_mod", Path(__file__).resolve().parents[1] / "tools" / "selftest.py")
    st = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(st)
    asked = []

    def jget(url, *a, **k):
        asked.append(url)
        if url.endswith("/api/v1/us"):
            return 200, {}, {"schema": "moneyflow.us/1", "active": False, "state": "idle"}
        return 503, {}, {"error": {"code": "us_market_unavailable"}}

    monkeypatch.setattr(st, "jget", jget)
    clock = iter(range(0, 10 ** 6, 200))                       # (the warm-up wait: over at its first look)
    monkeypatch.setattr(st, "time", SimpleNamespace(time=lambda: next(clock), sleep=lambda s: None))
    st.RESULTS.clear()
    st.us_checks("http://127.0.0.1:1")
    assert asked == ["http://127.0.0.1:1/api/v1/us"]
    assert [r[0] for r in st.RESULTS] == ["PASS", "PASS"] and "not started" in st.RESULTS[-1][1]
    st.RESULTS.clear()
    st.us_checks("http://127.0.0.1:1", start=True)
    assert any("/api/v1/us/snapshot" in u for u in asked)
    assert any(r[0] == "FAIL" and "snapshot answers" in r[1] for r in st.RESULTS)    # (still warming: said so)



def test_a_bucket_loaded_from_a_day_file_keeps_its_net():
    """A day file holds no sigma: a bucket loaded from one keeps the net it was written with when the bucket before
    it is filled (the pre-market merged into a regular session: 09:25's bar never zeroes 09:30's net); a bucket
    measured in the book itself is measured again against the new close, as before."""
    from moneyflow.usmarket.service import _day_cols, _load_day_into
    t, bk = _book()
    bk.apply(0, 66, 100.0, 100.5, 1e6, "sip", 0.002)                    # 09:30, measured in this book
    net66 = bk.net[66][0]
    assert net66 > 0
    t2, loaded = _book()
    _load_day_into(loaded, {"symbols": ["A", "B", "C"], "buckets": 192}, _day_cols(bk), {"A": 0, "B": 1, "C": 2})
    loaded.apply(0, 65, 99.0, 99.8, 2e5, "sip", 0.003)                   # 09:25, the pre-market merged in later
    assert loaded.net[66][0] == pytest.approx(net66, rel=1e-6)
    bk.apply(0, 67, 100.5, 100.9, 1e6, "sip", 0.002)
    n67 = bk.net[67][0]
    bk.apply(0, 66, 100.0, 99.0, 1e6, "sip", 0.002)                     # 09:30 revised: 09:35 is against it
    assert bk.net[67][0] != pytest.approx(n67)



def test_a_finished_session_closes_at_its_official_prices():
    """The daily bars' closes go into the closing auction's bucket (13:00's on an early close); a stock without a
    trade there, unknown to the daily bars, without a close in them, or more than 5% away (another scale) keeps
    its own."""
    from array import array
    from moneyflow.usmarket.service import _closes, _official
    nan = float("nan")
    syms = ["A", "B", "C", "D", "E", "F"]
    for day, k in ((D, 144), (EARLY, 108)):
        head = {"symbols": syms, "buckets": 192}
        rows = [array("f", [nan] * 6) for _ in range(192)]
        rows[k - 1] = array("f", [57.94, 10.0, 20.0, 30.0, 40.0, 50.0])
        rows[k] = array("f", [57.905, 10.1, nan, 30.1, 40.1, 50.1])
        rows[k + 1] = array("f", [58.2] * 6)
        # (its columns in another order; E is missing there, D has no close, F is on another scale)
        ix = {"F": 0, "D": 1, "C": 2, "B": 3, "A": 4}
        _official(head, {"close": rows}, day, ix, array("f", [12.5, nan, 20.5, 10.12, 58.0]))
        got = _closes(head, {"close": rows}, day)
        assert [round(got[s], 3) for s in syms] == [58.0, 10.12, 20.0, 30.1, 40.1, 50.1]
        assert rows[k - 1][0] == pytest.approx(57.94) and rows[k + 1][0] == pytest.approx(58.2)
    short = {"symbols": syms, "buckets": 100}                            # (a file that ends before its close)
    _official(short, {"close": [array("f", [1.0] * 6)] * 100}, D, {s: j for j, s in enumerate(syms)}, [1.01] * 6)



def test_breadth_without_any_return_is_unknown_not_zero():
    """No member with a return (no previous close known: a gap, or before the last session is in): the counts are
    0 and the up-volume share unknown (null), never 0%; the table and the side panel show a dash."""
    from moneyflow.usmarket import reads
    t, bk = _book(["10101010"] * 3)
    for i in range(3):
        bk.apply(i, 66, 100.0, 100.5, 1e6, "sip", 0.002)
    g = t.index["us:sub:10101010"]
    r = reads.group_read(bk, g, 66, 67, [float("nan")] * 3, [1.0] * 3, ["A", "B", "C"], 3e6)
    assert r["gross_usd"] == 3e6 and r["ret_pct"] is None
    assert (r["breadth"]["adv"], r["breadth"]["dec"], r["breadth"]["unch"]) == (0, 0, 0)
    assert r["breadth"]["up_volume_pct"] is None
    r2 = reads.group_read(bk, g, 66, 67, [100.0] * 3, [1.0] * 3, ["A", "B", "C"], 3e6)
    assert r2["breadth"]["adv"] == 3 and r2["breadth"]["up_volume_pct"] == pytest.approx(100.0)



def test_a_transient_failure_is_asked_again_anything_else_at_once():
    """LB.retrying: a timeout or a 5xx asked again (each time through the budget), then the answer; a refusal at
    once; three transient failures in a row: the last raised (the job's hour of waiting, then)."""
    import asyncio
    from moneyflow.usmarket import labels as LB
    waited, asked = [], []

    async def sleep(s):
        waited.append(s)

    async def acquire():
        asked.append(1)

    def calls(*outcomes):
        it = iter(outcomes)

        async def call():
            o = next(it)
            if isinstance(o, BaseException):
                raise o
            return o
        return call

    async def go():
        assert await LB.retrying(calls(asyncio.TimeoutError(), LB.Transient("HTTP 503"), {"ok": 1}), acquire, sleep) == {"ok": 1}
        assert waited == list(LB.TRANSIENT_WAIT_S) and len(asked) == 3
        waited.clear()
        with pytest.raises(LB.Refused):
            await LB.retrying(calls(LB.Refused("HTTP 401")), acquire, sleep)
        with pytest.raises(OSError):
            await LB.retrying(calls(OSError("HTTP 404")), acquire, sleep)
        assert waited == []
        with pytest.raises(asyncio.TimeoutError):
            await LB.retrying(calls(asyncio.TimeoutError(), asyncio.TimeoutError(), asyncio.TimeoutError()), acquire, sleep)
        assert len(waited) == 2
    asyncio.run(go())



# ── round 23: compact bars and tables ─────────────────────────────────────────────────────────────────
def test_bars_are_kept_compact_once_each_oldest_first():
    """A job's bars in parallel arrays (a catch-up's 288,000 bars as dicts peaked at hundreds of MB): read as the
    answer's dicts were (bar["c"], .get), oldest first, a bar asked twice kept once (the newest answer's), sliced."""
    from moneyflow.usmarket.sources.alpaca import Bars
    b = Bars()
    for t, c in (("2026-12-08T14:35:00Z", 2.0), ("2026-12-08T14:30:00Z", 1.0), ("2026-12-08T14:35:00Z", 2.5),
                 ("2026-12-08T14:40:00Z", -1.0)):                        # (a price <= 0: dropped, as before)
        b.add({"t": t, "o": c, "h": c, "l": c, "c": c, "v": 10, "vw": c, "n": 3})
    b = b.finish()
    assert len(b) == 2 and [x["t"] for x in b] == ["2026-12-08T14:30:00Z", "2026-12-08T14:35:00Z"]
    assert b[-1]["c"] == 2.5 and b[0].get("n") == 3 and b[0].get("zz", 7) == 7 and [x["c"] for x in b[-1:]] == [2.5]
    with pytest.raises(KeyError):
        b[0]["zz"]


def test_a_session_aggregated_compact_reads_as_before():
    """The groups in contiguous float32 blocks, the stocks' rows over the regular session only (their reads'),
    previous closes and nets by symbol: cum_g[g][k], stock_cum.get(s)[k] and stock_px.get(s)[k] as before."""
    from array import array
    from moneyflow.usmarket import tables
    NAN = float("nan")
    t = T.Tree(NAMES, ["10101010", "10101010"])
    K, d = 192, dt.date(2026, 12, 7)
    cols = {"close": [array("f", [NAN, NAN]) for _ in range(K)], "gross": [array("f", [0.0, 0.0]) for _ in range(K)],
            "net": [array("f", [0.0, 0.0]) for _ in range(K)]}
    for k in range(60, 150):                                             # pre-market, the session, post-market
        cols["close"][k][0], cols["gross"][k][0], cols["net"][k][0] = 10.0 + 0.01 * k, 1e5, 2e4
    head = {"date": d.isoformat(), "buckets": K, "symbols": ["AA", "BB"], "ext": True}
    a = tables.aggregate(head, cols, t, {"AA": 0, "BB": 1}, [1.0, 1.0], {"AA": 10.0, "BB": 5.0})
    g = t.index["us:sub:10101010"]
    assert len(a.cum_g) == len(t) and len(a.cum_g[g]) == K + 1 and a.cum_g[g][K] == pytest.approx(90 * 1e5)
    cg, px = a.stock_cum.get("AA"), a.stock_px.get("AA")
    assert cg[67] - cg[66] == pytest.approx(1e5) and cg[a.close_k + 1] - cg[66] == pytest.approx(79 * 1e5)
    assert px[65] == 10.0 and px[66] == pytest.approx(10.66) and px[a.close_k] == pytest.approx(10.0 + 0.01 * a.close_k)
    assert a.stock_net["AA"] == pytest.approx(79 * 2e4) and a.stock_prev.get("BB") == 5.0 and "CC" not in a.stock_prev
    assert a.stock_cum.get("CC") is None and sorted(a.stock_prev.values()) == [5.0, 10.0]
    assert a.idx[g][66] == pytest.approx((10.66 / 10.0 + 1.0) / 2, rel=1e-6)   # (BB unchanged: its close carried)



# ── round 23: the low findings ────────────────────────────────────────────────────────────────────────
def test_a_csv_cell_never_starts_a_formula():
    """Found in review: group names from Wikipedia's tables went into CSV unchanged ('=HYPERLINK(...)' would run in a
    spreadsheet)."""
    from moneyflow.usmarket import api
    out = api.to_csv([{"name": "=HYPERLINK(\"http://x\",\"y\")", "gross_usd": 1.5}, {"name": "-1+2", "gross_usd": -2.0}])
    assert "'=HYPERLINK" in out and "'-1+2" in out and ",-2.0" in out          # (numbers stay numbers)


def test_bad_us_market_values_are_config_errors_not_crashes():
    """Found in review: `us_market = true` crashed config loading (a TypeError, the map did not start), enabled =
    "false" turned the view on, history_sessions 20 broke 1M."""
    from moneyflow import usmarket
    from moneyflow.usmarket import config as uscfg
    assert "table" in uscfg.check({"us_market": True})
    assert "enabled" in uscfg.check({"us_market": {"enabled": "false"}}) and not usmarket.enabled({"us_market": {"enabled": "false"}})
    assert "history_ext_hours" in uscfg.check({"us_market": {"enabled": True, "history_ext_hours": "false"}})
    assert "classification" in uscfg.check({"us_market": {"classification": [["peers"]]}})
    assert "contact" in uscfg.check({"us_market": {"contact": 123}})
    assert "22..60" in uscfg.check({"us_market": {"history_sessions": 20}})
    assert uscfg.check({"us_market": {"enabled": True}}) is None and usmarket.enabled({"us_market": {"enabled": True}})
