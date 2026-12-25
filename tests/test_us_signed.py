"""The sector funds' net from their own trades (signed.py): the signing itself, as the tape's; today's as the confirmed lane goes, history's
beside it; kept over a restart; the bars' estimate where the trades are not in. A synthetic market only."""
import datetime as dt
import json
import random

import jsonschema
import pytest

import us_fake as F
from conftest import ny_ts
from moneyflow import clock, stats
from moneyflow.usmarket import bvc, signed, tape
from test_us_service import US_SCHEMA, make_service, run_until_ready, small  # noqa: F401 - a fixture

TUE = dt.date(2026, 12, 8)
OPEN = bvc.REG_OPEN_K


def by_the_tape(xs, d):
    """tape.py's own signing of the same trades, without quotes: net by bucket from 09:30."""
    side, t0 = tape.Side(), bvc.bucket_start(d, OPEN)
    for x in xs:
        side.trade(x, t0)
    return side.net


def rows(svc, lane="confirmed", tf="today", session="reg"):
    snap = svc.snapshot(tf, "sector", "us:mkt", session, lane)
    jsonschema.validate(snap, US_SCHEMA)
    return snap["etf_activity"], {r["symbol"]: r for r in snap["etf_activity"]["rows"]}


def test_a_slice_is_signed_as_the_tape_signs_whatever_the_pages(tmp_path):
    rng, day = random.Random(3), signed.Day(tmp_path, TUE)
    xs = {s: F.trades_of(s, bvc.bucket_start(TUE, OPEN), bvc.bucket_start(TUE, OPEN + 9)) for s in ("XLK", "XLE")}
    for lo, hi in ((OPEN, OPEN + 3), (OPEN + 3, OPEN + 9)):              # (the second goes on from the first's last price)
        got = signed.Slice(day, hi)
        assert (got.lo, got.start[11:19], got.end[11:19]) == (lo, clock.iso(bvc.bucket_start(TUE, lo))[11:19], clock.iso(bvc.bucket_start(TUE, hi))[11:19])
        part = [(s, x) for s in xs for x in xs[s] if got.start <= x["t"] <= got.end]
        while part:                                                      # pages of any length, a symbol's trades cut anywhere
            n = rng.randint(1, 40)
            page, part = part[:n], part[n:]
            got.page({s: [x for y, x in page if y == s] for s in dict.fromkeys(y for y, _ in page)})
        assert day.take(got) and not day.take(got)                       # (the same slice twice: not the next one any more)
    for s in xs:
        want = by_the_tape([x for x in xs[s] if x["t"] < clock.iso(bvc.bucket_start(TUE, OPEN + 9))], TUE)
        assert day.net[s] == [round(v) for v in want[:9]] and any(day.net[s])
        assert day.cum(s)[OPEN + 9] == sum(day.net[s]) and len(day.cum(s)) == bvc.DAY_BUCKETS + 1 and day.cum(s)[OPEN] == 0.0
    assert not day.whole and signed.Day(tmp_path, TUE).net == day.net    # (kept)
    day.path.write_text(json.dumps({"k": OPEN + 9, "net": {"XLK": [1, 2]}}))
    assert signed.Day(tmp_path, TUE).k == OPEN                           # (not what it says: asked for again)


def test_the_funds_net_is_their_own_trades_as_far_as_they_are_confirmed(tmp_path, keys, small):
    now = ny_ts(2026, 12, 8, 11, 0)
    host, svc = make_service(tmp_path / "a", keys, now, fund_trades=True)
    _, old = make_service(tmp_path / "b", keys, now)
    for v in (svc, old):
        v.activate("live")
        run_until_ready(v)
    assert not list(svc.errors) and svc.status()["fund_trades"]["sessions"] == 9       # (8 sessions of history here, and one more)
    k1 = svc.confirmed_k
    ea, got = rows(svc)
    assert ea["net_through"] == clock.iso(bvc.bucket_start(TUE, k1)) == svc.snapshot("today", "sector", "us:mkt", "reg", "confirmed")["window"]["end"]
    _, bars = rows(old)
    for s, r in got.items():
        t0, t1 = bvc.bucket_start(TUE, OPEN), bvc.bucket_start(TUE, k1)
        want = sum(by_the_tape([x for x in F.trades_of(s, t0, t1) if x["t"] < clock.iso(t1)], TUE))
        assert r["net_usd"] == pytest.approx(want, abs=k1 - OPEN) and r["phi"] == pytest.approx(r["net_usd"] / r["gross_usd"])
        assert {k: r[k] for k in ("gross_usd", "rvol", "ret_pct", "z", "est_share")} == {k: bars[s][k] for k in ("gross_usd", "rvol", "ret_pct", "z", "est_share")}
        i, xs = svc.etf.symbols.index(s), []                             # its flow z: the same clock window of the sessions before
        for a in svc.etf.tables.days:
            a0, a1 = bvc.bucket_start(a.date, OPEN), bvc.bucket_start(a.date, k1)
            net = sum(round(v) for v in by_the_tape([x for x in F.trades_of(s, a0, a1) if x["t"] < clock.iso(a1)], a.date))
            xs.append(net / (a.cum_g[svc.etf.group_of[i]][k1] - a.cum_g[svc.etf.group_of[i]][OPEN]))
        assert len(xs) == 9 and r["flow_z"] == pytest.approx(r["phi"] / stats.robust_rms(xs), rel=1e-3)
        assert abs(r["net_usd"] - bars[s]["net_usd"]) > 1e4              # (another figure, not the bars')
    # the live lane: what the trades do not reach yet is the bars' estimate still, and it says how far they do
    ea, live = rows(svc, "live")
    assert ea["net_through"] == clock.iso(bvc.bucket_start(TUE, k1))
    _, bars_live = rows(old, "live")
    for s, r in live.items():
        assert r["net_usd"] - got[s]["net_usd"] == pytest.approx(bars_live[s]["net_usd"] - bars[s]["net_usd"], rel=1e-4)
    # the stocks' own figures: untouched
    a, b = (v.snapshot("today", "sector", "us:mkt", "reg", "confirmed") for v in (svc, old))
    assert a["market"] == b["market"] and a["groups"] == b["groups"]
    # 1H, and 04:00-20:00 with its pre-market still the bars'
    _, hour = rows(svc, tf="1h")
    lo = max(OPEN, k1 - 12)
    cum = svc.etf.day(TUE).cum("XLK")
    assert hour["XLK"]["net_usd"] == cum[k1] - cum[lo] and lo > OPEN
    _, day = rows(svc, session="all")
    _, bars_all = rows(old, session="all")
    assert day["XLK"]["net_usd"] - got["XLK"]["net_usd"] == pytest.approx(bars_all["XLK"]["net_usd"] - bars["XLK"]["net_usd"], rel=1e-3)
    assert "net_through" not in rows(svc, session="ext")[0] and "net_through" not in rows(old)[0]


def test_five_minutes_later_only_the_new_bucket_is_asked_for_and_a_restart_asks_nothing_again(tmp_path, keys, small):
    now = ny_ts(2026, 12, 8, 11, 0)
    host, svc = make_service(tmp_path, keys, now, fund_trades=True)
    svc.activate()
    run_until_ready(svc)
    k1, seen = svc.confirmed_k, len(host.session.trade_queries)
    assert len(list((svc.etf.base / "signed").glob("*.json"))) == 10
    host.t = now + 300
    run_until_ready(svc)
    new = host.session.trade_queries[seen:]
    assert svc.confirmed_k == k1 + 1 and {q["start"] for q in new} == {clock.iso(bvc.bucket_start(TUE, k1))} and rows(svc)[0]["net_through"] == clock.iso(bvc.bucket_start(TUE, k1 + 1))
    before = rows(svc)[1]
    host2, svc2 = make_service(tmp_path, keys, now + 300, fund_trades=True)
    svc2.activate()
    run_until_ready(svc2)
    assert host2.session.trade_queries == [] and {s: r["net_usd"] for s, r in rows(svc2)[1].items()} == {s: r["net_usd"] for s, r in before.items()}


@pytest.mark.parametrize("status", [403, 500])
def test_without_their_trades_the_funds_keep_the_bars_estimate(tmp_path, keys, small, status):
    now = ny_ts(2026, 12, 8, 11, 0)
    host, svc = make_service(tmp_path / "a", keys, now, fund_trades=True)
    host.session.trades_status = status
    _, old = make_service(tmp_path / "b", keys, now, fund_trades=False)
    for v in (svc, old):
        v.activate()
        run_until_ready(v)
    assert svc.state == "ready" and rows(svc) == rows(old) and "net_through" not in rows(svc)[0]
    assert any("the funds' trades" in e["error"] for e in svc.errors) and svc.status()["fund_trades"]["through"] is None
    n = len(host.session.trade_queries)
    run_until_ready(svc)
    assert len(host.session.trade_queries) == n <= 2                     # (not asked round after round)
    host.session.trades_status, host.t = 200, now + 3700                 # ...and there once they are given
    run_until_ready(svc)
    assert rows(svc)[0]["net_through"] and svc.status()["fund_trades"]["sessions"] == 9


def test_the_last_session_and_an_early_close(tmp_path, keys, small):
    """On the Friday after Thanksgiving the session ends at 13:00; on the Saturday it is shown whole, its net its trades' to the end."""
    fri = dt.date(2026, 11, 27)
    assert signed.Day(tmp_path, fri).close_k == 108
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 11, 28, 12, 0), fund_trades=True)
    svc.activate()
    run_until_ready(svc)
    snap = svc.snapshot("today", "sector", "us:mkt", "reg", "confirmed")
    ea = snap["etf_activity"]
    assert snap["window"]["trade_date"] == "2026-11-27" and ea["net_through"] == snap["window"]["end"]
    assert svc.etf.day(fri).whole and len(svc.etf.day(fri).net["XLK"]) == 42
    assert next(r for r in ea["rows"] if r["symbol"] == "XLK")["net_usd"] == sum(svc.etf.day(fri).net["XLK"])
