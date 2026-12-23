"""The US view's night session (23/5, 21:00-04:00 New York from trade date 7 Dec 2026): its calendar, its book, and
the lane end to end on the synthetic market (tests/us_fake.py)."""
import asyncio
import datetime as dt

import jsonschema
import pytest

from conftest import ny_ts
from moneyflow import clock
from moneyflow.usmarket import bvc, night, sessions, store, tree as T

import us_fake
from test_us_service import US_SCHEMA, make_service, run_until_ready, small  # noqa: F401 (small: a fixture)


def test_the_nights_and_their_windows():
    d = dt.date
    assert sessions.night_dates(ny_ts(2026, 12, 6, 20, 59), 5) == []                     # the first opens at 21:00
    assert sessions.night_dates(ny_ts(2026, 12, 6, 21, 0), 5) == [d(2026, 12, 7)]
    assert sessions.night_dates(ny_ts(2026, 12, 12, 12, 0), 3) == [d(2026, 12, 11), d(2026, 12, 10), d(2026, 12, 9)]
    assert sessions.night_dates(ny_ts(2026, 12, 11, 22, 0), 1) == [d(2026, 12, 11)]      # none on a Friday evening
    assert sessions.night_dates(ny_ts(2026, 12, 13, 21, 30), 1) == [d(2026, 12, 14)]     # ...Sunday's is Monday's
    assert sessions.night_dates(ny_ts(2026, 12, 25, 12, 0), 2) == [d(2026, 12, 24), d(2026, 12, 23)]   # none for a holiday
    at = lambda t: clock.at(t, clock.NY).strftime("%d %H:%M")                            # noqa: E731
    assert at(sessions.next_night_start(ny_ts(2026, 12, 23, 12, 0))) == "23 21:00"
    assert at(sessions.next_night_start(ny_ts(2026, 12, 24, 5, 0))) == "27 21:00"        # over Christmas and a weekend
    assert at(sessions.next_night_start(ny_ts(2026, 11, 2, 12, 0))) == "06 21:00"        # before the launch
    w = sessions.night_window(d(2026, 12, 23), 20)
    assert (w.k0, w.k1, w.pinned) == (0, 20, False) and at(w.start) == "22 21:00" and at(w.end) == "22 22:40"
    assert w.label == "Tue 22 Dec · night · since 21:00 New York"
    h = sessions.night_window(d(2026, 12, 23), 84, "1h")
    assert (h.k0, h.k1, h.pinned) == (72, 84, True) and at(h.end) == "23 04:00"
    assert sessions.night_window(d(2026, 12, 23), 84).label == "LAST NIGHT · Tue 22 Dec · 21:00-04:00 · final"
    was = clock.US_23X5_FIRST_TRADE_DATE
    try:
        clock.set_us_23x5_first_trade_date(None)
        assert sessions.night_dates(ny_ts(2026, 12, 23, 12, 0), 5) == []
        assert sessions.next_night_start(ny_ts(2026, 12, 23, 12, 0)) is None
    finally:
        clock.set_us_23x5_first_trade_date(was)


def test_a_nights_book_runs_over_midnight():
    """One segment, no auction, no regular session: 00:00's return is from 23:55's close, and every bucket has a net
    (in the day's book bucket 66 starts another segment and 144 is the auction)."""
    tr = T.Tree({"us:sec:10": "Energy"}, ["10101010"])
    bk = night.NightBook(dt.date(2026, 12, 23), tr, 1)
    at = lambda d, h, m: bk.bucket_of(ny_ts(2026, 12, d, h, m))                          # noqa: E731
    assert [at(22, 21, 0), at(22, 23, 55), at(23, 0, 0), at(23, 3, 59)] == [0, 35, 36, 83]
    assert at(22, 20, 59) is None and at(23, 4, 0) is None
    bk.apply(0, 35, 100.0, 100.0, 1e6, "sip", 0.002)
    bk.apply(0, 36, 101.0, 101.0, 1e6, "sip", 0.002)                     # opened 1% up, then flat: bought
    assert bk.net[36][0] > 0.99e6 * bvc.NET_SIZE
    bk.apply(0, 65, 101.0, 101.0, 1e6, "sip", 0.002)
    bk.apply(0, 66, 102.0, 102.0, 1e6, "sip", 0.002)
    assert bk.net[66][0] > 0.99e6 * bvc.NET_SIZE and bk.window(0, 84, 0)["gross"] == pytest.approx(4e6)
    assert bk.regroup(tr).window(0, 84, 0)["net"] == pytest.approx(bk.window(0, 84, 0)["net"])
    assert isinstance(bk.regroup(tr), night.NightBook)


def _night_dollars(td: dt.date, k0: int, k1: int) -> float:
    """What the synthetic market traded in buckets [k0, k1) of a night (us_fake's: a tenth of the regular rate)."""
    t0 = sessions.night_start(td)
    return sum(us_fake.dollars(s, t0 + k * 300, 300) * 0.1 for s in us_fake.SYMBOLS if us_fake.trades_at_night(s)
               for k in range(k0, k1))


def _go(svc, n=3):
    async def go():
        for _ in range(n):
            await svc.round()
    asyncio.run(go())


def test_the_night_lane_end_to_end(tmp_path, keys, small):  # noqa: F811
    now = ny_ts(2026, 12, 22, 23, 0)                                    # a Tuesday night: Wednesday's, 20 buckets in
    host, svc = make_service(tmp_path, keys, now)
    host.session.night = True
    svc.activate()
    run_until_ready(svc)
    td = dt.date(2026, 12, 23)
    assert svc.night.book.date == td and svc.night.through == 20
    reg = svc.snapshot("today", "sector", "us:mkt", "reg")
    snap = svc.snapshot("today", "sector", "us:mkt", "night")
    jsonschema.validate(snap, US_SCHEMA)
    m, w = snap["market"], snap["window"]
    assert w["trade_date"] == "2026-12-23" and not w["pinned"] and w["next_night_open"] is None
    assert m["gross_usd"] == pytest.approx(_night_dollars(td, 0, 20), rel=1e-4)
    trade = sum(1 for s in svc.symbols if us_fake.trades_at_night(s))
    assert m["traded"] == trade < m["members"] == 40
    assert m["rvol"] is not None and m["flow_z"] is not None and m["baseline_sessions"] >= 8      # the nights before it
    assert snap["groups"][0]["flow_sigma_method"].endswith("nights") and snap["warmup"]["baseline_sessions"] >= 8
    assert m["z"] is None and "etf_activity" not in snap and m["est_share"] == 0
    f = snap["freshness"]
    assert clock.at(clock.parse_iso(f["confirmed_through"]), clock.NY).strftime("%H:%M") == "22:40"
    assert f["live_through"] is None and f["lanes"]["night"] == "on" and f["night_open"] is True
    codes = {r["code"] for r in snap["no_edge"].values()}
    assert snap["edges"] == [] and "session" in codes and "no_value" not in codes
    assert svc.snapshot("today", "sector", "us:mkt", "night", "live")["market"]["gross_usd"] == m["gross_usd"]
    # its return: from the day session's last price (20:00), a stock that did not trade unchanged
    i = next(j for j, s in enumerate(svc.symbols) if us_fake.trades_at_night(s))
    s, t0 = svc.symbols[i], sessions.night_start(td)
    want = us_fake.price(s, t0 + 20 * 300) / us_fake.price(s, ny_ts(2026, 12, 22, 20, 0)) - 1
    row = svc.stock(s, session="night")["stock"]
    assert row["ret_pct"] == pytest.approx(100 * want, abs=1e-3) and row["flow_z"] is None
    still = next(s for s in svc.symbols if not us_fake.trades_at_night(s))
    assert svc.stock(still, session="night")["stock"]["ret_pct"] == 0.0
    # its bars: SIP, unadjusted, never a day's; the day's figures without them
    asked = [q for q in host.session.bar_queries if q.get("adjustment") == "raw"]
    assert asked and all(q["feed"] == "sip" and q["timeframe"] == "5Min" for q in asked)
    assert reg["window"]["trade_date"] == "2026-12-22" and reg["market"]["gross_usd"] > 20 * m["gross_usd"]
    # a new classification of the same stocks: the night re-grouped, not fetched again
    n = len(asked)
    svc._regroup = True
    _go(svc)
    assert svc.night.book.tree is svc.tree
    assert svc.snapshot("today", "sector", "us:mkt", "night")["market"]["gross_usd"] == pytest.approx(m["gross_usd"])
    assert len([q for q in host.session.bar_queries if q.get("adjustment") == "raw"]) == n
    # 23:08: two buckets more, the two before them read again
    host.t = ny_ts(2026, 12, 22, 23, 8)
    svc.night.next_at = 0.0
    _go(svc)
    assert svc.night.through == 22
    assert svc.snapshot("today", "sector", "us:mkt", "night")["market"]["gross_usd"] == pytest.approx(_night_dollars(td, 0, 22), rel=1e-4)
    # 04:30: the whole night, final, in its own file; the day's book has moved on without it
    host.t = ny_ts(2026, 12, 23, 4, 30)
    _go(svc, 6)
    last = svc.snapshot("today", "sector", "us:mkt", "night")
    assert last["window"]["pinned"] and last["window"]["label"].startswith("LAST NIGHT · Tue 22 Dec")
    assert last["freshness"]["night_open"] is False
    assert last["market"]["gross_usd"] == pytest.approx(_night_dollars(td, 0, 84), rel=1e-4)
    assert clock.at(clock.parse_iso(last["window"]["next_night_open"]), clock.NY).strftime("%d %H:%M") == "23 21:00"
    assert store.read_head(store.day_path(svc.night.base, td))["buckets"] == 84
    assert svc.book.date == td and svc.book.window(0, 192, 0)["gross"] < 0.5 * last["market"]["gross_usd"]   # (its pre-market)
    # the next evening: the last night until the new one's first bucket is confirmed (21:21:20)
    svc.book = None
    host.t = ny_ts(2026, 12, 23, 21, 21)
    svc.night.next_at = 0.0
    asyncio.run(svc.night.job(host.t))
    assert svc.night.book.date == td and svc.night.through == 84
    # ...and on while its first prints are late: asked again 5 minutes later, not an hour
    for wait, prints, date in ((60, False, td), (240, True, td), (60, True, dt.date(2026, 12, 24))):
        host.t += wait
        host.session.night, svc.night.next_at = prints, 0.0
        asyncio.run(svc.night.job(host.t))
        assert svc.night.book.date == date
    assert svc.night.through == 2


def test_a_restart_reads_the_last_night_from_its_file(tmp_path, keys, small):  # noqa: F811
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 23, 11, 0))
    host.session.night = True
    svc.activate()
    run_until_ready(svc)
    nights = store.days_on_disk(svc.night.base)
    assert nights[-1] == dt.date(2026, 12, 23) and len(nights) == 9                  # the last one, and 8 before it
    want = svc.snapshot("1h", "sector", "us:mkt", "night")
    assert want["window"]["pinned"] and want["market"]["gross_usd"] == pytest.approx(_night_dollars(nights[-1], 72, 84), rel=1e-4)
    host2, again = make_service(tmp_path, keys, ny_ts(2026, 12, 23, 11, 5))
    host2.session.night = True
    assert again.night_state()["state"] == "verified"                                # (the chip is on at once)
    again.activate()
    run_until_ready(again)
    assert again.snapshot("1h", "sector", "us:mkt", "night")["market"] == want["market"]
    assert not [q for q in host2.session.bar_queries if q.get("adjustment") == "raw"]


def test_a_stock_that_splits_the_next_morning_has_no_night_return(tmp_path, keys, small):  # noqa: F811
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 23, 11, 0))
    host.session.night = True
    svc.activate()
    run_until_ready(svc)
    s = next(x for x in svc.symbols if us_fake.trades_at_night(x))
    assert svc.stock(s, session="night")["stock"]["ret_pct"] is not None
    svc.splits.by_sym[s] = [(dt.date(2026, 12, 23), 4.0)]
    svc.night._prev_key = None
    asyncio.run(svc.night._refresh())
    svc._frames.clear()
    assert svc.stock(s, session="night")["stock"]["ret_pct"] is None


def test_without_night_data_the_chip_stays_off(tmp_path, keys, small):  # noqa: F811
    """A plan whose SIP bars hold no night prints: asked once an hour, `unverified`, and NIGHT says why."""
    from moneyflow.usmarket.service import NotReady
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 23, 11, 0))
    svc.activate()
    run_until_ready(svc)
    raw = lambda: len([q for q in host.session.bar_queries if q.get("adjustment") == "raw"])      # noqa: E731
    n = raw()
    assert n >= 1 and svc.night_state()["state"] == "unverified" and svc.freshness()["lanes"]["night"] == "off"
    with pytest.raises(NotReady, match="no trades"):
        svc.snapshot("today", "sector", "us:mkt", "night")
    host.t += 1800
    _go(svc)
    assert raw() == n
    host.t += 1900
    _go(svc)
    assert raw() > n
    # switched off: nothing asked, and it says so
    host3, off = make_service(tmp_path / "off", keys, ny_ts(2026, 12, 23, 11, 0), night="off")
    host3.session.night = True
    off.activate()
    run_until_ready(off)
    assert not [q for q in host3.session.bar_queries if q.get("adjustment") == "raw"]
    assert off.night_state()["state"] == "off"
    with pytest.raises(NotReady, match="switched off"):
        off.snapshot("today", "sector", "us:mkt", "night")

    # a fault in it is said, and the day's view goes on
    async def boom(now):
        raise ValueError("made up")
    svc.night.job = boom
    host.t += 600
    _go(svc)
    assert svc.state == "ready" and "night session: ValueError" in str(list(svc.errors)[-1])
