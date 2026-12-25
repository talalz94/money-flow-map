"""The US view, Phase 1, end to end on a synthetic market (tests/us_fake.py: made-up symbols, codes and prices; no
provider data or GICS assignments in the repo): first use, the taxonomy, the universe, history, the tables,
today's catch-up, the confirmed and live lanes, the reads, the API and its isolation from the map."""
import asyncio
import json
from pathlib import Path

import jsonschema
import pytest

from conftest import ny_ts
from moneyflow import config as cfgmod
from moneyflow.usmarket import bvc, service as svcmod, store, taxonomy as tx
from moneyflow.usmarket.budget import Budget

import us_fake

US_SCHEMA = json.loads((Path(__file__).resolve().parents[1] / "moneyflow" / "schema" / "us.schema.json").read_text())


class StubHost:
    def __init__(self, now, data_dir, keys):
        self.t = now
        self.data_dir = Path(data_dir)
        self.keys = keys
        self.session = us_fake.FakeSession(self.now)
        self.ready = True
        self.flags = {}
        self.stream = False                     # (True: the map has its Alpaca stream; `lent`: what is asked of it)
        self.lent = []

    def now(self):
        return self.t

    def map_ready(self):
        return self.ready

    def alpaca_flags(self):
        return self.flags

    def lend_stream(self, symbols, guest):
        self.lent.append(list(symbols))
        if self.stream:
            guest.opened(self.now(), list(symbols)) if symbols else guest.closed("given back")
        return self.stream


class _FastBudget(Budget):
    async def acquire(self, lane="confirmed"):
        self._count(lane)


@pytest.fixture
def small(monkeypatch):
    monkeypatch.setattr(tx, "MIN_ROWS", {"sp500": 10, "sp400": 5, "sp600": 5})


def make_service(tmp_path, keys, now, **cfg):
    host = StubHost(now, tmp_path, keys)
    # (the funds' own trades, some 200 requests a session: test_us_signed.py's)
    svc = svcmod.UsMarketService(host, {"us_market": {"enabled": True, "history_sessions": 8, "fund_trades": False, **cfg}})
    svc.budget = _FastBudget()
    svc.fh_budget = _FastBudget()
    return host, svc


def run_until_ready(svc, rounds=60):
    """Rounds until the view is ready and history is all in (the back-fill task awaited after each round)."""
    async def go():
        idle = 0
        for _ in range(rounds):
            worked = await svc.round()
            for t in (svc._backfill_task, svc._labels_task, svc._sec_task, svc._signed_task):
                if t is not None and not t.done():
                    await t
                    worked = True
            idle = 0 if worked else idle + 1
            if svc.state == "ready" and idle >= 2:
                return
        raise AssertionError(f"not ready: {svc.state} {svc.detail} {list(svc.errors)}")
    asyncio.run(go())


def test_nothing_runs_before_first_use(tmp_path, keys, small):
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0))
    assert asyncio.run(svc.round()) is False and host.session.calls == [] and svc.state == "idle"
    svc.activate()
    host.ready = False                                   # the map's history not in yet: still nothing
    assert asyncio.run(svc.round()) is False and host.session.calls == []


def test_end_to_end_on_a_synthetic_market(tmp_path, keys, small):
    now = ny_ts(2026, 12, 8, 11, 0)                      # a Tuesday, 11:00 New York
    host, svc = make_service(tmp_path, keys, now)
    svc.activate("live")
    run_until_ready(svc)
    assert len(svc.symbols) == 40 and len(svc.tables) == 9            # 8 sessions of history (+1: the oldest's anchor)
    assert len(list((tmp_path / "cache" / "us" / "days").glob("*.bin"))) == 9
    snap = svc.snapshot("today", "sector", "us:mkt", "reg", "live")
    jsonschema.validate(snap, US_SCHEMA)
    assert not snap["window"]["pinned"] and snap["window"]["trade_date"] == "2026-12-08"
    secs = snap["groups"]
    assert len(secs) == 12 and "us:sec:00" in {g["id"] for g in secs}    # 11 sectors and Unclassified (4 stocks)
    assert abs(sum(g["gross_usd"] for g in secs) - snap["market"]["gross_usd"]) < 1e-3 * snap["market"]["gross_usd"]
    assert snap["taxonomy"]["unclassified_share"] > 0
    assert all(g["rvol"] is not None and g["flow_z"] is not None and g["z"] is not None for g in secs)   # 8 sessions
    assert snap["market"]["est_share"] > 0                                # the live lane's newest minutes
    conf = svc.snapshot("today", "sector", "us:mkt", "reg", "confirmed")
    assert conf["market"]["gross_usd"] == pytest.approx(snap["market"]["gross_usd"] * (1 - snap["market"]["est_share"]), rel=1e-6)
    # drill down to the stocks of a sub-industry
    sub_snap = svc.snapshot("today", "sub_industry", secs[0]["id"], "reg", "live")
    pg = sub_snap["parent_group"]                                          # the sector drilled into: its own read
    assert pg["id"] == secs[0]["id"] and pg["gross_usd"] == pytest.approx(secs[0]["gross_usd"])
    assert pg["gross_usd"] == pytest.approx(sum(g["gross_usd"] for g in sub_snap["groups"]))
    assert snap["parent_group"]["gross_usd"] == snap["market"]["gross_usd"]
    assert [x["id"] for x in sub_snap["path"]] == ["us:mkt", secs[0]["id"]] and sub_snap["path"][0]["name"] == "US market"
    sub = sub_snap["groups"][0]
    stocks = svc.snapshot("today", "stock", sub["id"], "reg", "live")["stocks"]
    assert stocks and sum(s["gross_usd"] for s in stocks) == pytest.approx(sub["gross_usd"])
    jsonschema.validate(svc.snapshot("1h", "industry", "us:mkt", "ext", "live"), US_SCHEMA)
    st = svc.status()
    assert st["state"] == "ready" and st["universe"]["stocks"] == 40 and st["history_sessions"] == 9


def test_a_failed_chunk_is_unknown_never_zero(tmp_path, keys, small):
    from moneyflow.usmarket import book as B
    now = ny_ts(2026, 12, 8, 11, 0)
    host, svc = make_service(tmp_path, keys, now)
    svc.activate()
    run_until_ready(svc)
    k = svc.confirmed_k
    svc.next_confirmed = 0.0
    host.t = now + 600
    real = host.session._bars
    host.session._bars = lambda q: us_fake._Resp(500, "{}")
    asyncio.run(svc.round())
    host.session._bars = real
    assert any(svc.book.state[kk][0] == B.UNKNOWN for kk in range(k, k + 2))


def test_the_maps_refused_keys_stand_the_view_by(tmp_path, keys, small):
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0))
    svc.activate()
    host.flags = {"rest_refused": True}
    assert asyncio.run(svc.round()) is False and svc.state == "failed" and host.session.calls == []


def test_the_api(tmp_path, keys, small):
    from aiohttp import web
    from aiohttp.test_utils import TestClient, TestServer
    from moneyflow.usmarket import api

    class Idle:
        n = 0

        def stream_opened(self):
            Idle.n += 1

        def stream_closed(self):
            Idle.n -= 1

    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0))

    async def go():
        app = web.Application()
        api.add_routes(app, svc, Idle())
        async with TestClient(TestServer(app)) as c:
            assert (await c.get("/api/v1/us")).status == 200 and not svc.active      # the index is no use
            r = await c.get("/api/v1/us/snapshot")
            assert r.status == 503 and (await r.json())["error"]["code"] == "us_market_unavailable" and svc.active
            for _ in range(60):
                await svc.round()
                if svc.state == "ready":
                    break
            r = await c.get("/api/v1/us/snapshot?tf=today&level=industry&lane=live")
            assert r.status == 200
            body = await r.json()
            jsonschema.validate(body, US_SCHEMA)
            tag = r.headers["ETag"]
            assert (await c.get("/api/v1/us/snapshot?tf=today&level=industry&lane=live", headers={"If-None-Match": tag})).status == 304
            r = await c.get("/api/v1/us/snapshot?tf=5m")
            assert r.status == 400 and "today" in (await r.json())["error"]["message"]
            assert (await c.get("/api/v1/us/groups/us:sec:99")).status == 404
            gid = body["groups"][0]["id"]
            g = await (await c.get(f"/api/v1/us/groups/{gid}")).json()
            assert g["group"]["id"] == gid and "children" in g["group"]
            st = await (await c.get(f"/api/v1/us/groups/{gid}/stocks?sort=net&limit=3")).json()
            assert 0 < len(st["stocks"]) <= 3
            one = await (await c.get(f"/api/v1/us/stocks/{st['stocks'][0]['symbol']}")).json()
            assert one["stock"]["symbol"] == st["stocks"][0]["symbol"]
            assert (await c.get("/api/v1/us/schema")).status == 200
            tx_ = await (await c.get("/api/v1/us/taxonomy?depth=1")).json()
            assert {gr["level"] for gr in tx_["groups"]} == {"market", "sector"}
            r = await c.get("/api/v1/us/sse?tf=today&level=sector")
            first = (await r.content.readuntil(b"\n\n")).decode()
            assert first.startswith("event: snapshot") and Idle.n == 1
            r.close()
    asyncio.run(go())


def test_the_map_runs_when_the_view_fails_to_start(cfg, keys, monkeypatch):
    from moneyflow import usmarket
    from moneyflow.engine import Engine
    from moneyflow.server import make_app
    c = cfgmod.deep_merge(cfg, {"us_market": {"enabled": True}})

    def boom(engine):
        raise RuntimeError("synthetic failure")
    monkeypatch.setattr(usmarket, "create", boom)
    eng = Engine(c, keys)
    assert eng.us is None
    make_app(eng, c)                                     # the map's app builds without the view
    monkeypatch.undo()
    eng2 = Engine(c, keys)
    assert eng2.us is not None and not eng2.us.active
    app = make_app(eng2, c)
    assert any(r.resource.canonical == "/api/v1/us/snapshot" for r in app.router.routes() if r.resource is not None)
    eng3 = Engine(cfg, keys)                             # off by default: no view, no routes
    assert eng3.us is None


def test_a_first_run_on_a_weekend_shows_the_last_session_final(tmp_path, keys, small):
    import datetime as dt
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 12, 12, 0))     # Saturday: Friday's session
    svc.activate()
    run_until_ready(svc)
    snap = svc.snapshot("today", "sector", "us:mkt", "reg", "confirmed")
    assert snap["window"]["pinned"] and snap["window"]["trade_date"] == "2026-12-11"
    assert snap["window"]["label"].startswith("LAST SESSION") and snap["market"]["gross_usd"] > 0
    assert dt.date(2026, 12, 11) in svc.closed_out and snap["market"]["est_share"] == 0.0
    ext = svc.snapshot("today", "sector", "us:mkt", "ext", "confirmed")
    assert ext["window"]["pinned"] and 0 < ext["market"]["gross_usd"] < snap["market"]["gross_usd"]


@pytest.mark.parametrize("contact", ["", "me@example.com"])
def test_a_refused_reference_fetch_waits_and_the_view_goes_on(tmp_path, keys, small, contact):
    """Wikipedia refusing the request (its robot policy: 403): asked again each round, a refusal was asked ~1,000
    times in a minute. Once, then again 10 minutes later (a day without a contact: it refuses those); meanwhile the
    view runs with the sectors it has without GICS (the SPDR funds' members, Finnhub's industries)."""
    now = ny_ts(2026, 12, 8, 11, 0)
    host, svc = make_service(tmp_path, keys, now, contact=contact)
    real, wiki, ssga = host.session.get, [], []

    def refusing(url, params=None, headers=None, timeout=None):
        if "wikipedia" in url:
            wiki.append(headers)
            return us_fake._Resp(403, "Please respect our robot policy")
        if "ssga.com" in url:
            ssga.append((headers or {}).get("User-Agent") or "")
        return real(url, params, headers, timeout)
    host.session.get = refusing
    svc.activate()
    run_until_ready(svc)
    assert len(wiki) == 1 and "moneyflow/" in wiki[0]["User-Agent"] and "aiohttp/" in wiki[0]["User-Agent"]
    snap = svc.snapshot("today", "sector", "us:mkt", "reg", "confirmed")
    assert snap["taxonomy"]["id"] == "sectors-approx" and len(snap["groups"]) >= 11 and snap["market"]["gross_usd"] > 0
    assert (contact in wiki[0]["User-Agent"]) if contact else ("@" not in wiki[0]["User-Agent"])
    # r23b's review: the contact goes to Wikipedia only (State Street's downloads carry none); without GICS the
    # notices name the sources in use (not Wikipedia) and the share the SPDR funds placed is said
    assert ssga and not any("@" in a for a in ssga)
    assert tx.NOTICE_GICS not in snap["notices"] and 0 < snap["taxonomy"]["ssga_share"] <= snap["taxonomy"]["approx_share"]
    # F6: a loop task's new grouping is built by the next round (a read in the worker never sees the tree gone)
    tree0 = svc.tree
    asyncio.run(svc._job_sectors(host.t + 8 * 86400))
    assert svc.tree is tree0 and svc._regroup
    asyncio.run(svc.round())
    assert svc.tree is not tree0 and not svc._regroup
    if not contact:
        assert any("contact" in e["error"] for e in svc.status()["errors"])
    for _ in range(3):
        asyncio.run(svc.round())
    assert len(wiki) == 1
    host.t = now + 601
    asyncio.run(svc.round())
    assert len(wiki) == (2 if contact else 1)
    if not contact:
        host.t = now + 86401
        run_until_ready(svc)
        assert len(wiki) == 2


def test_a_symbol_alpaca_refuses_is_found_once_and_left_out(tmp_path, keys, small):
    """One invalid symbol fails a whole chunk (400, by design): bisected down to it, quarantined, and not asked again
    (found again in every session's request, it cost ~2 log2(chunk) requests each time); its buckets unknown."""
    from moneyflow.usmarket import book as B
    now = ny_ts(2026, 12, 8, 11, 0)
    host, svc = make_service(tmp_path, keys, now)
    real, refused = host.session._bars, []

    def refusing(q):
        if "S005" in q["symbols"].split(",") and q["timeframe"] != "1Day":
            refused.append(q["symbols"])
            return us_fake._Resp(400, '{"message":"invalid symbol: S005"}')
        return real(q)
    host.session._bars = refusing
    svc.activate()
    run_until_ready(svc)
    assert "S005" in svc.quarantine
    singles = [r for r in refused if r == "S005"]
    assert len(singles) == 1                                   # found once, never asked again
    i = svc.sym_index["S005"]
    assert svc.book.state[70][i] == B.UNKNOWN and svc.snapshot("today", "stock", "us:mkt")["stocks"]


# ── fixes found by the live run ──────────────────────────────────────────────────────────────────
def test_todays_catch_up_comes_before_history(tmp_path, keys, small):
    """The design's priorities: the lanes (today's catch-up first), then history beside them. A first run used to
    fetch all of history first (~55 requests a session at 1,500 stocks: ~30 minutes) before today's first bar."""
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0))
    svc.activate()
    run_until_ready(svc)
    five = [c for c in host.session.calls if "timeframe=5Min" in c]
    assert "start=2026-12-08T09:00:00Z" in five[0]                       # 04:00 New York: today's catch-up
    assert svc.status()["backfill"]["state"] == "done" and svc.status()["warmup"]["baseline_sessions"] == 9


def test_before_the_open_the_regular_view_is_the_last_session(tmp_path, keys, small):
    """04:00-09:30 on a trading day: REG (and its 1H) show the last session, pinned, read from its day file (they
    read today's empty book: "LAST SESSION · Tue 1 Dec · final" with $0 and 1,500 stocks unchanged); EXT and ALL
    show today's pre-market so far."""
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 6, 0))   # Tuesday 06:00 New York
    svc.activate()
    run_until_ready(svc)
    reg = svc.snapshot("today", "sector", "us:mkt", "reg", "confirmed")
    jsonschema.validate(reg, US_SCHEMA)
    assert reg["window"]["pinned"] and reg["window"]["trade_date"] == "2026-12-07"
    assert reg["window"]["next_regular_open"].startswith("2026-12-08T14:30")
    m = reg["market"]
    assert m["gross_usd"] > 0 and m["ret_pct"] is not None and m["breadth"]["unch"] < m["members"]
    assert m["rvol"] is not None and reg["warmup"]["baseline_sessions"] == 8   # (its own session left out)
    hr = svc.snapshot("1h", "sector", "us:mkt", "reg", "confirmed")
    assert hr["window"]["pinned"] and hr["window"]["trade_date"] == "2026-12-07"
    assert 0 < hr["market"]["gross_usd"] < m["gross_usd"]
    ext = svc.snapshot("today", "sector", "us:mkt", "ext", "confirmed")
    assert not ext["window"]["pinned"] and ext["window"]["trade_date"] == "2026-12-08" and ext["market"]["gross_usd"] > 0
    one = svc.stock("S001")["stock"]
    assert one["gross_usd"] > 0 and one["ret_pct"] is not None


def test_an_unfinished_day_is_never_written_when_the_trade_date_turns(tmp_path, keys, small):
    """A run whose confirmed lane had not covered the day when the trade date turned (04:00): no day file of it
    (an empty one stood for the session and kept history from fetching it); history fetches its regular session."""
    import datetime as dt
    from moneyflow.usmarket import store
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 3, 30))  # Tuesday 03:30: Monday's trade date
    svc.activate()
    run_until_ready(svc)
    mon = dt.date(2026, 12, 7)
    path = store.day_path(svc.base, mon)
    assert svc.book.date == mon and path.exists()                        # (its whole day, closed out)
    path.unlink()
    svc.closed_out.discard(mon)
    svc.confirmed_k = 100                                                # as if the lane had stopped at 12:20
    host.t = ny_ts(2026, 12, 8, 4, 5)
    asyncio.run(svc._ensure_book(dt.date(2026, 12, 8)))
    assert not path.exists()
    run_until_ready(svc)
    head, cols = store.read_day(path)
    assert sum(cols["gross"][70]) > 0                                     # history's (its regular session, and
    assert head["ext"] and sum(cols["gross"][20]) > 0                     # being a newest one, its extended hours)


def test_history_leaves_todays_live_estimate_alone(tmp_path, keys, small):
    """A history session shares bucket numbers with today, not days: it once pruned today's IEX tail and fed the
    nowcast's IEX share with a past day's bars."""
    import datetime as dt
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0))
    svc.activate("live")
    run_until_ready(svc)
    tail, a, b = dict(svc.tail), list(svc.iex_a), list(svc.iex_b)
    assert tail
    snap = (svc.tree, list(svc.symbols), dict(svc.sym_index), list(svc.s5), list(svc.u), svc._tree_gen)
    assert asyncio.run(svc._history_session(dt.date(2026, 11, 20), snap))
    assert svc.tail == tail and svc.iex_a == a and svc.iex_b == b


def test_the_tables_reuse_the_days_they_have(tmp_path, keys, small, monkeypatch):
    """History arrives a session at a time: each rebuild aggregated every day again (~1 s each at 1,500 stocks,
    over 20 rebuilds). A day is aggregated once per tree and anchor."""
    import os
    import time as _t
    from moneyflow.usmarket import store
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0))
    svc.activate()
    run_until_ready(svc)
    real, reads_ = store.read_day, []

    def counting(path):
        reads_.append(path.stem)
        return real(path)
    monkeypatch.setattr(store, "read_day", counting)
    asyncio.run(svc._job_tables())
    assert reads_ == [] and len(svc.tables) == 9
    days = store.days_on_disk(svc.base)
    p = store.day_path(svc.base, days[0])
    head, cols = real(p)
    store.write_day(svc.base, days[0], head["symbols"], cols)              # the oldest day written again
    later = _t.time_ns() + 10 ** 9
    os.utime(p, ns=(later, later))
    asyncio.run(svc._job_tables())
    assert reads_ == [days[0].isoformat(), days[1].isoformat()]           # that day and the one it anchors


def test_a_new_classification_keeps_todays_book(tmp_path, keys, small):
    """The weekly classification refresh (or the first one after a refused fetch) re-groups today's book: no
    catch-up again."""
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0))
    svc.activate()
    run_until_ready(svc)
    n0 = len([c for c in host.session.calls if "timeframe=5Min" in c])
    gross0 = svc.snapshot("today", "sector", "us:mkt", "reg", "confirmed")["market"]["gross_usd"]
    svc.tree = None                                                      # (as after a new classification)
    run_until_ready(svc)
    assert len([c for c in host.session.calls if "timeframe=5Min" in c]) == n0
    assert svc.snapshot("today", "sector", "us:mkt", "reg", "confirmed")["market"]["gross_usd"] == pytest.approx(gross0)


def test_refused_keys_are_not_asked_again_every_round(tmp_path, keys, small):
    """Alpaca refusing this module's own requests (401/403): standing by for 10 minutes (it was asked again every
    2 seconds)."""
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0))
    real = host.session._bars
    host.session._bars = lambda q: us_fake._Resp(401, '{"message":"unauthorized"}')
    svc.activate()
    for _ in range(6):
        asyncio.run(svc.round())
    asked = len([c for c in host.session.calls if "/v2/stocks/bars" in c])
    assert svc.state == "failed" and asked == 1 and svc.next_interval() >= 5.0
    host.session._bars = real
    host.t += 601
    run_until_ready(svc)
    assert svc.state == "ready"


def test_the_weekly_refresh_waits_for_history(tmp_path, keys, small):
    """The universe's re-rank asks the budget last: behind a running back-fill its requests would hold the round
    (and the lanes) until history was in. It waits for history instead."""
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 12, 12, 0))      # Saturday: outside the day session
    svc.activate()
    run_until_ready(svc)
    svc.universe["ranked_ts"] -= 8 * 86400                                     # a week and a day old
    svc.universe["tried_ts"] = svc.universe["ranked_ts"]

    def daily():
        return len([c for c in host.session.calls if "timeframe=1Day" in c])

    async def go():
        svc._backfill_task = asyncio.get_running_loop().create_future()        # history still coming in
        n = daily()
        await svc.round()
        assert daily() == n
        svc._backfill_task.set_result(None)
        await svc.round()
        assert daily() > n
    asyncio.run(go())


# ── 1W and 1M ────────────────────────────────────────────────────────────────────────────────────
def test_week_and_month_add_whole_sessions(tmp_path, keys, small):
    """1W / 1M: the past sessions' regular totals from history plus today's from the book; their baselines: flow z
    from daily phi (iid), rvol from the earlier blocks (1M: a year of daily bars), z from daily returns."""
    import datetime as dt
    from moneyflow.usmarket import store
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0), history_sessions=22)
    svc.activate()
    run_until_ready(svc)
    wk = svc.snapshot("1w", "sector", "us:mkt", "reg", "confirmed")
    jsonschema.validate(wk, US_SCHEMA)
    assert wk["window"]["sessions"] == 5 and not wk["window"]["pinned"]
    today = svc.snapshot("today", "sector", "us:mkt", "reg", "confirmed")["market"]["gross_usd"]
    past = 0.0
    for d in (dt.date(2026, 12, 2), dt.date(2026, 12, 3), dt.date(2026, 12, 4), dt.date(2026, 12, 7)):
        head, cols = store.read_day(store.day_path(svc.base, d))
        past += sum(sum(x for x in cols["gross"][k] if x == x) for k in range(66, 145))
    m = wk["market"]
    assert m["gross_usd"] == pytest.approx(past + today, rel=1e-5)
    assert m["flow_z"] is not None and m["rvol"] is not None and m["z"] is not None
    assert abs(sum(g["gross_usd"] for g in wk["groups"]) - m["gross_usd"]) < 1e-6 * m["gross_usd"]
    mo = svc.snapshot("1m", "sector", "us:mkt", "reg", "confirmed")
    jsonschema.validate(mo, US_SCHEMA)
    assert mo["window"]["sessions"] == 21 and mo["market"]["rvol"] is not None       # (a year of daily bars)
    assert mo["groups"][0]["rvol_basis"].startswith("daily bars") and mo["market"]["z"] is not None
    st = svc.snapshot("1w", "stock", "us:sec:10", "reg", "confirmed")["stocks"]
    assert st and all(s["flow_z"] is not None and s["ret_pct"] is not None for s in st)
    mv = svc.movers("1w", "net", "stock", 3)
    assert len(mv["top"]) == 3 and mv["top"][0]["net_usd"] >= mv["top"][-1]["net_usd"] >= mv["bottom"][0]["net_usd"]


def test_a_view_always_on_never_shows_an_empty_market_while_it_loads(tmp_path, keys, small):
    """activate = "always": after a start in market hours the view answered "$0 traded since 09:30" until today's
    bars were in (its state was "idle", not "warming")."""
    from moneyflow.usmarket.service import NotReady
    _host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0), activate="always")
    assert svc.active and svc.state == "warming"
    loading = 0

    async def go():
        nonlocal loading
        for _ in range(60):
            await svc.round()
            if svc.ready():
                try:
                    assert svc.snapshot("today", "sector")["market"]["gross_usd"] > 0
                    return
                except NotReady:
                    loading += 1
            if svc._backfill_task is not None and not svc._backfill_task.done():
                await svc._backfill_task
    asyncio.run(go())
    assert loading and svc.snapshot("today", "sector")["market"]["gross_usd"] > 0


def test_week_and_month_through_the_api(tmp_path, keys, small):
    from aiohttp import web
    from aiohttp.test_utils import TestClient, TestServer
    from moneyflow.usmarket import api

    class Idle:
        def stream_opened(self):
            pass

        def stream_closed(self):
            pass
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0), history_sessions=22)
    svc.activate()
    run_until_ready(svc)

    async def go():
        app = web.Application()
        api.add_routes(app, svc, Idle())
        async with TestClient(TestServer(app)) as c:
            r = await c.get("/api/v1/us/snapshot?tf=1w&session=ext")
            assert r.status == 400 and "regular" in (await r.json())["error"]["message"]
            r = await c.get("/api/v1/us/snapshot?tf=1m&level=industry")
            assert r.status == 200 and (await r.json())["window"]["sessions"] == 21
            r = await c.get("/api/v1/us/movers?tf=1w&by=flow_z&level=sector&n=2")
            body = await r.json()
            assert r.status == 200 and len(body["top"]) == 2 and body["by"] == "flow_z"
            jsonschema.validate(body, {**US_SCHEMA["$defs"]["movers"], "$defs": US_SCHEMA["$defs"]})
            assert (await c.get("/api/v1/us/movers?by=volume")).status == 400
            for path, by in (("", "net"), ("?tf=1h", "net"), ("?tf=1w", "flow_z"), ("?level=sector", "flow_z")):
                body = await (await c.get(f"/api/v1/us/movers{path}")).json()           # (`by` not said)
                assert body["by"] == by and (body["top"] or by == "flow_z")
    asyncio.run(go())


def test_the_daily_bars_are_fetched_whole_then_topped_up(tmp_path, keys, small):
    """A year of daily bars once (and weekly), then each completed session alone: 2 requests, not ~40."""
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0), history_sessions=22)
    svc.activate()
    run_until_ready(svc)
    meta = json.loads((svc.base / "daily.json").read_text())
    assert meta["last"] == "2026-12-07" and meta["sessions"] > 240 and svc.daily is not None
    n0 = len([c for c in host.session.calls if "timeframe=1Day" in c])
    host.t = ny_ts(2026, 12, 9, 11, 0)                                   # the next day: one new session
    run_until_ready(svc)
    new = [c for c in host.session.calls if "timeframe=1Day" in c][n0:]
    assert new and all("start=2026-12-08T05:00:00Z" in c for c in new)
    assert json.loads((svc.base / "daily.json").read_text())["last"] == "2026-12-08"


def test_rotation_in_the_snapshot(tmp_path, keys, small):
    """Every sector has an arrow or a reason; rel_z against the parent in each window; edges=none switches them off."""
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0), history_sessions=22)
    svc.activate()
    run_until_ready(svc)
    for tf in ("today", "1h", "1w", "1m"):
        snap = svc.snapshot(tf, "sector", "us:mkt", "reg", "confirmed")
        jsonschema.validate(snap, US_SCHEMA)
        ids = {g["id"] for g in snap["groups"]}
        linked = {e["from"] for e in snap["edges"]} | {e["to"] for e in snap["edges"]}
        assert linked <= ids and ids == linked | set(snap["no_edge"]), tf
        assert snap["no_edge"]["us:sec:00"]["code"] == "unclassified" and snap["edges_basis"] == "relative"
        assert all(g["rel_z"] is not None for g in snap["groups"]), tf
    sub = svc.snapshot("today", "industry_group", "us:sec:10", "reg", "confirmed")
    assert sub["groups"] and all("rel_z" in g for g in sub["groups"])
    off = svc.snapshot("today", "sector", "us:mkt", "reg", "confirmed", edges="none")
    assert off["edges"] == [] and off["no_edge"] == {} and off["edges_basis"] == "none"


def test_finnhub_labels_place_the_unclassified_and_caps_weigh_the_index(tmp_path, keys, small, monkeypatch):
    """After history: Finnhub's profiles and peers (its own budget, the key in a header); the peer vote where the
    leave-one-out gate passes, the industry crosswalk for an ADR; cap weights; a month's cache asks nothing again."""
    from moneyflow.usmarket import labels as LB
    monkeypatch.setattr(LB, "LOO_MIN_N", 3)                     # (a synthetic market of 40: 12 votes)
    monkeypatch.setattr(LB, "XWALK_MIN", 3)
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0))
    svc.activate()
    run_until_ready(svc)
    c = svc.cls
    assert c["S036"] == {"code": "251010", "class_source": "finnhub_peers", "class_depth": 3, "approx": True}
    assert c["S039"]["code"] == "4010" and c["S039"]["class_source"] == "finnhub_industry"
    snap = svc.snapshot("today", "sector", "us:mkt", "reg", "confirmed")
    jsonschema.validate(snap, US_SCHEMA)
    assert "us:sec:00" not in {g["id"] for g in snap["groups"]} and snap["taxonomy"]["approx_share"] > 0
    assert any("Finnhub" in n for n in snap["notices"])
    lab = svc.status()["labels"]
    assert lab["state"] == "done" and lab["gate"]["6"] == 1.0 and lab["approx_stocks"] == 4
    assert svc.cap_real[svc.sym_index["S037"]] and not svc.cap_real[svc.sym_index["S039"]]
    assert {g["weights"] for g in snap["groups"]} <= {"cap", "cap and dollars traded"}
    calls = [u for u in host.session.calls if "finnhub.io" in u]
    assert calls and not any("token" in u.lower() for u in calls)
    n = len(calls)
    run_until_ready(svc)
    assert len([u for u in host.session.calls if "finnhub.io" in u]) == n


def test_finnhub_refusing_the_key_leaves_the_view_as_it_was(tmp_path, keys, small):
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0))
    real = host.session._finnhub
    host.session._finnhub = lambda path, q, h: us_fake._Resp(401, '{"error":"Invalid API key"}')
    svc.activate()
    run_until_ready(svc)
    assert svc.status()["labels"]["state"] == "refused" and svc.state == "ready"
    assert len([u for u in host.session.calls if "finnhub.io" in u]) == 1          # once, then a day's wait
    assert any("Finnhub" in e["error"] for e in svc.status()["errors"])
    host.session._finnhub = real


# ── the API for other apps: fields, CSV, history, export, the WebSocket, the client ───────────────
class _Idle:
    n = 0

    def stream_opened(self):
        _Idle.n += 1

    def stream_closed(self):
        _Idle.n -= 1


def _ready_service(tmp_path, keys, **cfg):
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0), **cfg)
    svc.activate()
    run_until_ready(svc)
    return host, svc


def test_fields_csv_history_and_export(tmp_path, keys, small):
    from aiohttp import web
    from aiohttp.test_utils import TestClient, TestServer
    from moneyflow.usmarket import api, service as S
    host, svc = _ready_service(tmp_path, keys)
    day = svc.tables.days[-1].date.isoformat()

    async def go():
        app = web.Application()
        api.add_routes(app, svc, _Idle())
        async with TestClient(TestServer(app)) as c:
            core = await (await c.get("/api/v1/us/snapshot?fields=core")).json()
            assert all(set(g) <= set(S.CORE_FIELDS) for g in core["groups"]) and "rel_z" in core["groups"][0]
            few = await (await c.get("/api/v1/us/snapshot?fields=net_usd,flow_z")).json()
            # (what the schema requires of a row stays: name, level, its dollars)
            assert all({"net_usd", "flow_z"} <= set(g) <= {"id", "name", "level", "gross_usd", "net_usd", "flow_z"}
                       for g in few["groups"])
            r = await c.get("/api/v1/us/snapshot?format=csv&fields=core")
            text = await r.text()
            assert r.content_type == "text/csv" and text.splitlines()[0].startswith("id,name,level")
            assert len(text.strip().splitlines()) == 1 + len(core["groups"])
            nx = await (await c.get("/api/v1/us/snapshot?level=next&parent=us:sec:10")).json()
            lv = await (await c.get(f"/api/v1/us/snapshot?level={nx['level']}&parent={nx['parent']}")).json()
            rows = nx.get("groups") or nx["stocks"]
            assert rows and rows == (lv.get("groups") or lv["stocks"])
            r = await c.get("/api/v1/us/snapshot?level=next&parent=us:sec:99")
            assert r.status == 404 and (await r.json())["error"]["code"] == "not_found"
            assert (await c.get("/api/v1/us/movers?level=next")).status == 400
            # as CSV, a level with no groups below its parent gives its stocks (it was an empty file)
            sub = next(g for g in svc.tree.ids if g.startswith("us:sub:"))
            r = await c.get(f"/api/v1/us/snapshot?format=csv&level=industry&parent={sub}")
            lines = (await r.text()).splitlines()
            assert lines[0].startswith("id,symbol,") and len(lines) > 1 and r.content_type == "text/csv"
            r = await c.get("/api/v1/us/movers?format=csv&by=net&level=sector&n=2")
            assert (await r.text()).splitlines()[0].startswith("side,") and r.content_type == "text/csv"
            h = await (await c.get("/api/v1/us/history/us:sec:10?res=1d")).json()
            assert h["columns"] == ["t", "index", "gross_usd", "net_usd", "confirmed"] and len(h["points"]) >= 9
            assert h["points"][-1][0] == "2026-12-08" and h["points"][1][1] is not None
            h5 = await (await c.get("/api/v1/us/history/us:sec:10?res=5m")).json()
            assert h5["points"][0][0].startswith("2026-12-08T14:30") and len(h5["points"]) == 85 - 66
            assert h5["session_points"] == 79 and "session_points" not in h
            assert [p[4] for p in h5["points"]] == [66 + j < svc.confirmed_k for j in range(19)]   # (an empty one is not confirmed)
            assert (await c.get("/api/v1/us/history/us:sec:99")).status == 404
            r = await c.get(f"/api/v1/us/export/{day}?format=csv")
            lines = (await r.text()).splitlines()
            assert lines[0] == ",".join(S.EXPORT_COLUMNS) and len(lines) == 1 + len(svc.tree)
            js = await (await c.get(f"/api/v1/us/export/{day}")).json()
            assert js["export"] == "moneyflow.us.export/1" and js["rows"][0]["id"] == "us:mkt"
            assert len((await (await c.get(f"/api/v1/us/export/{day}?format=jsonl")).text()).splitlines()) == len(svc.tree)
            assert (await c.get("/api/v1/us/export/1999-01-01")).status == 404
            assert (await c.get("/api/v1/us/snapshot?format=xml")).status == 400
            r = await c.get("/api/v1/us/sse?topic=movers&by=net&level=sector")
            assert (await r.content.readuntil(b"\n\n")).decode().startswith("event: movers")
            r.close()
    asyncio.run(go())
    man = json.loads((svc.base / "exports" / "manifest.json").read_text())
    assert man["schema"] == "moneyflow.us.export/1" and day in man["sessions"] and man["net_size"] == bvc.NET_SIZE


def test_a_session_can_be_exported_once_its_day_is_over(tmp_path, keys, small):
    """Found live on Christmas Eve: other apps could not have the finished session until the next trading day, on
    Monday. From its close-out on it is there, the same rows history gives later."""
    day = "2026-12-07"
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 7, 19, 0))
    svc.activate()
    run_until_ready(svc)
    with pytest.raises(KeyError):
        svc.export(day)                                      # (its day still runs)
    host.t = ny_ts(2026, 12, 7, 20, 40)
    svc.activate()
    run_until_ready(svc)
    assert not any(a.date.isoformat() == day for a in svc.tables.days)
    rows = svc.export(day)
    host.t = ny_ts(2026, 12, 8, 6, 0)
    svc.activate()
    run_until_ready(svc)
    assert any(a.date.isoformat() == day for a in svc.tables.days)
    later = svc.export(day)
    assert len(rows) == len(later) == len(svc.tree) and rows[0]["gross_usd"] > 0
    for a, b in zip(rows, later):
        assert (a["id"], a["gross_usd"], a["net_usd"]) == (b["id"], b["gross_usd"], b["net_usd"])
        assert a["ret_pct"] == pytest.approx(b["ret_pct"], abs=0.01), a["id"]


def test_the_exports_older_nets_are_converted_once(tmp_path, monkeypatch):
    """A file whose nets have another size (its manifest names none: 1) is written again at today's, once, whether or
    not a run stops on the way."""
    from moneyflow.usmarket import service as S
    monkeypatch.setattr(bvc, "NET_SIZE", 0.2)
    f, m = tmp_path / "groups_daily.csv", tmp_path / "manifest.json"
    head = ",".join(S.EXPORT_COLUMNS)
    old = [head, '2026-12-01,us:mkt,US market,market,,1500,1000.0,100.0,0.1,2.3', "2026-12-01,us:igp:1,'=A,industry_group,us:mkt,3,0.0,0.0,,",
           '2026-12-01,us:igp:2,"B, C",industry_group,us:mkt,3,50.0,-1.5,-0.03,0.1', "a line someone typed"]
    new = [head, '2026-12-01,us:mkt,US market,market,,1500,1000.0,20.0,0.02,2.3', "2026-12-01,us:igp:1,'=A,industry_group,us:mkt,3,0.0,0.0,,",
           '2026-12-01,us:igp:2,"B, C",industry_group,us:mkt,3,50.0,-0.3,-0.006,0.1', "a line someone typed"]
    read = lambda: f.read_text(encoding="utf-8").splitlines()

    def start():
        f.write_text("\n".join(old) + "\n", encoding="utf-8")
        store.write_json(m, {"sessions": ["2026-12-01"]})
        return store.read_json(m)
    man = start()
    S.UsMarketService._export_size(tmp_path, man)
    assert read() == new and store.read_json(m) == {"sessions": ["2026-12-01"], "net_size": 0.2}
    S.UsMarketService._export_size(tmp_path, store.read_json(m))
    assert read() == new and sorted(x.name for x in tmp_path.iterdir()) == ["groups_daily.csv", "manifest.json"]
    # stopped before the manifest says so (the file is still the old one), or between it and the swap
    real, real_json = store.swap_in, store.write_json

    def refuse(*a):
        raise PermissionError(13, "in use")
    for name, back in (("write_json", real_json), ("swap_in", real)):
        man = start()
        monkeypatch.setattr(store, name, refuse)
        with pytest.raises(OSError):
            S.UsMarketService._export_size(tmp_path, man)
        monkeypatch.setattr(store, name, back)
        assert read() == old
        S.UsMarketService._export_size(tmp_path, store.read_json(m))
        assert read() == new and not (tmp_path / "groups_daily.csv.new").exists()


def test_the_us_websocket(tmp_path, keys, small, monkeypatch):
    from aiohttp import web
    from aiohttp.test_utils import TestClient, TestServer
    from moneyflow.usmarket import api
    host, svc = _ready_service(tmp_path, keys)
    monkeypatch.setattr(api, "WS_MAX_SUBS", 3)

    async def go():
        app = web.Application()
        api.add_routes(app, svc, _Idle())
        async with TestClient(TestServer(app)) as c:
            ws = await c.ws_connect("/api/v1/us/ws")
            hello = await ws.receive_json()
            assert hello["type"] == "hello" and "snapshot" in hello["topics"] and _Idle.n == 1
            await ws.send_json({"op": "subscribe", "id": "a", "topic": "snapshot", "level": "sector", "fields": "core"})
            got = {}
            while "a" not in got:
                m = await ws.receive_json()
                if m["type"] == "snapshot":
                    got[m["sub"]] = m
            assert got["a"]["data"]["groups"] and set(got["a"]["data"]["groups"][0]) <= set(__import__(
                "moneyflow.usmarket.service", fromlist=["x"]).CORE_FIELDS)
            await ws.send_json({"op": "subscribe", "id": "g", "topic": "group", "group": "us:sec:10"})
            await ws.send_json({"op": "subscribe", "id": "b", "topic": "nonsense"})
            await ws.send_json({"op": "subscribe", "id": "c", "topic": "status"})
            await ws.send_json({"op": "subscribe", "id": "d", "topic": "status"})          # the 4th: over 3
            await ws.send_str("not json")
            await ws.send_json({"op": "unsubscribe", "id": "a"})
            seen = []
            for _ in range(40):
                m = await asyncio.wait_for(ws.receive_json(), 10)
                seen.append((m["type"], m.get("sub"), (m.get("error") or {}).get("code")))
                if ("unsubscribed", "a", None) in seen and any(t == "group" for t, *_ in seen):
                    break
            assert ("group", "g", None) in seen and ("error", "b", "bad_param") in seen
            assert ("error", "d", "too_many_subscriptions") in seen and ("error", None, "bad_message") in seen
            await ws.close()
            await asyncio.sleep(0.05)
            assert _Idle.n == 0
    _Idle.n = 0
    asyncio.run(go())


def _serve_thread(svc):
    import threading
    from aiohttp import web
    from moneyflow.usmarket import api
    loop = asyncio.new_event_loop()
    box, started = {}, threading.Event()

    def run():
        asyncio.set_event_loop(loop)
        app = web.Application()
        api.add_routes(app, svc, _Idle())
        runner = web.AppRunner(app)
        loop.run_until_complete(runner.setup())
        site = web.TCPSite(runner, "127.0.0.1", 0)
        loop.run_until_complete(site.start())
        box["port"] = site._server.sockets[0].getsockname()[1]
        box["runner"] = runner
        started.set()
        loop.run_forever()
    threading.Thread(target=run, daemon=True).start()
    assert started.wait(10)

    def stop():
        asyncio.run_coroutine_threadsafe(box["runner"].cleanup(), loop).result(10)
        loop.call_soon_threadsafe(loop.stop)
    return box["port"], stop


def test_the_python_client_and_the_example_over_rest_ws_and_files(tmp_path, keys, small):
    """The example client works over REST, the WebSocket and the export file (Phase 2's bar)."""
    import importlib.util
    from moneyflow.client import MoneyFlowClient
    host, svc = _ready_service(tmp_path, keys)
    port, stop = _serve_thread(svc)
    try:
        c = MoneyFlowClient(f"http://127.0.0.1:{port}", timeout=20)
        assert c.us.index()["schema"] == "moneyflow.us/1" and c.us.status()["state"] == "ready"
        snap = c.us.snapshot(level="sector", fields="core")
        assert snap["groups"] and c.us.group("us:sec:10")["group"]["id"] == "us:sec:10"
        assert c.us.stocks("us:sec:10", limit=2)["stocks"] and c.us.stock("S000")["stock"]["symbol"] == "S000"
        assert c.us.movers(tf="1w", by="net", level="sector", n=2)["top"]
        assert c.us.history("us:sec:10")["points"] and c.us.taxonomy(depth=1)["groups"]
        day = svc.tables.days[-1].date.isoformat()
        assert c.us.export(day, fmt="csv").startswith("date,id,name")
        changed, a = c.us.poll("snapshot", tf="today", level="sector")
        unchanged, b = c.us.poll("snapshot", tf="today", level="sector")
        assert changed and not unchanged and a == b
        spec = importlib.util.spec_from_file_location("us_example", Path(__file__).resolve().parents[1] / "examples" / "us_client.py")
        ex = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(ex)
        lines = ex.one_read(c)
        assert lines[0].startswith("Tue 8 Dec") and any("week's top" in x for x in lines)
        streamed = asyncio.run(asyncio.wait_for(ex.stream(c, limit=1), 30))
        assert len(streamed) == 1 and "net" in streamed[0]
        assert ex.files(tmp_path)[0].startswith("2026-12-07 ")
    finally:
        stop()


# ── sector ETF activity ──────────────────────────────────────────────────────────────────────────
def test_sector_etf_activity_beside_the_groups(tmp_path, keys, small):
    """18 funds read as the stocks are, in the stocks' own requests, with their own history (1-2 requests a
    session); never inside a stock group; at the market's sector level only."""
    from moneyflow.usmarket import etf as ETF, store
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0))
    svc.activate("live")
    run_until_ready(svc)
    snap = svc.snapshot("today", "sector", "us:mkt", "reg", "live")
    jsonschema.validate(snap, US_SCHEMA)
    ea = snap["etf_activity"]
    assert ea["title"] == ETF.TITLE and [r["symbol"] for r in ea["rows"]] == list(ETF.ETFS)
    assert all(r["gross_usd"] > 0 and r["rvol"] is not None and r["flow_z"] is not None for r in ea["rows"])
    assert any(r["est_share"] > 0 for r in ea["rows"])                     # the live lane's newest minutes
    assert abs(sum(g["gross_usd"] for g in snap["groups"]) - snap["market"]["gross_usd"]) < 1e-6 * snap["market"]["gross_usd"]
    stock_ids = {s["symbol"] for s in svc.snapshot("today", "stock", "us:mkt", "reg", "live")["stocks"]}
    assert not stock_ids & set(ETF.ETFS)
    assert len(store.days_on_disk(svc.etf.base)) == 9
    assert "etf_activity" not in svc.snapshot("today", "industry", "us:mkt", "reg", "live")
    assert "etf_activity" not in svc.snapshot("1w", "sector", "us:mkt", "reg", "live")
    fund_calls = [u for u in host.session.calls if "symbols=XLK" in u or "%2CXLK" in u or ",XLK" in u]
    history_only = [u for u in fund_calls if "S000" not in u]
    assert len(history_only) == 9                                           # one request a session (40-stock test)


def test_a_first_runs_estimates_follow_the_iex_shares_once_learned(tmp_path, keys, small):
    """A first run just after the open: its first live round knows no share yet (5.5% for every stock, 8% for every
    fund). Once they are learned the next round estimates all that is not confirmed again, not its newest minutes only."""
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 9, 42) + 30)
    svc.activate("live")
    run_until_ready(svc)
    read = lambda: svc.snapshot("today", "sector", "us:mkt", "reg", "live")                                 # noqa: E731
    d = read()
    assert max(abs(r["rvol"] - 1.0) for r in d["etf_activity"]["rows"]) > 0.3 and d["market"]["est_share"] == 1.0
    assert d["market"]["rvol"] == pytest.approx(1.0, abs=0.1)        # (the market's: its start value is about right)
    host.t += 60                                             # (its newest minutes: 09:41 and 09:42, one bucket of three)
    svc.activate("live")
    run_until_ready(svc)
    d = read()
    assert d["market"]["rvol"] == pytest.approx(1.0, abs=0.03) and d["market"]["est_share"] == 1.0
    assert all(r["rvol"] == pytest.approx(1.0, abs=0.1) for r in d["etf_activity"]["rows"])


def test_a_sector_funds_live_estimate_uses_its_own_iex_share(tmp_path, keys, small):
    """Found by measuring: IEX has 8% of the sector funds' dollars (4 to 13% by fund), and each was scaled up as if it
    had 2.5%: their newest 16-21 minutes read about 3 times too high, 1H about 1.7x usual on a usual day. Learned from
    the priors' sessions in the stocks' own requests; a priors file from before that is asked for again, once."""
    import us_fake as F
    from moneyflow.usmarket import book as B
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0) + 30)
    svc.activate("live")
    run_until_ready(svc)
    asked = lambda h: [q for q in h.session.bar_queries if q["feed"] == "iex" and q["timeframe"] == "5Min"    # noqa: E731
                       and q["start"] < "2026-12-08"]
    assert len(asked(host)) == 3 and all("XLK" in q["symbols"] and "S000" in q["symbols"] for q in asked(host))
    host.t += 60                                             # (a round after the priors came)
    svc.activate("live")
    run_until_ready(svc)
    for tf in ("today", "1h"):
        rows = svc.snapshot(tf, "sector", "us:mkt", "reg", "live")["etf_activity"]["rows"]
        assert all(r["est_share"] > 0.1 and r["rvol"] == pytest.approx(1.0, abs=0.05) for r in rows), (tf, [r["rvol"] for r in rows])
    for i, s in enumerate(svc.etf.symbols):
        assert svc.etf.iex_share(i) == pytest.approx(F.iex_share(s), rel=0.12), s
    bk, before = svc.etf.book, list(svc.etf.iex_b)           # the live lane's own buckets teach it too
    phi = lambda: [bk.net[k][i] / bk.gross[k][i] for k in (81, 82, 83) for i in range(18)]    # noqa: E731
    est = phi()
    assert all(bk.state[k][i] == B.EST for k in (81, 82, 83) for i in range(18))
    host.t += 25 * 60
    svc.activate("live")
    run_until_ready(svc)
    assert all(b > a for a, b in zip(before, svc.etf.iex_b))
    assert all(bk.state[k][i] == B.SIP for k in (81, 82, 83) for i in range(18)) and phi() == pytest.approx(est, abs=1e-6)
    p = svc.base / "iex_priors.json"                         # (from the version before: no funds in it)
    pri = json.loads(p.read_text())
    old = {"dates": pri["dates"], **{x: {s: v for s, v in pri[x].items() if s not in F.ETF_SYMBOLS} for x in ("a", "b")}}
    p.write_text(json.dumps(old))
    host2, svc2 = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 30))
    svc2.activate()
    run_until_ready(svc2)
    assert len(asked(host2)) == 3 and json.loads(p.read_text())["funds"] is True
    assert svc2.etf.iex_share(17) == pytest.approx(F.iex_share("GDX"), rel=0.12)


def test_sector_etfs_before_the_open_read_the_last_session(tmp_path, keys, small):
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 6, 0))
    svc.activate()
    run_until_ready(svc)
    ea = svc.snapshot("today", "sector", "us:mkt", "reg", "confirmed")["etf_activity"]
    assert all(r["gross_usd"] > 0 and r["status"] == "final" for r in ea["rows"])


# ── the extended hours' history, IEX's priors ────────────────────────────────────────────────────
def test_extended_hours_history_gives_ext_and_all_their_baselines(tmp_path, keys, small):
    """History's newest sessions get their pre- and post-market (two requests a session at this size); EXT and ALL
    then read rvol and flow z against the same clock window of those sessions; no price z for them."""
    from moneyflow.usmarket import store
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0))
    svc.activate()
    run_until_ready(svc)
    heads = [store.read_head(store.day_path(svc.base, d)) for d in svc._history_dates(svc.book.date)]
    assert all(h["ext"] for h in heads[:9])
    ext = svc.snapshot("today", "sector", "us:mkt", "ext", "confirmed")
    jsonschema.validate(ext, US_SCHEMA)
    m = ext["market"]
    assert m["gross_usd"] > 0 and m["rvol"] is not None and m["flow_z"] is not None and m["z"] is None
    al = svc.snapshot("today", "sector", "us:mkt", "all", "confirmed")["market"]
    assert al["rvol"] is not None and al["gross_usd"] > m["gross_usd"]
    pre = [u for u in host.session.calls if "timeframe=5Min" in u and "T09:00:00Z" in u and "end=" in u
           and "T14:29:59Z" in u]
    assert len(pre) == 9                                                    # one pre-market request a session


def test_iex_priors_teach_each_stock_its_share_before_the_live_lane(tmp_path, keys, small):
    """The newest 3 sessions' IEX 5-minute bars against SIP's: each stock's IEX share from the start (1% to 2.9%
    in the synthetic market), kept across a restart."""
    import us_fake as F
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0))
    svc.activate()
    run_until_ready(svc)
    pri = json.loads((svc.base / "iex_priors.json").read_text())
    assert len(pri["dates"]) == 3
    for s in ("S000", "S009", "S019"):
        assert svc.iex_share(svc.sym_index[s]) == pytest.approx(F.iex_share(s), rel=0.15)
    host2, svc2 = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 5))
    svc2.activate()
    run_until_ready(svc2)
    assert svc2.iex_share(svc2.sym_index["S019"]) == pytest.approx(F.iex_share("S019"), rel=0.15)
    assert not [u for u in host2.session.calls if "feed=iex" in u and "timeframe=5Min" in u]   # (kept)


def test_the_live_estimate_reconciles_with_sip(tmp_path, keys, small):
    """The nowcast's error as the screen shows it: a group's estimate against its SIP dollars, each whole bucket
    the live lane saw (the synthetic IEX share is 1-2.9% by stock: learned from the priors)."""
    t0 = ny_ts(2026, 12, 8, 11, 0)
    host, svc = make_service(tmp_path, keys, t0)
    svc.activate("live")
    run_until_ready(svc)
    for m in range(1, 41):
        host.t = t0 + 60 * m
        svc.activate("live")
        run_until_ready(svc)
    f = svc.freshness()
    assert f["nowcast_buckets"] >= 3 and f["nowcast_median_err_pct"] < 10
    assert f["nowcast_sector_median_err_pct"] < 25


# ── webhooks (opt-in on the map's targets) ───────────────────────────────────────────────────────
class _Hooks:
    def __init__(self, events):
        self.events, self.sent = set(events), []

    def wants(self, e):
        return e in self.events

    def send_event(self, event, data, key=None, min_interval=None, data_schema=None, now=None):
        self.sent.append((event, key, data))
        return 1


def _snap(edges, groups, pinned=False):
    return {"generated_at": "x", "window": {"pinned": pinned}, "market": {}, "edges": edges, "groups": groups,
            "notices": []}


def test_the_us_webhook_events(tmp_path, keys, small, monkeypatch):
    """us_rotation_change when the strongest flow-confirmed sector arrow (weight 1 or more) changes; us_extreme_flow
    once a group a day (|flow z| >= 3 and rvol >= 2); us_session_summary once at 16:25 New York."""
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0))
    svc.activate()
    run_until_ready(svc)
    hooks = svc.webhooks = _Hooks(["us_rotation_change", "us_extreme_flow", "us_session_summary"])
    g = [{"id": "us:sec:10", "name": "A", "flow_z": 3.4, "rvol": 2.2, "net_usd": 1.0, "level": "sector"},
         {"id": "us:sec:45", "name": "B", "flow_z": -0.5, "rvol": 1.0, "net_usd": -1.0, "level": "sector"}]
    e1 = [{"from": "us:sec:45", "to": "us:sec:10", "weight": 1.2, "flow_confirmed": True}]
    e2 = [{"from": "us:sec:10", "to": "us:sec:45", "weight": 1.1, "flow_confirmed": True}]
    snaps = {"sector": _snap(e1, g), "industry": _snap([], [])}
    monkeypatch.setattr(svc, "snapshot", lambda tf, level, *a, **k: snaps[level])
    asyncio.run(svc._webhook_events(host.t))
    assert [s[0] for s in hooks.sent] == ["us_extreme_flow"]                 # (the first arrow: a baseline)
    snaps["sector"] = _snap(e2, g)
    asyncio.run(svc._webhook_events(host.t + 60))
    assert [s[0] for s in hooks.sent] == ["us_extreme_flow", "us_rotation_change"]
    assert hooks.sent[1][2]["from"]["id"] == "us:sec:10" and hooks.sent[1][2]["previous"]["from"] == "us:sec:45"
    snaps["sector"] = _snap([{**e2[0], "flow_confirmed": False}], g)             # price only: no event
    asyncio.run(svc._webhook_events(host.t + 120))
    assert len(hooks.sent) == 2
    host.t = ny_ts(2026, 12, 8, 16, 30)
    asyncio.run(svc._webhook_events(host.t))
    asyncio.run(svc._webhook_events(host.t + 60))
    assert [s[0] for s in hooks.sent].count("us_session_summary") == 1


def test_the_maps_webhooks_send_other_events_only_to_targets_that_name_them():
    """Webhooks.send_event: additive (check() unchanged), the envelope moneyflow.webhook/1, a rate limit per target,
    event and key; a target without the event in its list never gets it."""
    from moneyflow.server import Webhooks

    class Eng:
        seed_state = {"state": "done"}

    async def go():
        wh = Webhooks(Eng(), {"targets": [{"url": "http://a.test/h", "events": ["us_rotation_change"]},
                                          {"url": "http://b.test/h"}]})
        posted = []

        async def post(target, body):
            posted.append((target["url"], body))
        wh._post = post
        assert wh.wants("us_rotation_change") and not wh.wants("us_extreme_flow")
        assert wh.send_event("us_rotation_change", {"generated_at": "t", "x": 1}, key="sectors", min_interval=900,
                             data_schema="moneyflow.us/1", now=1000.0) == 1
        assert wh.send_event("us_rotation_change", {"generated_at": "t"}, key="sectors", min_interval=900, now=1500.0) == 0
        assert wh.send_event("us_rotation_change", {"generated_at": "t"}, key="sectors", min_interval=900, now=1901.0) == 1
        await asyncio.sleep(0)
        assert [u for u, _ in posted] == ["http://a.test/h", "http://a.test/h"]
        body = posted[0][1]
        assert body["schema"] == "moneyflow.webhook/1" and body["event"] == "us_rotation_change"
        assert body["data_schema"] == "moneyflow.us/1" and body["data"]["x"] == 1
    asyncio.run(go())


def test_the_later_history_stages_come_even_when_the_stocks_is_complete(tmp_path, keys, small):
    """An install whose stocks' history is complete (an upgrade, a restart) still fetches the funds' sessions, the
    extended hours and the IEX priors: the back-fill's later stages start on their own work."""
    import shutil
    from moneyflow.usmarket import store
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0))
    svc.activate()
    run_until_ready(svc)
    shutil.rmtree(svc.etf.base / "days")
    (svc.etf.base / "days").mkdir()
    (svc.base / "iex_priors.json").unlink()
    d = svc._history_dates(svc.book.date)[0]
    head, cols = store.read_day(store.day_path(svc.base, d))
    store.write_day(svc.base, d, head["symbols"], cols, ext=False)          # (as a regular-only session)
    host2, svc2 = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 5))
    svc2.activate()
    run_until_ready(svc2)
    assert len(store.days_on_disk(svc2.etf.base)) == 9 and (svc2.base / "iex_priors.json").exists()
    assert store.read_head(store.day_path(svc2.base, d))["ext"] and svc2.backfill["state"] == "done"


# ── the standalone server (Phase 4 option) ───────────────────────────────────────────────────────
def test_the_standalone_server_has_the_maps_guard_and_its_own_page(tmp_path, keys, small):
    """python -m moneyflow.usmarket serve: the map's guard (factored out unchanged) in front of the same API, a page
    of the view alone; its own round loop (a kick wakes it)."""
    from aiohttp import web
    from aiohttp.test_utils import TestClient, TestServer
    from moneyflow.usmarket import standalone
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0))
    svc.activate()
    run_until_ready(svc)

    async def go():
        app = standalone.make_app(svc, {"server": {"token": "t0k3n"}})
        async with TestClient(TestServer(app)) as c:
            assert (await c.get("/api/v1/us/snapshot")).status == 401
            r = await c.get("/api/v1/us/snapshot?token=t0k3n")
            assert r.status == 200 and (await r.json())["schema"] == "moneyflow.us/1"
            assert r.headers["Access-Control-Allow-Origin"] == "*"
            r = await c.get("/", allow_redirects=False)
            assert r.status == 302 and r.headers["Location"].startswith("/us.html")
            page = await (await c.get("/us.html")).text()
            assert "/static/us.js" in page and "window.MF" in page
            assert (await c.get("/static/us.js")).status == 200
            assert (await c.get("/api/v1/us?token=t0k3n", headers={"Host": "evil.example"})).status == 403
        svc.connector = standalone._Kick()
        stop = asyncio.Event()
        task = asyncio.get_running_loop().create_task(standalone.rounds(svc, stop))
        await asyncio.sleep(0.2)
        stop.set()
        svc.connector.kick()
        await asyncio.wait_for(task, 10)
    asyncio.run(go())
    h = standalone.StandaloneHost(None, keys, tmp_path)
    assert h.map_ready() and h.alpaca_flags() == {} and h.data_dir == tmp_path



def test_sec_industry_codes_only_when_set_up(tmp_path, keys, small):
    """The SEC rung (a Phase 4 option): off by default (not one request to sec.gov); with the user's own
    User-Agent and "sec_sic" listed, the stocks no other rung places get a sector from their SIC code (approx.)."""
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0))
    svc.activate()
    run_until_ready(svc)
    assert not [u for u in host.session.calls if "sec.gov" in u] and svc.cls["S036"]["code"] is None
    ua = "Example Research example@example.com"
    host2, svc2 = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 5), sec_user_agent=ua,
                               classification=["overrides", "gics_wikipedia", "sec_sic"])
    svc2.activate()
    run_until_ready(svc2)
    c = svc2.cls
    assert c["S036"] == {"code": "35", "class_source": "sec_sic", "class_depth": 1, "approx": True}
    assert (c["S037"]["code"], c["S038"]["code"], c["S039"]["code"]) == ("45", "60", "55")
    assert host2.session.sec_agents and set(host2.session.sec_agents) == {ua}
    assert c["S000"]["class_source"] == "gics_wikipedia"                     # (labelled stocks: untouched)



def test_merging_the_extended_hours_leaves_each_regular_session_as_it_was(tmp_path, keys, small):
    """History's day files first without, then with their pre- and post-market: each session's regular buckets
    (dollars, net, closes) byte for byte as history wrote them (found live: 09:25's bar zeroed 09:30's net)."""
    import zlib
    from moneyflow.usmarket import bvc, store
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0), history_ext_hours=False)
    svc.activate()
    run_until_ready(svc)
    dates = svc._history_dates(svc.book.date)[:svcmod.EXT_SESSIONS]

    def regular(d):
        head, cols = store.read_day(store.day_path(svc.base, d))
        ks = range(bvc.REG_OPEN_K, bvc.regular_close_k(d) + 1)
        return bool(head.get("ext")), zlib.crc32(b"".join(cols[f][k].tobytes() for f in ("gross", "net", "close")
                                                          for k in ks))
    before = {d: regular(d) for d in dates}
    assert len(dates) == 9 and not any(e for e, _ in before.values())
    host2, svc2 = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 5))
    svc2.activate()
    run_until_ready(svc2)
    after = {d: regular(d) for d in dates}
    assert all(e for e, _ in after.values())
    assert [d for d in dates if after[d][1] != before[d][1]] == []



def test_todays_windows_wait_for_todays_catch_up(tmp_path, keys, small):
    """A first use at 11:00: until today's catch-up is in, today's windows are not ready (a part of the day read as
    the day would show too little), never a table of zeros; then they answer."""
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0))
    svc.activate()

    async def until_book():
        for _ in range(20):
            await svc.round()
            if svc.book is not None:
                return
    asyncio.run(until_book())
    assert svc.book is not None and svc.state == "warming"
    with pytest.raises(svcmod.NotReady):
        svc.snapshot("today", "sector", "us:mkt", "reg", "confirmed")
    with pytest.raises(svcmod.NotReady) as e:
        svc.snapshot("1m", "sector", "us:mkt", "reg", "confirmed")
    assert not str(e.value).startswith("history")                       # (the warm-up said, not "0 of 20")
    run_until_ready(svc)
    assert svc.snapshot("today", "sector", "us:mkt", "reg", "confirmed")["market"]["gross_usd"] > 0


def test_the_streams_say_why_they_wait(tmp_path, keys, small):
    """SSE: an `unavailable` event with the reason while the view warms up, then its topic once ready; the
    WebSocket: an `unavailable` message for the subscription, then its data."""
    from aiohttp import web
    from aiohttp.test_utils import TestClient, TestServer
    from moneyflow.usmarket import api
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0))

    async def go():
        app = web.Application()
        api.add_routes(app, svc, _Idle())
        async with TestClient(TestServer(app)) as c:
            r = await c.get("/api/v1/us/sse?tf=today&level=sector")
            first = (await asyncio.wait_for(r.content.readuntil(b"\n\n"), 10)).decode()
            assert first.startswith("event: unavailable") and "us_market_unavailable" in first and "warming up" in first
            ws = await c.ws_connect("/api/v1/us/ws")
            assert (await ws.receive_json())["type"] == "hello"
            await ws.send_json({"op": "subscribe", "id": "a", "topic": "snapshot", "level": "sector"})
            seen = []
            while not any(m["type"] == "unavailable" for m in seen):
                seen.append(await asyncio.wait_for(ws.receive_json(), 10))
            u = next(m for m in seen if m["type"] == "unavailable")
            assert u["sub"] == "a" and u["error"]["code"] == "us_market_unavailable"
            # read on while the rounds run, as a browser does: a read answers the server's pings (every 30 s; with
            # none read, a busy PC's slow rounds got the socket closed)
            got: asyncio.Queue = asyncio.Queue()

            async def pump():
                while True:
                    got.put_nowait(await ws.receive_json())
            reader = asyncio.get_running_loop().create_task(pump())
            for _ in range(80):
                await svc.round()
                for t in (svc._backfill_task, svc._labels_task, svc._sec_task):
                    if t is not None and not t.done():
                        await t
                if svc.state == "ready":
                    break
            ev = ""
            while not ev.startswith("event: snapshot"):
                ev = (await asyncio.wait_for(r.content.readuntil(b"\n\n"), 15)).decode()
            r.close()
            m = {"type": None}
            while m["type"] != "snapshot":
                m = await asyncio.wait_for(got.get(), 15)
            assert m["sub"] == "a" and m["data"]["market"]["gross_usd"] > 0
            reader.cancel()
            await ws.close()
    asyncio.run(go())



def test_finnhub_timing_out_once_does_not_stop_the_labels(tmp_path, keys, small, monkeypatch):
    """Found in the full first run live: one call timing out (the 1,755th of 2,101) stopped the job for an hour, its
    gate unscored. A timeout and a 503 are asked again; the job runs to its end and scores the gate."""
    from moneyflow.usmarket import labels as LB
    monkeypatch.setattr(LB, "LOO_MIN_N", 3)
    monkeypatch.setattr(LB, "XWALK_MIN", 3)
    monkeypatch.setattr(LB, "TRANSIENT_WAIT_S", (0.0, 0.0))
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0))
    real, n = host.session._finnhub, {"peers": 0, "profile": 0}

    def flaky(path, q, h):
        kind = "peers" if path.endswith("/stock/peers") else "profile"
        n[kind] += 1
        if kind == "peers" and n[kind] == 1:
            raise asyncio.TimeoutError()
        if kind == "profile" and n[kind] == 3:
            return us_fake._Resp(503, "busy")
        return real(path, q, h)
    host.session._finnhub = flaky
    svc.activate()
    run_until_ready(svc)
    lab = svc.status()["labels"]
    assert lab["state"] == "done" and lab["gate"]["6"] == 1.0 and lab["approx_stocks"] == 4
    calls = [u for u in host.session.calls if "finnhub.io" in u]
    assert len(calls) - len(set(calls)) == 2                    # (the two asked again, once each)
    assert not any("Finnhub" in e["error"] for e in svc.status()["errors"])



# ── round 23: the lanes' windows and the live lane's tail ─────────────────────────────────────────────
def _mkt(svc, tf, lane, session="reg"):
    s = svc.snapshot(tf, "sector", "us:mkt", session, lane)
    return s["market"], s["window"]


def test_the_live_lanes_first_round_estimates_from_the_sip_edge(tmp_path, keys, small):
    """Found in review: the live lane asked the last 2 minutes only, so each activation left the 16-21 minutes
    between the SIP edge and now at $0 (first use at 11:00: LIVE 1H rvol 0.61 and TODAY 0.75 on an as-usual day;
    the synthetic market trades alike every session, so 1.0). Its first round asks from the edge."""
    from moneyflow.usmarket import book as B, bvc
    t0 = ny_ts(2026, 12, 8, 11, 0) + 30
    host, svc = make_service(tmp_path, keys, t0)
    svc.activate("live")
    run_until_ready(svc)
    bk, kn = svc.book, bvc.bucket_of(t0, svc.book.date)
    assert svc.confirmed_k < kn
    assert all(bk.state[k][i] == B.EST for k in range(svc.confirmed_k, kn) for i in range(len(svc.symbols)))
    for tf in ("today", "1h"):
        m, w = _mkt(svc, tf, "live")
        assert m["rvol"] > 0.9 and m["est_share"] > 0, tf               # (the shares learned so far: within 10%)
    for mi in range(1, 31):                                             # half an hour on: the shares learned
        host.t = t0 + 60 * mi
        svc.activate("live")
        run_until_ready(svc)
    for tf in ("today", "1h"):
        assert _mkt(svc, tf, "live")[0]["rvol"] == pytest.approx(1.0, abs=0.02), tf


def test_the_live_estimate_follows_todays_own_iex_share(tmp_path, keys, small, monkeypatch):
    """Christmas Eve 2026: IEX had a quarter less of the trading than in the sessions before, and each live dollar was
    about 20% too low all day. The last hour's confirmed buckets show it: from the first live round (IEX's bars of
    that hour, asked for once), then by the buckets the live lane held; in the regular session only."""
    from moneyflow.usmarket import book as B, bvc
    t0, asked, real = ny_ts(2026, 12, 8, 11, 0) + 30, [], svcmod.A.bars

    async def bars(*a, **k):
        if k["feed"] == "iex" and k["timeframe"] == "5Min" and k["start"] >= "2026-12-08":
            asked.append((k["start"], k["end"]))
        return await real(*a, **k)
    monkeypatch.setattr(svcmod.A, "bars", bars)
    host, svc = make_service(tmp_path, keys, t0)
    host.session.iex_day, host.session.iex_from = 0.75, ny_ts(2026, 12, 8, 0, 0)

    def off(scale=True):                                    # what is not confirmed yet, against its true dollars
        bk, ks = svc.book, range(svc.confirmed_k, bvc.bucket_of(host.t, svc.book.date))
        assert len(ks) >= 3 and all(bk.state[k][0] == B.EST for k in ks)
        return sum(bk.gross[k][i] / (1.0 if scale else svc.day_scale[svc.tree.anc[i][1]]) for k in ks
                   for i in range(len(svc.symbols))) / (len(ks) * sum(us_fake.dollars(s, 0, 300) for s in svc.symbols)) - 1
    svc.activate("live")
    run_until_ready(svc)
    k = svc.confirmed_k
    assert asked == [(svcmod._z(bvc.bucket_start(svc.book.date, k - 12)), svcmod._z(bvc.bucket_start(svc.book.date, k) - 1))]
    assert sorted(svc.hour) == list(range(k - 12, k)) and abs(off()) < 0.09
    for m in range(1, 41):
        host.t = t0 + 60 * m
        svc.activate("live")
        run_until_ready(svc)
    assert len(asked) == 1 and sorted(svc.hour) == list(range(svc.confirmed_k - 12, svc.confirmed_k))
    assert all(any(iex > 0 for iex, _ in x.values()) for x in svc.hour.values())   # (none read again without its minutes)
    assert abs(off()) < 0.07 and off(scale=False) < -0.15   # (the learned shares alone: far too low)
    assert svc.freshness()["nowcast_median_err_pct"] < 9
    # IEX's share rises into the close (the last hour's, 28 sessions): one that runs as usual leaves the scale at 1
    rise = [svcmod.close_rise(k, 144) for k in (131, 132, 137, 138, 140, 141, 143, 144, 150)]
    assert rise == [1.0, 1.06, 1.06, 1.15, 1.15, 1.24, 1.24, 1.0, 1.0] and svcmod.close_rise(107, 108) == 1.24
    ak, mkt = svc.book.auction_k, svc.iex_market()
    svc.hour = {k: {i: (svc.iex_share(i, mkt) * svcmod.close_rise(k, ak) * 1e6, 1e6) for i in range(len(svc.symbols))}
                for k in range(ak - 12, ak)}
    svc._rescale()
    assert all(x == pytest.approx(1.0) for x in svc.day_scale.values())
    # the stocks regrouped during the day (labels came in): the factors move with them, to the sectors of the new tree
    ones = lambda: {svc.tree.ids[g]: x for g, x in svc.day_scale.items()}            # noqa: E731
    sec = lambda i: svc.tree.ids[svc.tree.anc[i][1]]                                 # noqa: E731
    svc.hour = {k: {i: (iex * (0.5 if sec(i) == "us:sec:10" else 1.0), d) for i, (iex, d) in x.items()}
                for k, x in svc.hour.items()}
    svc._rescale()
    before, moved = ones(), next(i for i in range(len(svc.symbols)) if sec(i) == "us:sec:10")
    assert max(before, key=before.get) == "us:sec:10"
    over = Path(host.data_dir) / "us" / "overrides.csv"
    over.parent.mkdir(parents=True, exist_ok=True)
    over.write_text(f"{svc.symbols[moved]},55\n", encoding="utf-8")
    asyncio.run(svc._setup())
    after = ones()
    assert sec(moved) == "us:sec:55" and set(after) >= set(before) and after["us:sec:55"] > before["us:sec:55"]
    assert max(after, key=after.get) == "us:sec:10"


def test_the_live_lane_is_the_regular_sessions(tmp_path, keys, small, monkeypatch):
    """Before the open and after the close IEX has 0.15% and 0.01% of the dollars (about 5% in the session): scaled up by
    the session's shares, the newest minutes were next to nothing and EXT's last hour read 0.42 to 0.77 of what had
    traded. No estimate there: EXT is what the confirmed lane has, on either lane, and IEX is not asked. From 09:31
    the session's own minutes count, whatever of the pre-market is not confirmed yet (ALL leaves that out, of its
    baselines too), until SIP has its last bucket."""
    from moneyflow.usmarket import book as B
    asked, real = [], svcmod.A.bars

    async def bars(*a, **k):
        if k["feed"] == "iex" and k["start"] >= "2026-12-08":
            asked.append(k["timeframe"])
        return await real(*a, **k)
    monkeypatch.setattr(svcmod.A, "bars", bars)
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 9, 0))

    def at(h, m):                                           # (the buckets estimated then)
        host.t = ny_ts(2026, 12, 8, h, m) + 30
        svc.activate("live")
        run_until_ready(svc)
        for tf in ("today", "1h"):
            live, conf = (svc.snapshot(tf, "sector", "us:mkt", "ext", lane) for lane in ("live", "confirmed"))
            assert live["window"] == conf["window"] and live["groups"] == conf["groups"], (h, m, tf)
            assert live["freshness"]["live_through"] is None and live["market"]["rvol"] in (None, pytest.approx(1.0, abs=1e-4))
        return [k for k in range(svc.book.K) if B.EST in svc.book.state[k]]
    assert at(9, 0) == [] and at(9, 30) == [] and not asked and svc.confirmed_k == 62
    assert at(9, 33) == [66] and set(asked) == {"1Min"} and svc.confirmed_k == 63
    m, w = _mkt(svc, "today", "live")
    assert m["est_share"] == 1.0 and w["start"] == "2026-12-08T14:30:00.000Z" and w["end"] == "2026-12-08T14:33:00.000Z"
    for tf in ("today", "1h"):                              # (the pre-market's last 15 minutes: neither here nor in the usual)
        m, w = _mkt(svc, tf, "live", "all")
        assert m["rvol"] == pytest.approx(1.0, abs=0.03) and w["end"] == "2026-12-08T14:33:00.000Z", tf
    assert at(9, 53) == [67, 68, 69, 70] and not svc.hour and "5Min" not in asked       # (the cross's bucket is no guide)
    assert at(16, 10) == [142, 143] and sorted(svc.hour) == list(range(130, 142))
    m, w = _mkt(svc, "today", "live", "all")
    assert w["auction_pending"] and m["rvol"] == pytest.approx(1.0, abs=0.02) and w["end"] == "2026-12-08T21:00:00.000Z"
    n = len(asked)
    assert at(16, 14) == [143] and at(16, 22) == [] and svc.confirmed_k == 145 and at(16, 50) == [] and len(asked) == n


def test_a_live_round_that_fails_is_asked_again_from_the_same_minute(tmp_path, keys, small, monkeypatch):
    """A failed chunk (or a round run late) lost its minutes for good: the next round asked the last 2 minutes."""
    t0 = ny_ts(2026, 12, 8, 11, 0) + 30
    host, svc = make_service(tmp_path, keys, t0)
    svc.activate("live")
    run_until_ready(svc)
    nxt, through = svc.live_next_min, svc.live_through
    real = svcmod.A.bars

    async def failing(*a, **k):
        if k.get("feed") == "iex":
            got, bad, _ = await real(*a, **k)
            return got, bad, list(a[2])                                 # (every symbol failed)
        return await real(*a, **k)
    monkeypatch.setattr(svcmod.A, "bars", failing)
    host.t = t0 + 180
    asyncio.run(svc._job_live(host.t))
    assert svc.live_next_min == nxt and svc.live_through == through
    monkeypatch.setattr(svcmod.A, "bars", real)
    host.t = t0 + 240
    svc.next_live = 0.0
    asyncio.run(svc._job_live(host.t))
    asked = [c for c in host.session.calls if "feed=iex" in c][-1]
    assert f"start={svcmod._z((nxt - 1) * 60)}" in asked
    assert svc.live_next_min == int(host.t // 60) and svc.live_through == int(host.t // 60) * 60


def test_each_lane_reads_against_the_buckets_its_data_cover(tmp_path, keys, small):
    """Found in review: the confirmed lane's figures stop at the SIP edge while its baselines ran to the window's
    end (1H about 0.67x usual all day, TODAY 0.0 at 09:50 and 0.29 at 10:00), and EXT read 0.8x before IEX opens on
    either lane. A window is cut where its lane's data reach, its baselines with it: 1.0 on the synthetic market."""
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 6, 0))
    svc.activate()
    run_until_ready(svc)
    for lane in ("live", "confirmed"):
        m, w = _mkt(svc, "today", lane, "ext")
        assert m["rvol"] == pytest.approx(1.0, abs=1e-6) and w["end"] < "2026-12-08T10:45", lane
    host.t = ny_ts(2026, 12, 8, 9, 50) + 30
    run_until_ready(svc)
    m, w = _mkt(svc, "today", "confirmed")
    assert m["gross_usd"] == 0 and m["rvol"] is None                    # (nothing confirmed of the session yet)
    for hm in ((10, 0), (11, 28), (14, 0)):
        host.t = ny_ts(2026, 12, 8, *hm) + 30
        run_until_ready(svc)
        for tf in ("today", "1h"):
            m, w = _mkt(svc, tf, "confirmed")
            assert m["rvol"] == pytest.approx(1.0, abs=1e-6) and not w["pinned"], (hm, tf)
            assert w["end"] == svcmod._iso(svcmod.bvc.bucket_start(svc.book.date, svc.confirmed_k))


def test_an_hour_before_the_open_has_that_hours_return(tmp_path, keys, small):
    """Found live: 1H under EXT (or ALL) before 09:30 read each return, and the advancers and decliners, from the
    previous close: TODAY's figures under "the last hour"."""
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 8, 50))
    svc.activate("live")
    run_until_ready(svc)
    for session in ("ext", "all"):
        s = svc.snapshot("1h", "stock", "us:mkt", session, "confirmed")
        bk, k0, k1 = svc.book, *(bvc.bucket_of(svcmod.dt.datetime.fromisoformat(s["window"][x].replace("Z", "+00:00")).timestamp(), svc.book.date) for x in ("start", "end"))
        assert k1 - k0 == 12 and k0 > 12, session
        day = {r["symbol"]: r["ret_pct"] for r in svc.snapshot("today", "stock", "us:mkt", session, "confirmed")["stocks"]}
        other = 0
        for r in s["stocks"]:
            i = svc.symbols.index(r["symbol"])
            p0, p1 = bk.price_at(i, k0 - 1), bk.price_at(i, k1 - 1)
            assert p0 == p0 and r["ret_pct"] == pytest.approx((p1 / p0 - 1) * 100, abs=1e-6), (session, r["symbol"])
            other += abs(r["ret_pct"] - day[r["symbol"]]) > 1e-3
        assert other > len(s["stocks"]) / 2, session


def test_the_regular_hour_starts_at_the_open_and_is_final_once_the_auction_is_in(tmp_path, keys, small):
    """Found in review: 1H under REG took in the pre-market's buckets from 09:30 to 10:25, and it was pinned 'final'
    from 16:05 though its last buckets, the closing auction's included, were not confirmed (23% more by 16:30)."""
    from moneyflow.usmarket import book as B, sessions
    w = sessions.hour_window(ny_ts(2026, 12, 8, 9, 45), "reg")
    assert w.k0 == svcmod.bvc.REG_OPEN_K and not w.pinned
    w = sessions.hour_window(ny_ts(2026, 12, 8, 16, 10), "reg")
    assert not w.pinned and w.k1 == svcmod.bvc.regular_close_k(w.trade_date) + 1
    assert sessions.hour_window(ny_ts(2026, 12, 8, 16, 30), "reg").pinned
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 16, 2))
    rounds = lambda: sum(q["feed"] == "iex" and q["timeframe"] == "1Min" and q["start"] >= "2026-12-08"    # noqa: E731
                         for q in host.session.bar_queries)
    for h, m in ((16, 2), (16, 10)):                    # (the close's minutes held: a round a minute, then none)
        host.t = ny_ts(2026, 12, 8, h, m)
        svc.activate("live")
        run_until_ready(svc)
        assert rounds() == 1, (h, m)
    ak = svc.book.auction_k
    assert all(svc.book.state[ak][i] != B.EST for i in range(len(svc.symbols)))   # (IEX takes no part in the cross)
    for lane in ("live", "confirmed"):
        s = svc.snapshot("1h", "sector", "us:mkt", "reg", lane)
        assert not s["window"]["pinned"] and all(g["status"] != "final" for g in s["groups"]), lane
    m, w = _mkt(svc, "today", "live")
    assert w["auction_pending"] and m["rvol"] == pytest.approx(1.0, abs=0.02)
    host.t = ny_ts(2026, 12, 8, 16, 30)
    svc.activate("live")
    run_until_ready(svc)
    s = svc.snapshot("1h", "sector", "us:mkt", "reg", "live")
    assert s["window"]["pinned"] and not s["window"]["auction_pending"] and s["market"]["est_share"] == 0.0



def test_a_split_after_the_files_were_written_reads_as_a_run_after_it(tmp_path, keys, small):
    """Found in review: S003 splits 4:1, ex-date Tue 8 Dec; the app ran on Monday, so history and Monday's close-out
    kept the old prices. On Tuesday S003 read -75% (z -21) and its sector -20%, 1W -77% for a week, the ex-date's
    session went into history at -75%, and the cap weights were a quarter. The day files are read on today's scale
    now (Alpaca's corporate actions): the same figures as a run that fetched everything after the split."""
    import datetime as dt
    ex = dt.date(2026, 12, 8)
    host, svc = make_service(tmp_path / "a", keys, ny_ts(2026, 12, 7, 11, 0))
    svc.activate()
    run_until_ready(svc)
    host.t = ny_ts(2026, 12, 7, 20, 40)                                  # Monday's close-out: the old scale
    run_until_ready(svc)
    assert dt.date(2026, 12, 7) in svc.closed_out
    host.session.splits = [("S003", ex, 4.0)]
    host.t = ny_ts(2026, 12, 8, 11, 0)
    run_until_ready(svc)
    assert svc.splits.by_sym["S003"] == [(ex, 4.0)]
    fh, fresh = make_service(tmp_path / "b", keys, ny_ts(2026, 12, 8, 11, 0))
    fh.session.splits = [("S003", ex, 4.0)]
    fresh.activate()
    run_until_ready(fresh)
    i = svc.sym_index["S003"]
    # the cap weights: both on today's scale (they differ by the ranking's close: Friday's or Monday's)
    assert svc.weights[i] == pytest.approx(fresh.weights[fresh.sym_index["S003"]], rel=0.05)
    sec = svc.tree.ids[svc.tree.anc[i][1]]
    for tf in ("today", "1h", "1w"):
        a, b = svc.stock("S003", tf, "reg", "confirmed")["stock"], fresh.stock("S003", tf, "reg", "confirmed")["stock"]
        assert abs(a["ret_pct"]) < 10 and a["ret_pct"] == pytest.approx(b["ret_pct"], abs=1e-3), tf
        ga = svc.group(sec, tf, "reg", "confirmed")["group"]                # (its index weighs by caps from the
        gb = fresh.group(sec, tf, "reg", "confirmed")["group"]              # ranking's day: Monday's or Tuesday's)
        assert abs(ga["ret_pct"] - gb["ret_pct"]) < 0.2 and abs(ga["z"] or 0) < 5, tf
    hist = svc.history(sec, "1d")["points"]                              # (no -75% step in the history index)
    assert all(abs(b[1] / a[1] - 1) < 0.1 for a, b in zip(hist, hist[1:]) if a[1] and b[1])
    # a share count refreshed after the split (4x) against the ranking's close from before it: the same cap
    w0 = svc.weights[i]
    svc.finnhub["profiles"]["S003"] = {**svc.finnhub["profiles"]["S003"],
                                       "shares": svc.finnhub["profiles"]["S003"]["shares"] * 4}
    svc.finnhub.setdefault("profiles_ts", {})["S003"] = ny_ts(2026, 12, 8, 10, 0)
    svc._weigh()
    assert svc.weights[i] == pytest.approx(w0, rel=1e-9)



# ── round 23: the view's work off the map's event loop; its stop; the streams ─────────────────────────────
def test_the_views_reads_leave_the_maps_event_loop_free(tmp_path, keys, small, monkeypatch):
    """Found in review: the reads, the lanes' updates and the IEX priors ran on the map's event loop, holding its 1 s
    tick and every stream 0.3-1.7 s. Through the API a read runs in the view's own worker: a 10 ms ticker beside a
    read that takes 0.6 s of CPU is not held up."""
    import threading
    import time as _t
    from aiohttp import web
    from aiohttp.test_utils import TestClient, TestServer
    from moneyflow.usmarket import api

    class Idle:
        def stream_opened(self):
            pass

        def stream_closed(self):
            pass

    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0))
    svc.activate()
    run_until_ready(svc)
    real, where = svc.snapshot, []

    def heavy(*a, **k):
        where.append(threading.current_thread().name)
        t0 = _t.perf_counter()
        while _t.perf_counter() - t0 < 0.6:                                  # (CPU, as a cold read at full size)
            sum(range(1000))
        return real(*a, **k)
    monkeypatch.setattr(svc, "snapshot", heavy)

    async def go():
        app = web.Application()
        api.add_routes(app, svc, Idle())
        lags = []

        async def ticker(stop):
            while not stop.is_set():
                t = _t.perf_counter()
                await asyncio.sleep(0.01)
                lags.append(_t.perf_counter() - t - 0.01)
        async with TestClient(TestServer(app)) as c:
            stop = asyncio.Event()
            tk = asyncio.get_running_loop().create_task(ticker(stop))
            r = await c.get("/api/v1/us/snapshot?tf=today&level=sector")
            assert r.status == 200
            stop.set()
            await tk
        return lags
    lags = asyncio.run(go())
    assert where and all(w.startswith("us-view") for w in where)
    # the read holds its thread 0.6 s: on the loop it would be a lag of 0.6 s or more. Beside it, the GIL's switches
    # are a few ms, and up to 0.4 s was seen on a PC at 100% CPU
    assert max(lags) < 0.55, max(lags)


def test_the_views_tasks_stop_with_the_map(tmp_path, keys, small):
    """Found in review: its history, labels and SEC tasks kept requesting through the map's stop and final save,
    and their threads competed with it. They are cancelled with the map's feeds, and its worker let go."""
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0))

    async def go():
        svc._backfill_task = asyncio.get_running_loop().create_task(asyncio.sleep(60))
        await svc.stop()
        assert svc._backfill_task.cancelled() and not svc.active
        with pytest.raises(RuntimeError):
            await svc.off(lambda: 1)
    asyncio.run(go())


def test_a_rotation_change_inside_its_limit_is_sent_once_it_is_up(tmp_path, keys, small, monkeypatch):
    """Found in review: a change within 15 minutes of the last one sent was dropped for good (and the next event's
    'previous' named a pair the receiver never got). It is kept, and sent once the limit is up if it lasts."""
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0))
    svc.activate()
    run_until_ready(svc)

    class Limited(_Hooks):
        def __init__(self, events):
            super().__init__(events)
            self.until = 0.0

        def send_event(self, event, data, key=None, min_interval=None, data_schema=None, now=None):
            if event == "us_rotation_change" and now < self.until:
                return 0                                                     # (inside its 15 minutes)
            return super().send_event(event, data, key, min_interval, data_schema, now)
    hooks = svc.webhooks = Limited(["us_rotation_change"])
    g = [{"id": "us:sec:10", "name": "A", "flow_z": 1.0, "rvol": 1.0}, {"id": "us:sec:45", "name": "B", "flow_z": -1.0, "rvol": 1.0}]
    snaps = {"sector": _snap([{"from": "us:sec:45", "to": "us:sec:10", "weight": 1.2, "flow_confirmed": True}], g)}
    monkeypatch.setattr(svc, "snapshot", lambda tf, level, *a, **k: snaps[level])
    asyncio.run(svc._webhook_events(host.t))                                 # the baseline
    hooks.until = host.t + 900
    snaps["sector"] = _snap([{"from": "us:sec:10", "to": "us:sec:45", "weight": 1.1, "flow_confirmed": True}], g)
    asyncio.run(svc._webhook_events(host.t + 60))
    assert hooks.sent == []
    asyncio.run(svc._webhook_events(host.t + 901))
    assert [s[0] for s in hooks.sent] == ["us_rotation_change"] and hooks.sent[0][2]["previous"]["from"] == "us:sec:45"
    assert "notices" in hooks.sent[0][2]                                     # (the snapshot's: attribution)


def test_the_streams_answer_an_unknown_id_and_stalls_and_lists(tmp_path, keys, small, monkeypatch):
    """Found in review: an SSE stream of an unknown id was a 200 that ended without a word (the browser asked again
    every few seconds, forever); a WebSocket whose send stalled once got no more data, left open; `fields` as a JSON
    list stripped every row to its id; a US WebSocket held the service's stop ~45 s."""
    from aiohttp import WSMsgType, web
    from aiohttp.test_utils import TestClient, TestServer
    from moneyflow.usmarket import api

    class Idle:
        def stream_opened(self):
            pass

        def stream_closed(self):
            pass

    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0))
    svc.activate()
    run_until_ready(svc)

    async def go():
        app = web.Application()
        api.add_routes(app, svc, Idle())
        async with TestClient(TestServer(app)) as c:
            r = await c.get("/api/v1/us/sse?tf=today&level=sector&parent=us:sec:99")
            assert r.status == 404 and (await r.json())["error"]["code"] == "not_found"
            ws = await c.ws_connect("/api/v1/us/ws")
            assert (await ws.receive_json())["type"] == "hello"
            await ws.send_json({"op": "subscribe", "id": "a", "topic": "snapshot", "fields": ["net_usd", "flow_z"]})
            assert (await ws.receive_json())["type"] == "subscribed"
            m = await ws.receive_json()
            assert m["type"] == "snapshot" and {"net_usd", "flow_z"} <= set(m["data"]["groups"][0])
            # a send that stalls: the socket is closed (a client reconnects), not left open without data
            monkeypatch.setattr(api, "WS_SEND_S", 0.0)
            svc.bump()
            msg = await ws.receive(timeout=10)
            assert msg.type in (WSMsgType.CLOSE, WSMsgType.CLOSED, WSMsgType.CLOSING)
            monkeypatch.setattr(api, "WS_SEND_S", 5.0)
            ws2 = await c.ws_connect("/api/v1/us/ws")
            assert (await ws2.receive_json())["type"] == "hello"
            await app.shutdown()                                             # the service stopping: closed at once
            msg = await ws2.receive(timeout=5)
            assert msg.type in (WSMsgType.CLOSE, WSMsgType.CLOSED, WSMsgType.CLOSING)
    asyncio.run(go())



# ── round 23: the session's close, the regular session's prices, new members, the stocks' estimate marks ────────
def test_the_sessions_close_is_its_closing_cross(tmp_path, keys, small):
    """Found in review: the session's close (the next anchor, history's index, a pinned REG return) was the auction
    bucket's last print, a post-market trade before 16:05: a move on after-hours news was booked to the session.
    It is the bucket's first print, the cross."""
    import datetime as dt
    from moneyflow.usmarket import store
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0))
    svc.activate()
    run_until_ready(svc)
    d = dt.date(2026, 12, 7)
    head, cols = store.read_day(store.day_path(svc.base, d))
    ak, j = svcmod.bvc.regular_close_k(d), head["symbols"].index("S003")
    t16 = ny_ts(2026, 12, 7, 16, 0)
    assert cols["close"][ak][j] == pytest.approx(us_fake.price("S003", t16), rel=1e-6)          # (the bar's open)
    assert abs(cols["close"][ak][j] / us_fake.price("S003", t16 + 300) - 1) > 1e-4               # (not its close)
    assert svc.prev_close[svc.sym_index["S003"]] == pytest.approx(us_fake.price("S003", t16), rel=1e-6)


def _p16(sym, day, x=1.0):
    return us_fake.price(sym, ny_ts(2026, 12, day, 16, 0)) * x


def test_a_past_sessions_close_is_the_official_one(tmp_path, keys, small):
    """Found live: the closing bucket's first print is often a late ordinary trade, not the cross (one close in
    twenty more than 0.1 points off). The daily bars, fetched each morning anyway, have the official closes: the
    anchor, the last session, 1W and the export read them; the day files stay as they were fetched."""
    import csv
    import datetime as dt
    from moneyflow.usmarket import store
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 6, 0))   # Tuesday, before the open
    host.session.cross = {("S003", "2026-12-07"): 1.004, ("S003", "2026-12-04"): 0.997, ("S004", "2026-12-01"): 1.006,
                          ("S005", "2026-12-07"): 1.2}
    host.session._finnhub = lambda *a: us_fake._Resp(401, "{}")          # (no caps: the export's weights stay the page's)
    svc.activate()
    run_until_ready(svc)
    ix = svc.sym_index
    assert svc.prev_close[ix["S003"]] == pytest.approx(_p16("S003", 7, 1.004), rel=1e-6)
    assert svc.prev_close[ix["S005"]] == pytest.approx(_p16("S005", 7), rel=1e-6)      # (20% away: not believed)
    ret = lambda s, tf, ses="reg": svc.stock(s, tf, ses, "confirmed")["stock"]["ret_pct"] / 100 + 1    # noqa: E731
    assert svc.snapshot("today", "sector", "us:mkt", "reg", "confirmed")["window"]["trade_date"] == "2026-12-07"
    assert ret("S003", "today") == pytest.approx(_p16("S003", 7, 1.004) / _p16("S003", 4, 0.997), abs=1e-6)
    ext = ret("S003", "today", "ext") * _p16("S003", 7, 1.004)            # (the pre-market so far, from that close)
    assert ext == pytest.approx(svc.book.price_at(ix["S003"], svc.book.K - 1), rel=1e-6)
    # 1W: today and the four sessions before it (2-7 December), from 1 December's close
    assert svc.snapshot("1w", "sector", "us:mkt", "reg", "confirmed")["window"]["sessions"] == 4
    assert ret("S004", "1w") == pytest.approx(_p16("S004", 7) / _p16("S004", 1, 1.006), abs=1e-6)
    head, cols = store.read_day(store.day_path(svc.base, dt.date(2026, 12, 7)))
    raw = cols["close"][svcmod.bvc.regular_close_k(dt.date(2026, 12, 7))][head["symbols"].index("S003")]
    assert raw == pytest.approx(_p16("S003", 7), rel=1e-6)
    with open(svc.base / "exports" / "groups_daily.csv", newline="", encoding="utf-8") as fh:
        rows = {(r["date"], r["id"]): r for r in csv.DictReader(fh)}
    agg = next(a for a in svc.tables.days if a.date == dt.date(2026, 12, 7))
    for r in svc._day_rows(agg, svc.tree):                               # (what the page's tables have, to the digit)
        assert rows[("2026-12-07", r["id"])]["ret_pct"] == ("" if r["ret_pct"] is None else str(r["ret_pct"]))


def test_the_official_closes_reach_what_was_read_before_them(tmp_path, keys, small, monkeypatch):
    """The daily bars fail at first: the view is ready on the day files' own closes, the last session's book is
    loaded and nothing is exported unasked; once they are in, the anchor and that book have the official ones."""
    real, fail = svcmod.DY.fetch, [True]

    async def fetch(*a, **k):
        if fail[0]:
            raise OSError("no answer")
        return await real(*a, **k)
    monkeypatch.setattr(svcmod.DY, "fetch", fetch)
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 6, 0))
    host.session.cross = {("S003", "2026-12-07"): 1.004}
    svc.activate()
    run_until_ready(svc)
    i, ak = svc.sym_index["S003"], svc.past.auction_k
    assert svc.prev_close[i] == pytest.approx(_p16("S003", 7), rel=1e-6) and svc.daily is None
    assert svc.past.price_at(i, ak) == pytest.approx(_p16("S003", 7), rel=1e-6)
    fail[0] = False
    host.t += svc.RETRY_FIRST_S + 1
    run_until_ready(svc)
    assert svc.prev_close[i] == pytest.approx(_p16("S003", 7, 1.004), rel=1e-6) and svc.daily is not None
    assert svc.past.price_at(i, ak) == pytest.approx(_p16("S003", 7, 1.004), rel=1e-6)
    # a close of 3 December corrected later: the 4th, measured from it, is worked out again too
    p = svcmod.DY.path(svc.base)
    head, cols = svcmod.store.read_day(p)
    cols["close"][head["dates"].index("2026-12-03")][head["symbols"].index("S003")] = _p16("S003", 3, 1.01)
    svcmod.store.write_table(p, head["symbols"], cols, dates=head["dates"])
    svc._tables_stale = True
    run_until_ready(svc)
    day4 = next(a for a in svc.tables.days if a.date.isoformat() == "2026-12-04")
    assert day4.stock_prev["S003"] == pytest.approx(_p16("S003", 3, 1.01), rel=1e-6)


def test_a_sessions_own_official_closes_come_the_same_evening(tmp_path, keys, small, monkeypatch):
    """The daily bars proper come the next trading morning (after Christmas Eve: on the 28th). The session's own
    are asked for once its closing auction is no longer asked again, and the close-out's file has them; a bar that
    is not out yet is asked for again an hour later, and a restart over the holiday asks once."""
    import datetime as dt
    from moneyflow.usmarket import store
    eve, out = dt.date(2026, 12, 24), [False]                            # (13:00: an early close)
    real = svcmod.DY.fetch
    asked = []

    async def fetch(session, keys_, symbols, start, end, **k):
        asked.append((start, end))
        bars, bad, failed = await real(session, keys_, symbols, start, end, **k)
        return (bars if out[0] or start != ny_ts(2026, 12, 24, 0, 0) else {}), bad, failed
    monkeypatch.setattr(svcmod.DY, "fetch", fetch)
    own = lambda: [e for s, e in asked if s == ny_ts(2026, 12, 24, 0, 0)]   # noqa: E731
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 24, 13, 28))
    host.session.cross = {("S003", "2026-12-24"): 1.004, ("S004", "2026-12-24"): 1.3}
    p13 = lambda s: us_fake.price(s, ny_ts(2026, 12, 24, 13, 0))            # noqa: E731
    svc.activate()
    run_until_ready(svc)
    i, j, ak = svc.sym_index["S003"], svc.sym_index["S004"], svc.book.auction_k
    assert ak == 108 and svc.confirmed_k < ak + 3 and not own()
    assert svc.history("us:mkt", "5m")["session_points"] == 43           # (the strip is drawn to 13:00, not to 16:00)
    assert svc.book.price_at(i, ak) == pytest.approx(p13("S003"), rel=1e-6)
    host.t = ny_ts(2026, 12, 24, 13, 33)
    run_until_ready(svc)                                                 # (asked, up to 16 min 20 s ago: not out yet)
    assert own() == [host.t - svcmod.CONFIRMED_LAG_S] and svc.official_for is None
    out[0] = True
    host.t = ny_ts(2026, 12, 24, 14, 34)
    run_until_ready(svc)
    assert len(own()) == 2 and svc.official_for == eve
    # after 13:00 the extended hours stand against as long after the other days' close, not their regular afternoon
    # (the synthetic market trades alike every session: 1.0; it read a tenth of it)
    for tf, sess in (("today", "ext"), ("1h", "ext"), ("today", "all"), ("today", "reg"), ("1h", "reg")):
        m = _mkt(svc, tf, "confirmed", sess)[0]
        assert m["rvol"] == pytest.approx(1.0, abs=0.06), (tf, sess)
    assert svc.book.price_at(i, ak) == pytest.approx(p13("S003") * 1.004, rel=1e-6)
    assert svc.book.price_at(j, ak) == pytest.approx(p13("S004"), rel=1e-6)      # (30% away: not believed)
    prev = svc.prev_close[i]
    assert svc.stock("S003", "today", "reg", "confirmed")["stock"]["ret_pct"] == pytest.approx(
        (p13("S003") * 1.004 / prev - 1) * 100, abs=1e-4)
    svc.book = None                                                      # (as after a new list of stocks: built again)
    run_until_ready(svc)
    assert len(own()) == 3 and svc.book.price_at(i, ak) == pytest.approx(p13("S003") * 1.004, rel=1e-6)
    host.t = ny_ts(2026, 12, 24, 17, 40)                                 # the close-out (17:00 + 20 minutes)
    run_until_ready(svc)
    head, cols = store.read_day(store.day_path(svc.base, eve))
    assert len(own()) == 3 and cols["close"][ak][head["symbols"].index("S003")] == pytest.approx(p13("S003") * 1.004, rel=1e-6)
    h2, again = make_service(tmp_path, keys, ny_ts(2026, 12, 25, 12, 0))   # Christmas Day, a new start
    h2.session.cross = {("S003", "2026-12-24"): 1.005}
    again.activate()
    run_until_ready(again)
    assert again.book.date == eve and len(own()) == 4 and own()[-1] == ny_ts(2026, 12, 24, 23, 59) + 59
    assert again.book.price_at(again.sym_index["S003"], ak) == pytest.approx(p13("S003") * 1.005, rel=1e-6)


def test_before_the_first_regular_bucket_a_regular_return_is_unchanged(tmp_path, keys, small):
    """Found in review: on the confirmed lane no regular bucket exists until ~09:51, and REG returns were the
    pre-market's moves (a +6% pre-market read +5.5% for 'the regular session'). A regular-session window is priced
    from the regular session only: unchanged until it has a print."""
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 9, 45))
    svc.activate()
    run_until_ready(svc)
    snap = svc.snapshot("today", "sector", "us:mkt", "reg", "confirmed")
    assert snap["market"]["ret_pct"] == 0.0 and snap["market"]["gross_usd"] == 0
    live = svc.snapshot("today", "sector", "us:mkt", "ext", "confirmed")
    assert live["market"]["ret_pct"] != 0.0                              # (the extended hours keep theirs)


def test_a_new_member_gets_its_anchor_and_history(tmp_path, keys, small, monkeypatch):
    """Found in review: a stock joining at a re-rank kept the ranking's close as its anchor (a two-session move read
    as one day) and its history was never fetched (no rvol or z for a month; its groups' history left it out)."""
    from moneyflow.usmarket import store, universe as U
    real = U.select

    def without(ranked, n, sp500, prev):
        out = real(ranked, n, sp500, prev)
        return {**out, "symbols": [s for s in out["symbols"] if s != "S039"]}
    monkeypatch.setattr(U, "select", without)
    now = ny_ts(2026, 12, 8, 11, 0)
    host, svc = make_service(tmp_path, keys, now)
    svc.activate()
    run_until_ready(svc)
    assert "S039" not in svc.symbols
    monkeypatch.setattr(U, "select", real)
    asyncio.run(svc._job_universe(now))                                 # (the weekly re-rank: S039 joins)
    run_until_ready(svc)
    assert "S039" in svc.symbols
    i = svc.sym_index["S039"]
    newest = max(store.days_on_disk(svc.base))
    head, cols = store.read_day(store.day_path(svc.base, newest))
    assert "S039" in head["symbols"] and head["fetched_by"]["S039"] == pytest.approx(now)
    j = head["symbols"].index("S039")
    assert svc.prev_close[i] == pytest.approx(cols["close"][svcmod.bvc.regular_close_k(newest)][j])
    st = svc.stock("S039", "today", "reg", "confirmed")["stock"]
    assert st["rvol"] is not None and st["z"] is not None
    # F4 (r23b's review): the extended-hours merge keeps fetched_by (without it S039's closes were divided again)
    snap = (svc.tree, list(svc.symbols), dict(svc.sym_index), list(svc.s5), list(svc.u), svc._tree_gen)
    assert asyncio.run(svc._ext_session(newest, snap))
    head2, _ = store.read_day(store.day_path(svc.base, newest))
    assert head2["fetched_by"]["S039"] == pytest.approx(now)


def test_the_stock_rows_say_how_much_is_estimated(tmp_path, keys, small):
    """Found in review: stock tiles and rows never got the LIVE est. marks: their rows carried no estimate share."""
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0))
    svc.activate("live")
    run_until_ready(svc)
    g = svc.snapshot("1h", "sub_industry", "us:mkt", "reg", "live")["groups"][0]["id"]
    rows = svc.snapshot("1h", "stock", g, "reg", "live")["stocks"]
    assert rows and all(0 < r["est_share"] < 1 for r in rows if r["gross_usd"] > 0)
    rows = svc.snapshot("1h", "stock", g, "reg", "confirmed")["stocks"]
    assert all(r["est_share"] == 0.0 for r in rows)



# ── round 23: the sectors without a contact ────────────────────────────────────────────────────────────────
def test_without_a_contact_the_sectors_come_from_the_funds_and_finnhub(tmp_path, keys, small):
    """Found in the parent's live run: with [us_market] contact empty, Wikipedia answered 403, every stock sat in one
    Unclassified group and the Finnhub labels never ran. Without GICS the S&P 500's sectors come from the SPDR sector
    funds' holdings and the others' from Finnhub's industry (our crosswalk), each sector's stocks grouped by that
    industry; the tab says what a contact is and where it would go, and never fills one in."""
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0))
    host.session.wiki_status = 403
    svc.activate()
    run_until_ready(svc)
    assert svc.fallback()
    snap = svc.snapshot("today", "sector", "us:mkt", "reg", "confirmed")
    jsonschema.validate(snap, US_SCHEMA)
    t = snap["taxonomy"]
    assert t["id"] == "sectors-approx" and "[us_market] contact" in t["prompt"] and "wikipedia.org" in t["prompt"]
    assert t["with_contact"]["measured"] == "2026-12-02" and "sub-industry" in t["prompt"]          # (what one adds)
    assert svc.status()["taxonomy"]["with_contact"]["sector_agreement_with_gics"][1] > 0.95
    assert len({g["id"] for g in snap["groups"]} - {"us:sec:00"}) == 11
    for i, s in enumerate(us_fake.SYMBOLS):
        c = svc.cls[s]
        if i < 20:                                                       # (the funds' members: their sector)
            assert c["class_source"] == "ssga" and c["code"][:2] == us_fake.stock_code(i)[:2], s
        else:                                                            # (the others: Finnhub's industry)
            assert c["class_source"] == "finnhub_sector" and c["code"][:2] == us_fake.SECTORS[i % 11] and c["approx"], s
    g = snap["groups"][0]["id"]
    ind = svc.snapshot("today", "industry_group", g, "reg", "confirmed")
    assert ind["groups"] and all(x["level"] == "industry_group" for x in ind["groups"])
    deeper = svc.snapshot("today", "industry", ind["groups"][0]["id"], "reg", "confirmed")
    below = deeper["groups"]
    assert len(below) == 1                                               # (no GICS industries: one level the tab skips)
    # the path marks an only child (each update rebuilt the tab's crumbs from it: without the mark Escape re-opened
    # the only child and stayed put)
    assert [x.get("single") for x in deeper["path"]] == [False, False, len(ind["groups"]) == 1]
    st = svc.snapshot("today", "stock", ind["groups"][0]["id"], "reg", "confirmed")
    assert st["stocks"] and all(s["approx"] for s in st["stocks"])
    # level=next: what a click opens, in one read (each only child on the way to the stocks took one of its own)
    gid = ind["groups"][0]["id"]
    nx = svc.snapshot("today", "next", gid, "reg", "confirmed")
    jsonschema.validate(nx, US_SCHEMA)
    ids = [x["id"] for x in nx["path"]]
    assert nx["level"] == "stock" and nx["stocks"] == st["stocks"] and ids[-1] == nx["parent"] != gid and gid in ids
    assert all(x["single"] for x in nx["path"][ids.index(gid) + 1:])
    assert svc.snapshot("today", "next", "us:mkt", "reg", "confirmed")["groups"] == snap["groups"]
    assert svc.snapshot("today", "next", g, "reg", "confirmed")["parent"] == (g if len(ind["groups"]) > 1 else nx["parent"])
    with pytest.raises(KeyError):
        svc.snapshot("today", "next", "us:sec:99", "reg", "confirmed")
    assert len([c for c in host.session.calls if "wikipedia.org" in c]) == 1      # (once a day without a contact)
    assert svc.status()["taxonomy"]["contact"] is False and not svc.s.get("contact")
    assert any("SPDR" in n for n in snap["notices"])



def test_the_standalone_servers_token_rules_and_the_contracts_errors(tmp_path, keys, small, monkeypatch):
    """Found in review: `serve --host` beyond this PC ran with no token (any LAN device sending 'Host: localhost' got
    in); '/' dropped ?token= on its way to the page (which then could not authenticate); the guard's refusals and an
    unknown path under /api/v1/us were not the documented error object."""
    from aiohttp import web
    from aiohttp.test_utils import TestClient, TestServer
    from moneyflow import cli
    from moneyflow.usmarket import __main__ as usmain, standalone
    monkeypatch.setattr(cli, "load_keys", lambda cfg: keys)
    called = []
    monkeypatch.setattr(standalone, "serve", lambda *a, **k: called.append(a))
    assert usmain.main(["serve", "--host", "0.0.0.0"]) == 2 and not called          # (no token: refused)
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0))
    svc.activate()
    run_until_ready(svc)

    async def go():
        app = standalone.make_app(svc, {"server": {"token": "t0k3n"}})
        async with TestClient(TestServer(app)) as c:
            r = await c.get("/?token=t0k3n", allow_redirects=False)
            assert r.headers["Location"] == "/us.html?token=t0k3n"            # (a fragment here would replace the asked one)
            r = await c.get("/api/v1/us/snapshot")
            assert r.status == 401 and (await r.json())["error"]["code"] == "unauthorized"
            r = await c.get("/api/v1/us/nope?token=t0k3n")
            assert r.status == 404 and (await r.json())["error"]["code"] == "not_found"
            r = await c.get("/api/v1/us?token=t0k3n", headers={"Host": "evil.example"})
            assert r.status == 403 and (await r.json())["error"]["code"] == "forbidden"
    asyncio.run(go())



def test_the_contract_lows(tmp_path, keys, small, monkeypatch):
    """Found in review: rows trimmed to `fields` failed the schema they were served with; a cut list said nothing;
    /search had no notices; /status served local paths (the account's name in them) to any origin; the night's
    state read a key the probe never writes; a webhook-only run never sent the US events (nothing activated it)."""
    import json as _json
    from moneyflow.usmarket import api
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0))
    assert not svc.active
    svc.attach_webhooks(_Hooks(["us_session_summary"]))                  # (a target naming a US event: started)
    assert svc.active
    run_until_ready(svc)
    snap = svc.snapshot("today", "sector", "us:mkt", "reg", "confirmed", limit=2)
    assert snap["truncated"] and snap["rows_total"] > 2 and len(snap["groups"]) == 2
    jsonschema.validate(api.trim(snap, ["flow_z"]), US_SCHEMA)
    assert svc.search("S00")["notices"]
    svc._err("export", OSError(13, "Permission denied", str(svc.base / "exports" / "groups_daily.csv")))
    e = svc.status()["errors"][-1]["error"]
    assert "groups_daily.csv" in e and str(tmp_path) not in e and str(tmp_path).replace(chr(92), "/") not in e
    (svc.base / "capabilities.json").write_text(_json.dumps({"checks": {"night": {"checked": True, "ok": True}}}))
    assert svc.night_state()["state"] == "verified"


def test_a_stock_missing_from_the_days_directory_is_unknown_and_the_ranking_runs_again(tmp_path, keys, small, monkeypatch):
    """Found in review: a ticker change mid-week read as 'did not trade' ($0, its price unchanged) until the weekly
    re-rank. The directory is checked once a trade date: a stock gone from it is not asked (unknown, not $0) and the
    ranking runs again that night."""
    from moneyflow.usmarket.sources import reference
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0))
    svc.activate()
    run_until_ready(svc)
    real = reference.directory

    async def without(session):
        a, b = await real(session)
        return "".join(x for x in a.splitlines(True) if not x.startswith("S005|")), b
    monkeypatch.setattr(reference, "directory", without)
    host.t += 86400                                                     # (the next trade date: checked again)
    asyncio.run(svc._job_listing(host.t))
    assert "S005" in svc.quarantine and svc.universe.get("stale") and svc._due_universe(host.t)
    # F1 (r23b's review): the re-rank leaves it out (ranked on Alpaca's last bars, it was kept, and the next day's
    # check asked for a re-rank every night); a failing re-rank is asked an hour later, not every round
    asyncio.run(svc._job_universe(host.t))
    assert "S005" not in svc.universe["symbols"] and not svc.universe.get("stale") and not svc._due_universe(host.t)
    svc.universe = {**svc.universe, "stale": True}

    async def down(session):
        raise OSError("the network is down")
    monkeypatch.setattr(reference, "directory", down)
    asyncio.run(svc._job_universe(host.t))
    assert svc.universe.get("stale") and svc.universe["symbols"] and not svc._due_universe(host.t + 60)
    assert svc._due_universe(host.t + 3601)



def test_finnhubs_rate_limit_pauses_the_labels_minutes_not_an_hour(tmp_path, keys, small, monkeypatch):
    """Found in the live first run: Finnhub's rate limit (a 429 after ~950 profile calls: its 60 a minute is shared
    with the map) stopped the labels for an hour, and without a contact the sectors wait on those profiles. A rate
    limit is asked again 2 minutes later, what came kept."""
    from moneyflow.usmarket import labels as LB
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0))
    real, n = host.session._finnhub, {"k": 0}

    def limited(path, q, h):
        n["k"] += 1
        if n["k"] == 5:
            return us_fake._Resp(429, '{"error":"API limit reached"}')
        return real(path, q, h)
    host.session._finnhub = limited
    svc.activate()
    asyncio.run(svc._labels_job(["S000", "S001", "S002", "S003", "S004", "S005"], []))
    assert svc.labels["state"] == "waiting" and len(svc.finnhub["profiles"]) == 4
    assert 0 < svc._labels_after - host.t <= svcmod.LABELS_LIMITED_S
    assert any("rate limit" in e["error"] for e in svc.status()["errors"])


def test_the_etag_and_the_pushes_follow_the_window_not_only_the_data(tmp_path, keys, small):
    """Found in review (#32): the ETag and the SSE/WebSocket pushes followed the data's generation only: at 09:30 a
    poller kept the last session's 'final' frame (304), a weekend's 1W kept Friday's. They follow the window too."""
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 9, 0))
    p = {"tf": "today", "session": "reg", "lane": "confirmed"}
    v0 = svc.version(p)
    host.t = ny_ts(2026, 12, 8, 9, 31)
    v1 = svc.version(p)
    assert v0[0] == v1[0] and v0 != v1 and v0[5] and not v1[5]           # (the last session pinned, then today's)


def test_ext_during_the_regular_session_reads_its_pre_market_whole(tmp_path, keys, small):
    """Found in review (F2): from 09:30 the live lane's EXT window ends with the pre-market, whose 09:25 bucket is
    whole, but its baselines took that bucket at the in-progress bucket's fraction (rvol 1.23 falling to 1.00 every
    5 minutes). The live and the confirmed lane read the same."""
    from moneyflow.usmarket.tree import MARKET
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 1) + 30)
    svc.activate("live")
    run_until_ready(svc)
    a = svc.snapshot("today", "sector", MARKET, "ext", "live")["market"]
    b = svc.snapshot("today", "sector", MARKET, "ext", "confirmed")["market"]
    assert a["rvol"] is not None and a["gross_usd"] == pytest.approx(b["gross_usd"])
    assert a["rvol"] == pytest.approx(b["rvol"]) and a["flow_z"] == pytest.approx(b["flow_z"])


def test_bars_fetched_after_an_ex_date_are_put_on_the_files_scale():
    """F4 (r23b's review): bars merged into a day file fetched before a split's ex-date are put back on its scale
    (prices x the ratio, shares / it, the dollars unchanged), else the file's split adjustment divides them twice."""
    from moneyflow.usmarket.sources.alpaca import Bars
    b = Bars()
    b.add({"t": "2026-12-03T14:30:00Z", "o": 10.0, "h": 11.0, "l": 9.0, "c": 10.0, "v": 400, "vw": 10.0, "n": 5})
    dicts = [{"t": "x", "o": 10.0, "h": 11.0, "l": 9.0, "c": 10.0, "v": 400, "vw": 10.0}]
    svcmod._rebase({"X": b, "Y": dicts}, {"X": 4.0, "Y": 4.0})
    assert b.c[0] == 40.0 and b.v[0] == 100.0 and b.c[0] * b.v[0] == 4000.0
    assert dicts[0]["c"] == 40.0 and dicts[0]["v"] == 100.0
