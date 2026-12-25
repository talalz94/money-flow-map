"""The sector funds' trades from the map's own Alpaca stream: the channels it lends (its own symbols always first), the minutes
built from them, and the view's figures between two rounds of the minute lane. Fake servers and a synthetic market only."""
import asyncio
import json
import types

import aiohttp
import jsonschema
import pytest
from aiohttp import web

import us_fake as F
from conftest import ny_ts
from moneyflow import clock
from moneyflow.connectors.alpaca import AlpacaStream, FreeChannels
from moneyflow.series import Instrument
from moneyflow.usmarket import service as svcmod, tap
from test_us_service import US_SCHEMA, make_service, run_until_ready, small  # noqa: F401 - a fixture

MAP = ["TLT", "UUP", "GLD", "SLV", "USO", "QQQ", "SPY", "VIXY", "HYG", "IEF", "IWM"]


class Guest:
    def __init__(self):
        self.said, self.got = [], []

    def opened(self, now, symbols):
        self.said.append(sorted(symbols))

    def closed(self, why):
        self.said.append(why)

    def trade(self, m):
        self.got.append(m["S"])


class Alpaca:
    """Alpaca's stream as measured on 25 Dec 2026: every subscribe answered with the whole list, one over the limit refused
    whole (405) with what was subscribed left as it was."""
    def __init__(self, limit=FreeChannels.CHANNELS):
        self.limit, self.asked, self.sock, self.trades, self.quotes = limit, [], None, set(), set()

    async def handler(self, request):
        ws = self.sock = web.WebSocketResponse()
        await ws.prepare(request)
        self.trades, self.quotes = set(), set()
        await ws.send_str('[{"T":"success","msg":"connected"}]')
        async for m in ws:
            j = json.loads(m.data)
            if j["action"] == "auth":
                await ws.send_str('[{"T":"success","msg":"authenticated"}]')
                continue
            t, q = set(j.get("trades", ())), set(j.get("quotes", ()))
            self.asked.append((j["action"], sorted(t)))
            if j["action"] == "unsubscribe":
                self.trades, self.quotes = self.trades - t, self.quotes - q
            elif len(self.trades | t) + len(self.quotes | q) > self.limit:
                await ws.send_str('[{"T":"error","code":405,"msg":"symbol limit exceeded"}]')
                continue
            else:
                self.trades, self.quotes = self.trades | t, self.quotes | q
            await ws.send_str(json.dumps([{"T": "subscription", "trades": sorted(self.trades), "quotes": sorted(self.quotes)}]))
        return ws

    async def print(self, *symbols):
        await self.sock.send_str(json.dumps([{"T": "t", "S": s, "p": 81.5, "s": 100, "t": "2026-12-08T16:30:00.123456789Z"} for s in symbols]))


async def until(cond, s=6.0):
    for _ in range(int(s / 0.02)):
        if cond():
            return
        await asyncio.sleep(0.02)
    raise AssertionError("not in time")


def with_stream(keys, srv, own, go):
    """`go(stream, instruments)` beside a running stream on the fake server."""
    async def main():
        app = web.Application()
        app.router.add_get("/ws", srv.handler)
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        async with aiohttp.ClientSession() as s:
            ctx = types.SimpleNamespace(engine=types.SimpleNamespace(), clock=clock.Clock(), keys=keys, session=s)
            a = AlpacaStream(ctx, {"ws_url": f"ws://127.0.0.1:{site._server.sockets[0].getsockname()[1]}/ws", "quote_symbols": ["TLT"]})
            inst = {y: Instrument(f"alpaca:{y}", "alpaca", y, "24/7") for y in own}
            for y, i in inst.items():
                a.add(y, i)
            t = asyncio.create_task(a.run())
            try:
                await go(a, inst)
            finally:
                t.cancel()
                await asyncio.gather(t, return_exceptions=True)
        await runner.cleanup()
    asyncio.run(main())


def test_the_maps_stream_lends_its_free_channels_and_keeps_its_own(keys):
    srv, g, funds = Alpaca(), Guest(), list(F.ETF_SYMBOLS)

    async def go(a, inst):
        a.free.lend(funds, g)                                   # (asked before the connection is up)
        await until(lambda: g.said)
        assert srv.asked == [("subscribe", sorted(MAP)), ("subscribe", sorted(funds))]     # the map's own first, alone
        assert g.said == [sorted(funds)] and len(srv.trades) + len(srv.quotes) == 30       # exactly what the plan allows
        await srv.print("XLK")
        await until(lambda: g.got)
        assert a.last_print is None                             # (no print of the map's: its silence check goes on)
        await srv.print("TLT", "XLE")
        await until(lambda: len(g.got) == 2)
        assert inst["TLT"].price == 81.5 and g.got == ["XLK", "XLE"] and a.last_print is not None
        for _ in range(3):
            a.free.lend(funds, g)                               # (each round of the view's: nothing new to say)
        await srv.sock.close()                                  # the connection breaks: the map's own first again
        await until(lambda: len(g.said) == 3)
        assert g.said[1:] == ["the stream reconnects", sorted(funds)]
        assert srv.asked[2:] == [("subscribe", sorted(MAP)), ("subscribe", sorted(funds))]
        a.free.lend([], g)
        await until(lambda: srv.trades == set(MAP))
        assert srv.asked[-1] == ("unsubscribe", sorted(funds)) and g.said[3:] == [""] and a.health.errors == 0
        a.free.lend(funds, g)                                   # (and asked for again: someone watches again)
        await until(lambda: g.said[4:] == [sorted(funds)])
    with_stream(keys, srv, MAP, go)


def test_only_the_free_channels_and_never_a_symbol_of_the_maps(keys):
    """A map with more series, one of them a sector fund: what fits, in the funds' order; that fund's trades go to both, and
    giving the channels back leaves it to the map."""
    srv, g, funds, own = Alpaca(), Guest(), list(F.ETF_SYMBOLS), MAP + ["XLE", "AAPL", "MSFT"]

    async def go(a, inst):
        a.free.lend(funds, g)
        await until(lambda: len(g.said) == 2)                   # (XLE at once, the map has it; then the others)
        lent = [s for s in funds if s != "XLE"][:30 - len(own) - 1]
        assert srv.asked[1] == ("subscribe", sorted(lent)) and len(lent) == 15 and g.said == [["XLE"], sorted(lent + ["XLE"])]
        await srv.print("XLE")
        await until(lambda: g.got)
        assert inst["XLE"].price == 81.5
        a.free.lend([], g)
        await until(lambda: srv.trades == set(own))
    with_stream(keys, srv, own, go)


def test_a_refusal_changes_nothing_for_the_map(keys):
    srv, g = Alpaca(limit=20), Guest()                          # (fewer channels than counted on)

    async def go(a, inst):
        a.free.lend(F.ETF_SYMBOLS, g)
        await until(lambda: g.said)
        assert g.said == ["no free channels"] and srv.trades == set(MAP) and a.health.errors == 0
        a.free.lend(F.ETF_SYMBOLS, g)                           # (the view's next round: not asked again on this connection)
        await srv.print("TLT")
        await until(lambda: inst["TLT"].price == 81.5)
        assert len(srv.asked) == 2 and a.health.detail == "authenticated"
    with_stream(keys, srv, MAP, go)


def test_a_guest_that_fails_is_let_go_and_the_maps_trades_go_on(keys):
    srv, g = Alpaca(), Guest()

    def broken(m):
        raise ValueError("the guest's own fault")

    async def go(a, inst):
        a.free.lend(F.ETF_SYMBOLS, g)
        await until(lambda: g.said)
        g.trade = broken
        await srv.print("XLK", "TLT")                           # (both in one message)
        await until(lambda: srv.trades == set(MAP))
        assert inst["TLT"].price == 81.5 and a.free.guest is None and g.said[-1] == "it failed" and a.health.errors == 0
    with_stream(keys, srv, MAP, go)


def test_a_map_that_fills_every_channel_has_none_to_lend(keys):
    own = [f"S{i:02d}" for i in range(29)] + ["TLT"]            # (29 trades, TLT's trades and its quotes: 31)
    srv, g = Alpaca(limit=40), Guest()

    async def go(a, inst):
        a.free.lend(F.ETF_SYMBOLS, g)
        await until(lambda: g.said)
        assert g.said == ["no free channels"] and len(srv.asked) == 1 and srv.trades == set(own)
    with_stream(keys, srv, own, go)


def test_minutes_are_built_as_alpaca_builds_its_bars():
    t = tap.Tap(["XLK", "XLF"])
    say = lambda s, at, p, size, *c, x="V": t.trade({"S": s, "x": x, "p": p, "s": size, "c": list(c), "t": at})  # noqa: E731
    say("XLK", "2026-12-08T15:00:30Z", 90.0, 100, " ")          # (nothing is on yet)
    assert not t.minutes and not t.runs_on(0)
    now = clock.parse_iso("2026-12-08T15:00:31Z")
    t.opened(now, ["XLK", "XLF"])
    m = int(now // 60) + 1                                      # the first whole minute
    say("XLK", "2026-12-08T15:00:59Z", 90.0, 100, " ")
    say("XLK", "2026-12-08T15:01:00.5Z", 90.0, 10, " ", "I")    # an odd lot: its dollars, no price
    assert t.newer(0) == {} and t.runs_on(m) and not t.runs_on(m - 1)
    say("XLK", "2026-12-08T15:01:10Z", 91.0, 100, " ")
    say("XLK", "2026-12-08T15:01:20Z", 92.0, 200, " ", "F")
    say("XLK", "2026-12-08T15:01:30Z", 95.0, 1, "@", "I")
    say("SPY", "2026-12-08T15:01:30Z", 600.0, 100, " ")         # (not one of its funds)
    say("XLK", "2026-12-08T15:01:40Z", 99.0, 100, " ", x="D")   # (a paid feed's other venue: the estimate is IEX's scaled)
    say("XLF", "2026-12-08T15:02:01Z", 50.0, 100, " ")
    assert t.newer(m) == {(0, m): (91.0, 92.0, 900.0 + 9100.0 + 18400.0 + 95.0), (1, m + 1): (50.0, 50.0, 5000.0)}
    assert t.newer(m + 1) == {(1, m + 1): (50.0, 50.0, 5000.0)} and len(t.minutes) == 1     # (the lane has the first now)
    t.closed("the stream reconnects")
    assert not t.runs_on(m + 1) and t.newer(0) == {} and t.symbols == []


def test_the_view_finds_the_maps_stream_and_the_default_map_leaves_room_for_every_fund(cfg, keys):
    from moneyflow.engine import Engine
    from moneyflow.usmarket.host import EngineHost
    eng, g = Engine(cfg, keys, clock.Clock(fixed=ny_ts(2026, 12, 8, 11, 0))), Guest()
    host = EngineHost(eng)
    assert host.lend_stream(F.ETF_SYMBOLS, g) is False          # (the map not started yet: no stream)
    eng.make_connectors()
    st = eng.connectors["alpaca"]
    assert isinstance(st, AlpacaStream) and host.lend_stream(F.ETF_SYMBOLS, g) is True
    assert st.free.guest is g and st.free.wanted == F.ETF_SYMBOLS
    own = set(st.subs)
    assert own and not own & set(F.ETF_SYMBOLS)
    assert len(own) + len(st.quote_syms & own) + len(F.ETF_SYMBOLS) <= FreeChannels.CHANNELS
    assert host.lend_stream([], g) is True and st.free.guest is None


def _trades(svc, t0, t1, step=5.0):
    """The funds' IEX trades of the synthetic market over [t0, t1), one every `step` seconds, as the stream sends them."""
    n = int(round((t1 - t0) / step))
    for i in range(n):
        t = t0 + i * step
        for s in F.ETF_SYMBOLS:
            p = F.price(s, t + step)
            svc.tap.trade({"S": s, "t": clock.iso(t), "p": p, "s": F.dollars(s, t, step) * F.iex_share(s) / p, "c": [" "]})


def test_the_funds_follow_their_trades_between_two_rounds_of_the_minute_lane(tmp_path, keys, small, monkeypatch):  # noqa: F811
    from aiohttp.test_utils import TestClient, TestServer
    from moneyflow.usmarket import api
    now = ny_ts(2026, 12, 8, 11, 1)
    host, svc = make_service(tmp_path, keys, now)
    host.stream = True
    svc.activate()
    run_until_ready(svc)
    assert host.lent == []                                      # nobody watches the live estimate: nothing asked for

    def step(t):
        host.t = t
        svc.activate("live")
        run_until_ready(svc)

    def rows(d):
        return {r["symbol"]: r for r in d["rows"]}
    live = {"lane": "live"}
    step(now + 10)
    assert host.lent == [F.ETF_SYMBOLS]
    assert [bool(svc._funds_wanted(ny_ts(2026, 12, 8, *t))) for t in ((9, 24), (9, 26), (15, 59), (16, 0))] == [False, True, True, False]
    assert "through" not in svc.funds() and svc.funds_version(live) is None    # (the first whole minute is 11:02)
    step(now + 70)                                              # the lane has 11:01: the trades run on from it
    before = [list(col) for col in svc.etf.book.gross]
    _trades(svc, now + 60, now + 100)
    host.t = now + 100                                          # 11:02:40, no round of the lane's in between
    d, snap = svc.funds(), svc.snapshot("today", "sector", "us:mkt", "reg", "live")
    jsonschema.validate(snap, US_SCHEMA)
    assert d["through"] == clock.iso(now + 100) and snap["window"]["end"] == clock.iso(now + 60)
    assert snap["etf_activity"] == d and [list(col) for col in svc.etf.book.gross] == before     # (the lanes' book: as it was)
    for i, s in enumerate(F.ETF_SYMBOLS):
        r = rows(d)[s]
        assert r["ret_pct"] == pytest.approx((F.price(s, now + 100) / svc.etf.prev_close[i] - 1) * 100, abs=1e-3), s   # the last trade
        assert r["rvol"] == pytest.approx(1.0, abs=0.03), s     # (its usual to 11:02:40 too)
    for tf, s in (("1h", "reg"), ("today", "all"), ("1h", "all")):
        assert svc.funds(tf, s)["through"] == d["through"], (tf, s)
    assert all(r["rvol"] == pytest.approx(1.0, abs=0.05) for r in svc.funds("1h")["rows"])
    assert "through" not in svc.funds("today", "ext") and "through" not in svc.funds("today", "reg", "confirmed")
    assert svc.funds_version(live) == (svc.tap.trades,)
    assert svc.funds_version({"lane": "confirmed"}) is None and svc.funds_version({"lane": "live", "session": "ext"}) is None

    async def page():                                           # what an open page is sent between two snapshots
        monkeypatch.setattr(api, "FUNDS_MIN_S", 0.0)
        app = web.Application()
        api.add_routes(app, svc, types.SimpleNamespace(stream_opened=lambda: None, stream_closed=lambda: None))
        async with TestClient(TestServer(app)) as c:
            r = await c.get("/api/v1/us/sse?topic=snapshot&tf=today&level=next&parent=us:mkt&session=reg&lane=live&funds=1")

            async def event():
                while True:
                    ev = (await asyncio.wait_for(r.content.readuntil(b"\n\n"), 20)).decode()
                    if ev.startswith("event: "):
                        name, data = ev[7:].split("\ndata: ")
                        return name, json.loads(data)
            assert (await event())[0] == "snapshot"
            _trades(svc, now + 100, now + 120)
            host.t = now + 120
            name, got = await event()
            while name == "funds" and got["through"] != clock.iso(now + 120):        # (one with the snapshot's own trades first)
                name, got = await event()
            assert name == "funds" and got == json.loads(json.dumps(svc.funds()))
            svc.tap.closed("the stream reconnects")             # a break: the minute's figures again, at once
            name, got = await event()
            assert name == "funds" and "through" not in got
            r.close()
    heard = dict(vars(svc.tap))
    asyncio.run(page())
    vars(svc.tap).update(heard)                                 # (as if there had been no break; the page's trades included)
    assert svc.funds()["through"] == clock.iso(now + 120)
    mine = rows(svc.funds())
    step(now + 125)                                             # the lane's own bar of 11:02 takes the place of its trades
    lane = rows({"rows": svc.etf.rows(svc._window("today", "reg", now + 125, "live"), "live")})
    for s in F.ETF_SYMBOLS:                                     # (the shares, learned on, move the older estimates by 0.03%)
        assert mine[s]["gross_usd"] == pytest.approx(lane[s]["gross_usd"], rel=2e-4), s
        assert mine[s]["net_usd"] == pytest.approx(lane[s]["net_usd"], abs=2e-4 * lane[s]["gross_usd"]), s
    svc.tap.closed("the stream reconnects")
    host.t = now + 140
    assert "through" not in svc.funds()
    svc.tap.opened(host.t, F.ETF_SYMBOLS)
    assert "through" not in svc.funds()                         # (11:03 was not heard whole)
    step(now + 185)                                             # (11:04 is, and the lane has 11:03)
    assert svc.funds()["through"] == clock.iso(now + 185)
    host.t = now + 185 + svcmod.HOT_S + 60                      # nobody watches any more: the channels are given back
    asyncio.run(svc.round())
    assert host.lent[-1] == [] and svc.status()["fund_stream"]["funds"] == 0
    step(ny_ts(2026, 12, 8, 14, 0) + 10)
    assert host.lent[-1] == F.ETF_SYMBOLS
    svc.tap.opened(host.t, F.ETF_SYMBOLS[:-1])                  # (a map with a symbol more: no free channel for the last)
    step(ny_ts(2026, 12, 8, 14, 1) + 10)
    _trades(svc, host.t - 10, host.t + 30)
    host.t += 30
    d, w = svc.funds("1h"), svc._window("1h", "reg", host.t, "live")
    assert "through" in d and rows(d)["GDX"] == rows({"rows": svc.etf.rows(w, "live")})["GDX"]
    assert all(r["rvol"] == pytest.approx(1.0, abs=0.05) for r in d["rows"])
    step(ny_ts(2026, 12, 8, 15, 59) + 30)
    assert host.lent[-1] == F.ETF_SYMBOLS
    step(ny_ts(2026, 12, 8, 16, 1) + 5)                         # the session is over
    assert host.lent[-1] == [] and "through" not in svc.funds()


def test_the_streams_trades_are_not_asked_for_when_they_are_switched_off(tmp_path, keys, small):  # noqa: F811
    host, svc = make_service(tmp_path, keys, ny_ts(2026, 12, 8, 11, 0) + 30, fund_stream=False)
    host.stream = True
    svc.activate("live")
    run_until_ready(svc)
    assert host.lent == [] and svc.funds()["rows"]
