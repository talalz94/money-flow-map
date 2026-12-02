"""US equity sessions from 23/5's launch (Sunday 6 Dec 2026, 21:00 New York): the night session and the
20:00-21:00 pause by trade date, the late session's 17:00 end on early-close days, the launch date as a
setting, and what the night changes in the map: labels only. The regular session stays the only input to
σ, z, TODAY, the windows, the arrows, the risk meter, the narrative and the stock screen; extended and night
prices are a display-only reading, never live from a feed that does not cover the night (IEX)."""
import datetime as dt

import pytest

from conftest import filled_engine_at, ny_ts
from moneyflow import clock


@pytest.fixture(autouse=True)
def _launch_date():
    """Each test starts from the default launch date and leaves it so."""
    clock.set_us_23x5_first_trade_date(dt.date(2026, 12, 7))
    yield
    clock.set_us_23x5_first_trade_date(dt.date(2026, 12, 7))


@pytest.mark.parametrize("when, session, trade_date", [
    ((2026, 12, 6, 20, 30), "closed", None),            # Sunday: nothing before 21:00
    ((2026, 12, 6, 21, 30), "overnight", "2026-12-07"),  # the first night session
    ((2026, 12, 7, 2, 0), "overnight", "2026-12-07"),
    ((2026, 12, 7, 3, 59), "overnight", "2026-12-07"),
    ((2026, 12, 7, 4, 0), "pre", "2026-12-07"),
    ((2026, 12, 7, 9, 30), "regular", "2026-12-07"),
    ((2026, 12, 7, 16, 0), "post", "2026-12-07"),
    ((2026, 12, 7, 20, 30), "pause", "2026-12-08"),      # Monday to Thursday, 20:00-21:00
    ((2026, 12, 7, 22, 0), "overnight", "2026-12-08"),   # the trade date rolls at 20:00
    ((2026, 12, 10, 20, 59), "pause", "2026-12-11"),
    ((2026, 12, 10, 21, 0), "overnight", "2026-12-11"),
    ((2026, 12, 11, 20, 30), "closed", None),            # Friday night: the week ends at 20:00
    ((2026, 12, 11, 22, 0), "closed", None),
    ((2026, 12, 12, 12, 0), "closed", None),             # Saturday
    ((2026, 12, 24, 12, 59), "regular", "2026-12-24"),   # Christmas Eve: an early close (13:00)
    ((2026, 12, 24, 13, 30), "post", "2026-12-24"),
    ((2026, 12, 24, 17, 30), "closed", None),            # its late session ends at 17:00
    ((2026, 12, 24, 22, 0), "closed", None),             # no night before Christmas
    ((2026, 12, 27, 21, 30), "overnight", "2026-12-28"),
    ((2026, 12, 31, 22, 0), "closed", None),             # no night before New Year's Day
    ((2027, 1, 17, 22, 0), "closed", None),              # Sunday before Martin Luther King Jr. Day
    ((2027, 1, 18, 20, 30), "closed", None),             # the holiday's evening: not open before 21:00
    ((2027, 1, 18, 21, 30), "overnight", "2027-01-19"),  # it opens at 21:00 on the holiday itself
    ((2027, 11, 25, 22, 0), "overnight", "2027-11-26"),  # Thanksgiving night, before the early close
    ((2026, 11, 26, 22, 0), "closed", None),             # (2026: before the launch)
    ((2026, 11, 24, 21, 0), "closed", None),             # before the launch: as always
    ((2026, 11, 27, 17, 0), "closed", None),             # early close: the late session ended at 17:00
])
def test_sessions_and_trade_dates(when, session, trade_date):
    t = ny_ts(*when)
    assert clock.us_equity_session(t) == session
    info = clock.us_session_info(t)
    assert info["session"] == session and info["trade_date"] == trade_date
    if trade_date is not None:
        assert clock.us_trade_date(t).isoformat() == trade_date


@pytest.mark.parametrize("when, session, trade_date", [
    ((2027, 3, 13, 21, 30), "closed", None),             # DST starts Sunday 14 Mar 2027 (02:00 -> 03:00)
    ((2027, 3, 14, 20, 30), "closed", None),
    ((2027, 3, 14, 21, 0), "overnight", "2027-03-15"),
    ((2027, 3, 15, 3, 59), "overnight", "2027-03-15"),
    ((2027, 3, 15, 4, 0), "pre", "2027-03-15"),
    ((2027, 3, 15, 20, 30), "pause", "2027-03-16"),
    ((2027, 11, 6, 22, 0), "closed", None),              # DST ends Sunday 7 Nov 2027 (02:00 -> 01:00)
    ((2027, 11, 7, 21, 0), "overnight", "2027-11-08"),
    ((2027, 11, 8, 3, 59), "overnight", "2027-11-08"),
    ((2027, 11, 8, 4, 0), "pre", "2027-11-08"),
    ((2027, 11, 8, 20, 0), "pause", "2027-11-09"),
])
def test_dst_weeks(when, session, trade_date):
    t = ny_ts(*when)
    assert clock.us_equity_session(t) == session and clock.us_session_info(t)["trade_date"] == trade_date


def test_the_dst_weeks_night_sessions_last_seven_hours_of_real_time():
    """21:00-04:00 New York is 7 hours of real time on both DST Sundays (neither change falls in it)."""
    for sunday in ((2027, 3, 14), (2027, 11, 7)):
        start = ny_ts(*sunday, 21, 0)
        mins = [m for m in range(0, 9 * 60) if clock.us_equity_session(start + m * 60) == "overnight"]
        assert mins[0] == 0 and len(mins) == 7 * 60


def test_the_launch_date_is_a_setting():
    sun = ny_ts(2026, 12, 6, 21, 30)
    clock.set_us_23x5_first_trade_date(dt.date(2026, 12, 14))       # the launch slips a week
    assert clock.us_equity_session(sun) == "closed" and not clock.market_open("us_23x5", sun)
    assert clock.us_equity_session(ny_ts(2026, 12, 13, 21, 30)) == "overnight"
    clock.set_us_23x5_first_trade_date(None)                         # no night session
    assert clock.us_equity_session(ny_ts(2026, 12, 13, 21, 30)) == "closed"
    assert clock.us_session_info(sun)["night_sessions_from"] is None


def test_the_config_takes_the_launch_date_and_checks_it(tmp_path, keys):
    from moneyflow import config as cfgmod
    from moneyflow.engine import Engine
    c = cfgmod.load(paths=[], overrides={"general": {"data_dir": str(tmp_path / "d"),
                                                     "us_23x5_first_trade_date": "2026-12-14"}})
    Engine(c, keys, clock.Clock(fixed=ny_ts(2026, 12, 6, 12)))
    assert clock.US_23X5_FIRST_TRADE_DATE == dt.date(2026, 12, 14)
    c = cfgmod.load(paths=[], overrides={"general": {"data_dir": str(tmp_path / "d"), "us_23x5_first_trade_date": ""}})
    Engine(c, keys, clock.Clock(fixed=ny_ts(2026, 12, 6, 12)))
    assert clock.US_23X5_FIRST_TRADE_DATE is None
    with pytest.raises(cfgmod.ConfigError):
        cfgmod.load(paths=[], overrides={"general": {"us_23x5_first_trade_date": "7 Dec"}})


def test_hours_profiles_regular_extended_and_23x5():
    night, pause, pre, sat = ny_ts(2026, 12, 7, 22), ny_ts(2026, 12, 7, 20, 30), ny_ts(2026, 12, 8, 8), ny_ts(2026, 12, 12, 12)
    assert not clock.market_open("us_regular", night) and not clock.market_open("us_regular", pre)
    assert not clock.market_open("us_extended", night) and clock.market_open("us_extended", pre)   # the day session only
    assert clock.market_open("us_23x5", night) and clock.market_open("us_23x5", pre)
    assert not clock.market_open("us_23x5", pause) and not clock.market_open("us_23x5", sat)
    assert clock.default_calendar("us_23x5") == "us_equity" and clock.has_shut_hours("us_23x5")


def test_the_iex_stream_relies_on_its_heartbeat_outside_iex_hours():
    """`us_extended` said "!= closed": with night states it would have covered the night, and the IEX
    stream (no trade at night) would have used its 600 s silence limit all night: a reconnect every 10
    minutes. IEX trades 08:00-17:00: outside that, silence is normal and the heartbeat checks the link."""
    from moneyflow.connectors.alpaca import AlpacaStream
    from moneyflow.keys import KeyStore
    import types
    for url, when, limit in [("wss://stream.data.alpaca.markets/v2/iex", (2026, 12, 7, 22), 3600.0),
                             ("wss://stream.data.alpaca.markets/v2/iex", (2026, 12, 8, 5), 3600.0),
                             ("wss://stream.data.alpaca.markets/v2/iex", (2026, 12, 8, 18), 3600.0),
                             ("wss://stream.data.alpaca.markets/v2/iex", (2026, 12, 8, 10), 600.0),
                             ("wss://stream.data.alpaca.markets/v2/iex", (2026, 12, 8, 16, 30), 600.0),
                             ("wss://stream.data.alpaca.markets/v2/sip", (2026, 12, 8, 5), 600.0),
                             ("wss://stream.data.alpaca.markets/v2/sip", (2026, 12, 7, 22), 3600.0)]:
        ctx = types.SimpleNamespace(engine=types.SimpleNamespace(), clock=clock.Clock(fixed=ny_ts(*when)),
                                    keys=KeyStore(), session=None)
        st = AlpacaStream(ctx, {"ws_url": url})
        assert st.idle_limit() == limit, (url, when)



# ── what a night snapshot says ─────────────────────────────────────────────────────────────────────
def test_a_night_snapshot_labels_the_session_and_keeps_the_regular_reading(cfg, keys):
    import json
    from pathlib import Path
    import jsonschema
    from moneyflow.server import one_tf
    now = ny_ts(2026, 12, 7, 22, 0)
    eng = filled_engine_at(cfg, keys, now)
    snap = eng.snapshot()
    m = snap["market"]
    assert m["us_equities"] == "closed"                           # (its documented day-session meaning)
    assert m["us_session"]["session"] == "overnight" and m["us_session"]["trade_date"] == "2026-12-08"
    assert m["us_session"]["next_regular_open"] == clock.iso(ny_ts(2026, 12, 8, 9, 30))
    t = one_tf(snap, "today")
    schema = json.loads((Path(__file__).resolve().parents[1] / "moneyflow" / "schema" / "snapshot.schema.json").read_text())
    jsonschema.validate(t, schema)
    nodes, aux = {n["id"]: n for n in t["nodes"]}, {n["id"]: n for n in t["aux"]}
    ref = next(r for r in nodes["ndx"]["reference"] if r["symbol"] == "QQQ")
    assert ref["status"] == "closed"                              # its regular session's reading, as before
    assert aux["hyg"]["status"] == "closed" and aux["hyg"]["z"] is None      # the night never enters z
    cav = " ".join(b["text"] for b in t["narrative"] if b["id"] == "caveat")
    assert "US stock market in its overnight session" in cav and "until the US regular session opens" in cav
    desc = nodes["bonds"]["source"]["description"]
    assert "TLT outside its regular session (overnight session)" in desc and "market closed" not in desc


def test_the_pause_and_a_friday_night_read_as_before(cfg, keys):
    from moneyflow.server import one_tf
    for when, sess, phrase in (((2026, 12, 7, 20, 30), "pause", "US stock market in its 20:00-21:00 pause"),
                               ((2026, 12, 11, 22, 0), "closed", "US stock market closed")):
        eng = filled_engine_at(cfg, keys, ny_ts(*when))
        snap = eng.snapshot()
        assert snap["market"]["us_session"]["session"] == sess and snap["market"]["us_equities"] == "closed"
        cav = " ".join(b["text"] for b in one_tf(snap, "today")["narrative"] if b["id"] == "caveat")
        assert phrase in cav


# ── the extended reading: display only ─────────────────────────────────────────────────────────────
def _etf(hours="us_regular"):
    from moneyflow.series import Instrument
    inst = Instrument("alpaca:TLT", "alpaca", "TLT", hours, volume=True)
    close_ts = ny_ts(2026, 12, 7, 15, 59)
    inst.on_price(90.0, close_ts, close_ts + 0.1)                  # the regular close
    return inst, close_ts


def test_extended_prints_are_kept_aside_newest_by_event_time():
    inst, close_ts = _etf()
    a, b = ny_ts(2026, 12, 7, 16, 30), ny_ts(2026, 12, 7, 22, 15)
    inst.on_price(90.5, a, a + 1)                                  # post-market
    inst.on_price(91.0, b, b + 1, kind="mid")                     # a night quote's mid (on a feed that has one)
    inst.on_price(89.0, b - 600, b + 2)                            # reported late (older than the newest)
    assert inst.price == 90.0 and inst.ts == close_ts             # the series stays on the session
    e = inst.ext
    assert (e["price"], e["ts"], e["kind"], e["session"]) == (91.0, b, "mid", "overnight")
    assert e["prints"] == 2 and e["late"] == 1


def test_the_extended_reading_resets_at_the_open():
    inst, _ = _etf()
    pre = ny_ts(2026, 12, 8, 8, 0)
    inst.on_price(90.2, pre, pre + 1)
    assert inst.ext["session"] == "pre" and inst.ext["prints"] == 1
    op = ny_ts(2026, 12, 8, 9, 30) + 5
    inst.on_price(90.4, op, op + 1)
    assert inst.ext is None and inst.price == 90.4


def test_night_trades_leave_the_volume_unchanged():
    """With the SIP feed night trades would reach the volume, whose baselines have none: "volume vs
    usual" skewed for weeks. Pre- and post-market volume counts as before (history has it too)."""
    inst, _ = _etf()
    night, post = ny_ts(2026, 12, 7, 22, 0), ny_ts(2026, 12, 7, 16, 30)
    inst.on_trade_volume(night, 1e6)
    inst.on_trade_volume(ny_ts(2026, 12, 7, 20, 30), 1e6)          # (the pause: late ATS prints)
    assert not inst._vol_acc
    inst.on_trade_volume(post, 5e5)
    assert sum(v[0] for v in inst._vol_acc.values()) == 5e5


def test_seeded_night_bars_leave_the_volume_unchanged():
    from moneyflow.series import G5_STEP
    inst, _ = _etf()
    k_night, k_post = int(ny_ts(2026, 12, 7, 22, 0) // G5_STEP), int(ny_ts(2026, 12, 7, 16, 30) // G5_STEP)
    closes = [(k * G5_STEP, 90.0) for k in (k_post, k_night)]
    inst.seed("g5", closes, (k_night + 2) * G5_STEP, [(k_post * G5_STEP, 5e5, 0.0), (k_night * G5_STEP, 1e6, 0.0)])
    q_night = inst.v5.get(k_night)[0]
    assert inst.v5.get(k_post)[0] == 5e5 and q_night != q_night        # (NaN: none recorded)



def test_a_night_snapshot_shows_an_etfs_extended_reading_against_its_regular_close(cfg, keys):
    """Display only: the reference row keeps its regular reading (closed, its regular close); the night's
    print is a separate, labelled reading, with its feed's coverage said."""
    from moneyflow.server import one_tf
    now = ny_ts(2026, 12, 7, 22, 0)
    eng = filled_engine_at(cfg, keys, now)
    qqq = eng.instruments["alpaca:QQQ"]
    qqq.price, qqq.ts = 500.0, ny_ts(2026, 12, 7, 15, 59)        # its regular close
    qqq.ext = None                                                # (the fixture's synthetic night bars)
    qqq.on_price(502.5, now - 120, now - 119)                     # a night print (a feed that has the night)
    t = one_tf(eng.snapshot(), "today")
    nodes = {n["id"]: n for n in t["nodes"]}
    ref = next(r for r in nodes["ndx"]["reference"] if r["symbol"] == "QQQ")
    assert ref["status"] == "closed" and ref["price"] == 500.0
    e = ref["extended"]
    assert e["session"] == "overnight" and e["kind"] == "trade" and e["indicative"] is True and e["prints"] == 1
    assert e["change_pct_vs_regular_close"] == pytest.approx(0.5) and e["age_s"] == pytest.approx(120, abs=1)
    assert e["label"] == "indicative, thin" and "nothing at night" in e["coverage"]
    assert nodes["bonds"]["extended"] is None                     # (TLT printed nothing since its close)


def test_no_extended_reading_in_the_regular_session(cfg, keys):
    from moneyflow.server import one_tf
    now = ny_ts(2026, 12, 8, 11, 0)
    eng = filled_engine_at(cfg, keys, now)
    qqq = eng.instruments["alpaca:QQQ"]
    qqq.ext = {"price": 501.0, "ts": now - 3600 * 3, "kind": "trade", "session": "pre", "prints": 3, "late": 0,
               "source": "alpaca", "recv_ts": now}
    t = one_tf(eng.snapshot(), "today")
    nodes = {n["id"]: n for n in t["nodes"]}
    assert all(r.get("extended") is None for r in nodes["ndx"]["reference"])


# ── round 23: only a feed that covers the extended hours gives a reading, labelled with that feed ─────────────
def _yahoo_day(day_close_ts, close=600.0, auction=600.56):
    """Yahoo's chart of a day (no key): regular-session bars and its last point, the 16:00 closing print."""
    from moneyflow.series import G5_STEP
    k0 = int((day_close_ts - 6.5 * 3600) // G5_STEP)
    return [(k * G5_STEP, close) for k in range(k0, int(day_close_ts // G5_STEP))] + [(day_close_ts, auction)]


def test_yahoos_closing_print_is_no_extended_reading():
    """Found in review: without a live Alpaca feed, Yahoo's 16:00 closing print was shown on every ETF row as
    a post-market reading labelled "IEX only", all evening and weekend. Yahoo's chart is the regular session:
    no reading from it. Alpaca's download names its feed: its post-market bars are one, labelled so."""
    from moneyflow.series import Instrument
    close_ts = ny_ts(2026, 12, 11, 16, 0)
    sat = ny_ts(2026, 12, 12, 12, 0)
    yahoo = Instrument("alpaca:QQQ", "alpaca", "QQQ", "us_regular")
    yahoo.seed("g5", _yahoo_day(close_ts), sat)                     # (the keyless path: no ext_feed)
    assert yahoo.price == 600.0 and yahoo.ext is None
    iex = Instrument("alpaca:QQQ", "alpaca", "QQQ", "us_regular")
    iex.seed("g5", _yahoo_day(close_ts) + [(close_ts + 900, 601.0)], sat, ext_feed="iex")
    assert iex.ext["price"] == 601.0 and iex.ext["session"] == "post" and iex.ext["feed"] == "iex"


def test_late_prints_count_prints_not_the_downloads_own_bars():
    """Found in review: the 1-minute grid's newest post-market bar (16:12:59) is older than the 5-minute one's
    (16:14:59): counted as a late print, and one more with every back-fill. A bar is no print; a live print
    reported after a newer one still is."""
    from moneyflow.series import G1_STEP, G5_STEP, Instrument
    close_ts = ny_ts(2026, 12, 7, 16, 0)
    inst = Instrument("alpaca:SPY", "alpaca", "SPY", "us_regular")
    last = ny_ts(2026, 12, 7, 16, 12)                               # the newest post-market trade
    reg5 = [(k * G5_STEP, 680.0) for k in range(int((close_ts - 3600) // G5_STEP), int(close_ts // G5_STEP))]
    reg1 = [(k * G1_STEP, 680.0) for k in range(int((close_ts - 3600) // G1_STEP), int(close_ts // G1_STEP))]
    now = ny_ts(2026, 12, 7, 18, 0)
    for _ in range(2):                                              # the start's download, then a back-fill's
        inst.seed("g5", reg5 + [(int(last // G5_STEP) * G5_STEP, 681.0)], now, ext_feed="iex")
        inst.seed("g1", reg1 + [(int(last // G1_STEP) * G1_STEP, 681.0)], now, ext_feed="iex")
    assert inst.ext["price"] == 681.0 and inst.ext["prints"] == 0 and inst.ext["late"] == 0
    p = ny_ts(2026, 12, 7, 16, 30)
    inst.on_price(681.5, p, p + 1)                                  # a live post-market print
    inst.on_price(681.2, p - 60, p + 2)                             # one reported after it
    assert inst.ext["price"] == 681.5 and inst.ext["prints"] == 1 and inst.ext["late"] == 1


def _keyless_engine(cfg, keys, now):
    """An engine at `now` whose Alpaca connectors have no key: the ETFs read as without one."""
    eng = filled_engine_at(cfg, keys, now)
    eng.make_connectors()
    for name in ("alpaca", "alpaca_rest"):
        eng.connectors[name].available = lambda: (False, "no ALPACA_KEY_ID / ALPACA_SECRET")
    return eng


def test_without_a_live_feed_the_etfs_say_why_there_is_no_extended_reading(cfg, keys):
    """hours_code.md §4: keyless mode has no extended or night reading, "and the UI should say so". With a live
    feed, no note: a reading comes with its next print. Not in the regular session either."""
    from moneyflow.server import one_tf
    sat = ny_ts(2026, 12, 12, 12, 0)
    eng = _keyless_engine(cfg, keys, sat)
    for i in eng.instruments.values():
        if i.source == "alpaca":
            i.ext = None
    t = one_tf(eng.snapshot(), "today")
    nodes = {n["id"]: n for n in t["nodes"]}
    ref = next(r for r in nodes["ndx"]["reference"] if r["symbol"] == "QQQ")
    assert ref["extended"] is None and "no live Alpaca feed" in ref["extended_note"]
    assert nodes["bonds"]["extended"] is None and "no live Alpaca feed" in nodes["bonds"]["extended_note"]
    keyed = filled_engine_at(cfg, keys, sat)
    keyed.make_connectors()                                         # (the keys: a live feed)
    for i in keyed.instruments.values():
        if i.source == "alpaca":
            i.ext = None
    t = one_tf(keyed.snapshot(), "today")
    nodes = {n["id"]: n for n in t["nodes"]}
    assert all(r.get("extended_note") is None for r in nodes["ndx"]["reference"])
    mon = ny_ts(2026, 12, 14, 11, 0)
    t = one_tf(_keyless_engine(cfg, keys, mon).snapshot(), "today")
    assert all(r.get("extended_note") is None for n in t["nodes"] for r in n.get("reference") or [])


def test_the_reading_names_the_feed_it_came_from(cfg, keys):
    """A download's bars on the SIP feed are labelled SIP though the stream is IEX's; a live print is the
    stream's (IEX here)."""
    from moneyflow.server import one_tf
    now = ny_ts(2026, 12, 7, 18, 0)
    eng = filled_engine_at(cfg, keys, now)
    qqq = eng.instruments["alpaca:QQQ"]
    qqq.price, qqq.ts = 500.0, ny_ts(2026, 12, 7, 16, 0)
    qqq.ext = None
    qqq._on_ext(500.5, now - 600, now, "bar", prints=0, feed="sip")
    ref = lambda: next(r for r in {n["id"]: n for n in one_tf(eng.snapshot(), "today")["nodes"]}["ndx"]["reference"]  # noqa: E731
                       if r["symbol"] == "QQQ")
    e = ref()["extended"]
    assert e["feed"] == "sip" and e["coverage"].startswith("SIP") and e["kind"] == "bar"
    eng._cache.clear()
    eng._snap_cache = None
    qqq.on_price(500.8, now - 60, now - 59)                          # a live post-market print: the stream's feed
    e = ref()["extended"]
    assert e["feed"] == "iex" and e["coverage"].startswith("IEX only") and e["price"] == 500.8
