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
