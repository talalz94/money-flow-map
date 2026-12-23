"""The US view's net buying pressure against the tape: trades signed by the quote they met, the comparison over 5
minutes, an hour and a session, the command's run on a stub network, and the day files' nets at whichever size they were
measured with. Synthetic stocks and prices."""
import asyncio
import datetime as dt
import json
import random
import urllib.parse
from array import array

import pytest

from moneyflow import clock
from moneyflow.usmarket import bvc, store, tape

D = dt.date(2026, 12, 8)
NAN = float("nan")
T0 = bvc.bucket_start(D, bvc.REG_OPEN_K)


def iso(ts: float) -> str:
    return dt.datetime.fromtimestamp(ts, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def test_a_trade_is_signed_by_the_quote_it_met():
    at = lambda s: iso(T0 + 4 * 300 + s)                                    # (the session's fifth bucket)
    x = tape.Side()
    for s, b, a in ((0, 10.00, 10.02), (10, 10.02, 10.04), (12, 0, 10.10), (13, 10.20, 10.10)):      # (one side, crossed)
        x.quote({"t": at(s), "bp": b, "ap": a})
    assert len(x.mid) == 2
    trade = lambda s, p, n, **kw: x.trade({"t": at(s), "p": p, "s": n, **kw}, T0)
    trade(1, 10.02, 100)                                                    # at the ask: bought
    trade(2, 10.00, 50)                                                     # at the bid: sold
    assert x.net[4] == pytest.approx(1002 - 500) and x.signed[4] == pytest.approx(1502)
    trade(3, 10.01, 10)                                                     # at the midpoint: as the last change (up)
    assert x.net[4] == pytest.approx(502 + 100.1)
    trade(10.00003, 10.02, 100, x="V")                                      # the quote its own trade moved is not its
    assert x.net[4] == pytest.approx(602.1 + 1002)
    trade(10.0005, 10.02, 100, x="D")                                       # (off exchange: reported up to 1 ms later)
    assert x.net[4] == pytest.approx(602.1 + 2004)
    trade(10.0005, 10.02, 100, x="V")                                       # the bid has moved up to it: sold
    assert x.net[4] == pytest.approx(602.1 + 1002)
    before = (list(x.net), list(x.signed))
    trade(12, 11.00, 1000, c=["@", "O"])                                    # the opening cross met no quote
    trade(12, 9.00, 1000, u="canceled")
    trade(78 * 300, 10.04, 100)                                             # past the close
    assert (x.net, x.signed) == before and x.aside == pytest.approx(11000)
    y = tape.Side()                                                         # no quote yet: the last price change
    y.trade({"t": iso(T0), "p": 5.00, "s": 10}, T0)
    y.trade({"t": iso(T0 + 1), "p": 5.01, "s": 10}, T0)
    assert y.net[0] == pytest.approx(50.1) and y.signed[0] == pytest.approx(100.1) and sum(y.net[1:]) == 0


def test_the_comparison_reads_the_size_and_the_agreement():
    rng = random.Random(4)
    rows = [{"date": f"2026-12-{1 + i % 8:02d}", "symbol": f"T{i}", "rank": (3, 100, 300, 900)[i % 4], "buckets": [
        [1e6, 1e6 * x, 1e6 * (0.3 * x + rng.gauss(0, 0.1))] for x in (rng.uniform(-1, 1) for _ in range(78))]} for i in range(64)]
    got = {(c["who"], c["span"]): c for c in tape.compare(rows, draws=100)}
    five, day = got["one stock", "5 minutes"], got["one stock", "the session"]
    assert five["n"] == 64 * 78 and day["n"] == 64 and got["one stock", "an hour"]["n"] == 64 * 6
    right = 0.3 / bvc.NET_SIZE                                              # (the rows hold nets of size 1)
    assert five["size"] == pytest.approx(right, rel=0.05) and five["corr"] > 0.8 and day["size"] == pytest.approx(right, rel=0.15)
    lo, hi = five["size_95"]
    assert lo < five["size"] < hi and hi - lo < right / 4
    assert five["view"] == pytest.approx(0.577 * bvc.NET_SIZE, rel=0.03) and day["view"] < five["view"] / 7   # (independent)
    # (the difference: what the size leaves, and the tape's own noise)
    assert five["error"] == pytest.approx(((0.577 * (0.3 - bvc.NET_SIZE)) ** 2 + 0.01) ** 0.5, rel=0.05)
    assert five["error"] < five["tape"]
    assert got["the 60 largest", "the session"]["n"] == 16 and got["a session's stocks summed", "the session"]["n"] == 8
    text = "\n".join(tape.lines(rows))
    assert "64 stock-sessions of 8 sessions, $5.0B traded" in text and "61st to 150th" in text
    assert tape.compare([]) == []


class _Tape:
    """Alpaca's quotes and trades of a session: quoted 9.99 / 10.01 throughout; in each 5 minutes 6 trades at the ask
    and 4 at the bid (100 shares each), the second half of the session on a second page."""
    def __init__(self):
        self.urls = []

    def get(self, url, headers=None, timeout=None):
        self.urls.append(url)
        q = {k: v[0] for k, v in urllib.parse.parse_qs(url.split("?")[1]).items()}
        t0, sym, second = clock.parse_iso(q["start"]), q["symbols"], "page_token" in q
        if "/quotes" in url:
            j = {"quotes": {sym: [{"t": iso(t0 + 1), "bp": 9.99, "ap": 10.01}]}, "next_page_token": None}
        else:
            j = {"trades": {sym: [{"t": iso(t0 + 300 * k + 10 + i), "p": 10.01 if i < 6 else 9.99, "s": 100, "x": "V"}
                                  for k in (range(39, 78) if second else range(39)) for i in range(10)]},
                 "next_page_token": None if second else "more"}

        class R:
            status, headers = 200, {"X-RateLimit-Remaining": "150", "X-RateLimit-Reset": "0"}

            async def text(self):
                return json.dumps(j)

            async def __aenter__(self):
                return self

            async def __aexit__(self, *a):
                return False
        return R()


def day(base, d, n=200, net=0.1):
    """A session's file: n stocks, each trading $20,000 a bucket (the later ones less), its net `net` of it."""
    usd = [20000.0 - 50 * i for i in range(n)]
    on = lambda k: bvc.REG_OPEN_K <= k < bvc.REG_OPEN_K + 78
    cols = {"close": [array("f", [10.0 if on(k) else NAN] * n) for k in range(192)],
            "gross": [array("f", usd if on(k) else [0.0] * n) for k in range(192)],
            "net": [array("f", [net * u for u in usd] if on(k) else [0.0] * n) for k in range(192)]}
    return store.write_day(base, d, [f"T{i}" for i in range(n)], cols)


def test_the_command_samples_signs_and_adds_to_what_it_has(tmp_path, keys):
    base = store.us_dir(tmp_path)
    said = []
    assert asyncio.run(tape.run(keys, base, 3, session=_Tape(), say=said.append)) == [] and "no sessions" in said[0]
    for d in (dt.date(2026, 12, 7), D, dt.date(2026, 11, 27)):              # (the last one an early close: not used)
        day(base, d)

    async def fast(_s):
        return None
    net, budget = _Tape(), tape.Budget(per_min=60, sleep=fast)
    budget.wait_s = lambda: 0.0
    got = asyncio.run(tape.run(keys, base, 5, session=net, budget=budget, say=said.append))
    assert len(got) == 5 and {r["date"] for r in got} <= {"2026-12-07", "2026-12-08"}
    assert len(net.urls) == 5 * 3 and all("feed=sip" in u for u in net.urls)          # a page of quotes, two of trades
    assert sorted(r["rank"] // 50 for r in got)[0] == 0 and sum(r["rank"] >= 150 for r in got) >= 3   # (some of each size)
    for r in got:
        assert r["symbol"] == f"T{r['rank']}" and len(r["buckets"]) == 78
        for usd, view, signed in r["buckets"]:                              # (the view's net as one of size 1)
            assert usd == pytest.approx(20000 - 50 * r["rank"]) and view == pytest.approx(0.1 * usd / bvc.NET_SIZE, rel=1e-4)
            assert signed == pytest.approx(100 * (6 * 10.01 - 4 * 9.99))
    # a second run asks for others and keeps the first ones; 0 only compares
    again = asyncio.run(tape.run(keys, base, 2, session=net, budget=budget, say=said.append))
    assert again[:5] == got and len({(r["date"], r["symbol"]) for r in again}) == 7
    n = len(net.urls)
    assert asyncio.run(tape.run(keys, base, 0, session=net, budget=budget, say=said.append)) == again and len(net.urls) == n
    text = "\n".join(said) + (base / "tape.jsonl").read_text(encoding="utf-8")
    assert "7 stock-sessions of 2 sessions" in text and keys.get("ALPACA_KEY_ID") not in text and "9.99" not in text


def test_a_plan_goes_through_every_session(tmp_path):
    """Each session once before one comes again, however many there are; one whose file is damaged is left out."""
    base = store.us_dir(tmp_path)
    days = [dt.date(2026, 12, 1) + dt.timedelta(d) for d in (0, 1, 2, 3, 6, 7, 8)]
    for d in days:
        day(base, d)
    got = tape.plan(base, days, 35, set())                                  # (of 200 stocks, five a session and round)
    assert len(set(got)) == 35 and {d: sum(x[0] == d for x in got) for d in days} == {d: 5 for d in days}
    assert got == tape.plan(base, days, 35, set())
    p = store.day_path(base, days[2])
    p.write_bytes(p.read_bytes()[:-9])
    assert {d for d, _, _ in tape.plan(base, days, 60, set())} == set(days) - {days[2]}


def test_the_command_says_why_it_stopped(tmp_path, monkeypatch, capsys):
    from moneyflow.usmarket import __main__ as usmain
    from moneyflow.usmarket.sources import alpaca as A
    env = tmp_path / "keys.env"
    env.write_text("ALPACA_KEY_ID=TESTKEYID12345\nALPACA_SECRET=TESTSECRET67890\n", encoding="utf-8")
    cfg = tmp_path / "c.toml"
    cfg.write_text(f'[general]\ndata_dir = "{(tmp_path / "data").as_posix()}"\n[keys]\nenv_files = ["{env.as_posix()}"]\n', encoding="utf-8")
    asked = []

    async def run(keys, base, n):
        asked.append((base, n))
        if n == 5:
            raise A.classify(403, "forbidden")
        if n == 6:
            raise asyncio.TimeoutError()
        return []
    monkeypatch.setattr(tape, "run", run)
    assert usmain.main(["tape", "--config", str(cfg)]) == 0 and asked[-1] == (tmp_path / "data" / "cache" / "us", 24)
    assert usmain.main(["tape", "--config", str(cfg), "--stocks", "5"]) == 1
    assert usmain.main(["tape", "--config", str(cfg), "--stocks", "6"]) == 1
    out = capsys.readouterr()
    assert "Alpaca refused the keys" in out.err and "TimeoutError" in out.err and "TESTKEYID" not in out.err + out.out


def test_a_day_files_nets_are_read_at_todays_size(tmp_path, monkeypatch):
    base = store.us_dir(tmp_path)
    monkeypatch.setattr(bvc, "NET_SIZE", 0.5)
    p = day(base, D, n=3, net=0.4)
    assert store.read_head(p)["net_size"] == 0.5 and store.read_day(p)[1]["net"][70][0] == pytest.approx(8000)
    monkeypatch.setattr(bvc, "NET_SIZE", 0.25)
    assert store.read_day(p)[1]["net"][70][0] == pytest.approx(4000)        # (measured at 0.5: half of it now)
    assert store.read_day(p)[1]["gross"][70][0] == pytest.approx(20000)
    # a file from before the size was there: its nets have size 1
    head, cols = store.read_day(p)
    q = store.write_table(tmp_path / "old.bin", head["symbols"], {**cols, "net": [array("f", [100.0] * 3)] * 192}, date="x")
    assert "net_size" not in store.read_head(q) and store.read_day(q)[1]["net"][70][1] == pytest.approx(25)
