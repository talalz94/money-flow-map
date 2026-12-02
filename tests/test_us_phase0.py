"""The US view, Phase 0: its settings (off by default), the symbol directory's parsing, its own Alpaca client's
errors (an embargo 403 is never a refusal of the keys), and the read-only probe on a stub network. Synthetic
symbols only: no provider data in the repo."""
import asyncio
import json

import pytest

from conftest import ny_ts
from moneyflow import clock, config as cfgmod
from moneyflow.usmarket import config as uscfg, enabled, probe, universe
from moneyflow.usmarket.sources import alpaca as A

NASDAQ = ("Symbol|Security Name|Market Category|Test Issue|Financial Status|Round Lot Size|ETF|NextShares\n"
          "TSTA|Test Alpha Inc. - Common Stock|Q|N|N|100|N|N\n"
          "TSTW|Test Alpha Inc. - Warrant|Q|N|N|100|N|N\n"
          "TSTR|Test Alpha Inc. - Rights|Q|N|N|100|N|N\n"
          "ZZZT|Test Issue Corp - Common Stock|Q|Y|N|100|N|N\n"
          "TETF|Test Sector ETF Trust|G|N|N|100|Y|N\n"
          "File Creation Time: 1202202612:00|||||||\n")
OTHER = ("ACT Symbol|Security Name|Exchange|CQS Symbol|ETF|Round Lot Size|Test Issue|NASDAQ Symbol\n"
         "TSB.B|Test Beta Holdings Class B Common Stock|N|TSB.B|N|100|N|TSB.B\n"
         "TSP$A|Test Beta Holdings 6% Series A|N|TSPpA|N|100|N|TSP-A\n"
         "TSR|Test Gamma plc American Depositary Shares|N|TSR|N|100|N|TSR\n"
         "TSN|Test Delta Corp 5.25% Notes due 2030|N|TSN|N|100|N|TSN\n"
         "TSU|Test Epsilon Units, each consisting of one share and one warrant|A|TSU|N|100|N|TSU\n"
         "TSD|Test Zeta Depositary Shares each representing 1/1000th of a Preferred share|N|TSD|N|100|N|TSD\n"
         "File Creation Time: 1202202612:00|||||||\n")


def test_off_by_default_and_its_settings_are_checked(tmp_path):
    cfg = cfgmod.load(paths=[], overrides={"general": {"data_dir": str(tmp_path)}})
    assert enabled(cfg) is False and uscfg.settings(cfg)["universe_size"] == 1500
    for bad in ({"universe_size": 100}, {"alpaca_max_per_min": 150}, {"activate": "sometimes"},
                {"classification": ["astrology"]}, {"history_sessions": 5}):
        with pytest.raises(cfgmod.ConfigError, match="us_market"):
            cfgmod.load(paths=[], overrides={"general": {"data_dir": str(tmp_path)}, "us_market": bad})


def test_the_directory_keeps_common_stocks_and_adrs():
    got = {c["symbol"]: c for c in universe.parse(NASDAQ, OTHER)}
    assert sorted(got) == ["TSB.B", "TSR", "TSTA"]               # a class share and an ADR kept
    assert got["TSB.B"]["exchange"] == "NYSE" and got["TSTA"]["exchange"] == "Nasdaq"
    assert universe.parse("", "") == []


def test_the_clients_errors_an_embargo_is_not_a_refusal():
    e = A.classify(403, '{"message":"subscription does not permit querying recent SIP data"}')
    assert isinstance(e, A.SipEmbargo) and not isinstance(e, A.AuthRefused)
    assert isinstance(A.classify(403, '{"message":"forbidden"}'), A.AuthRefused)
    assert isinstance(A.classify(401, ""), A.AuthRefused)
    rl = A.classify(429, "", "12")
    assert isinstance(rl, A.RateLimited) and rl.retry_after == 12.0
    assert isinstance(A.classify(400, "invalid symbol"), A.BadRequest)
    assert isinstance(A.classify(414, ""), A.UrlTooLong) and isinstance(A.classify(431, ""), A.UrlTooLong)


def test_keys_go_in_headers_never_in_the_url(keys):
    u = A.url_for("/v2/stocks/bars", {"symbols": "AAA,BBB", "feed": "sip", "start": "2026-12-01T15:00:00Z"})
    assert "symbols=AAA,BBB" in u and keys.get("ALPACA_KEY_ID") not in u and keys.get("ALPACA_SECRET") not in u
    h = A.headers(keys)
    assert h["APCA-API-KEY-ID"] == keys.get("ALPACA_KEY_ID") and h["APCA-API-SECRET-KEY"] == keys.get("ALPACA_SECRET")


def test_the_probes_windows():
    assert probe.last_regular_close(ny_ts(2026, 12, 2, 16, 20)) == ny_ts(2026, 12, 1, 16, 0)   # (not yet out of the embargo)
    assert probe.last_regular_close(ny_ts(2026, 12, 2, 16, 30)) == ny_ts(2026, 12, 2, 16, 0)
    assert probe.last_regular_close(ny_ts(2026, 11, 28, 12, 0)) == ny_ts(2026, 11, 27, 13, 0)  # an early close
    assert probe.last_night(ny_ts(2026, 12, 2, 12, 0)) is None                                   # before the launch
    assert probe.last_night(ny_ts(2026, 12, 7, 9, 0)) == (ny_ts(2026, 12, 6, 21, 0), ny_ts(2026, 12, 7, 4, 0))
    assert probe.last_night(ny_ts(2026, 12, 12, 12, 0)) == (ny_ts(2026, 12, 10, 21, 0), ny_ts(2026, 12, 11, 4, 0))


class _Resp:
    def __init__(self, status, text, headers=None):
        self.status, self._text, self.headers = status, text, headers or {}

    async def text(self):
        return self._text

    def raise_for_status(self):
        if self.status >= 400:
            raise OSError(f"HTTP {self.status}")

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False


class _StubSession:
    """The network as the probe sees it: a directory of 900 synthetic stocks and an Alpaca Basic plan."""
    def __init__(self, now):
        self.now, self.urls = now, []

    def get(self, url, headers=None, timeout=None):
        self.urls.append(url)
        if "nasdaqtrader" in url:
            if url.endswith("nasdaqlisted.txt"):
                rows = "".join(f"T{i:04d}|Test {i} Inc. - Common Stock|Q|N|N|100|N|N\n" for i in range(900))
                return _Resp(200, NASDAQ.split("\n")[0] + "\n" + rows + "File Creation Time: x|||||||\n")
            return _Resp(200, OTHER)
        if "feed=sip" in url and "timeframe=5Min" in url and "end=" in url:
            end = clock.parse_iso(url.split("end=")[1].split("&")[0])
            if end > self.now - 15 * 60:
                return _Resp(403, '{"message":"subscription does not permit querying recent SIP data"}')
        if "most-actives" in url:
            return _Resp(403, '{"message":"forbidden"}')
        rl = {"X-RateLimit-Limit": "200", "X-RateLimit-Remaining": "198", "X-RateLimit-Reset": "1796240000"}
        if "timeframe=1Min" in url and "feed=sip" in url:
            bars = [{"t": "2026-12-01T21:00:00Z", "v": 9000, "c": 1.0}, {"t": "2026-12-01T20:59:00Z", "v": 100, "c": 1.0}]
            return _Resp(200, json.dumps({"bars": {"SPY": bars, "AAPL": bars}, "next_page_token": None}), rl)
        return _Resp(200, json.dumps({"bars": {}, "next_page_token": None}), rl)


def test_the_probe_reads_the_plan_and_saves_it_without_a_key(keys, tmp_path):
    now = ny_ts(2026, 12, 2, 12, 0)
    sess, said = _StubSession(now), []
    res = asyncio.run(probe.run({}, keys, now=now, session=sess, out_dir=tmp_path, say=said.append))
    ck = res["checks"]
    assert ck["directory"]["candidates"] == 902 and ck["chunk_760"]["ok"] and ck["chunk_760"]["symbols"] == 760
    assert ck["chunk_760"]["ratelimit"]["x-ratelimit-limit"] == "200" and ck["chunk_760"]["url_length"] > 760 * 5
    assert ck["sip_end_14min"]["error"] == "SipEmbargo" and ck["sip_end_16min"]["ok"] and ck["embargo_text_seen"]
    assert ck["most_actives"]["error"] == "AuthRefused"                   # (reported: not on this plan)
    assert ck["closing_auction"]["by_symbol"]["SPY"]["max_volume_minute"] == "16:00"
    assert ck["night"]["checked"] is False and "2026-12-07" in ck["night"]["why"]
    assert res["requests"] == 7 and json.loads((tmp_path / "capabilities.json").read_text())["schema"] == probe.SCHEMA
    text = "\n".join(said) + json.dumps(res) + "\n".join(sess.urls)
    assert keys.get("ALPACA_KEY_ID") not in text and keys.get("ALPACA_SECRET") not in text
