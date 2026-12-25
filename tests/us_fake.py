"""A synthetic US market for the US view's tests (no provider data, no GICS assignments: made-up symbols, codes and
names). A fake HTTP session answering the module's requests: Nasdaq Trader's directory, Wikipedia's MediaWiki API
(the S&P lists and a GICS code tree with synthetic codes) and Alpaca's bars (1Day, SIP 5Min, IEX 1Min), every
price and volume a deterministic function of the symbol and the time."""
from __future__ import annotations

import json
import math
import urllib.parse

from moneyflow import clock
from moneyflow.usmarket import bvc

SYMBOLS = [f"S{i:03d}" for i in range(40)]
ETF_SYMBOLS = ["XLK", "XLF", "XLV", "XLE", "XLP", "XLI", "XLY", "XLU", "XLC", "XLB", "XLRE", "SMH", "KRE", "XBI", "IGV",
               "XOP", "XRT", "GDX"]                     # (the sector funds: their own synthetic prices)
SECTORS = [f"{c:02d}" for c in (10, 15, 20, 25, 30, 35, 40, 45, 50, 55, 60)]
# each synthetic sector's stocks' Finnhub industry: one the sectors' crosswalk (sectors.py) puts in that sector
FH_INDUSTRY = {"10": "Energy", "15": "Chemicals", "20": "Machinery", "25": "Retail", "30": "Food Products",
               "35": "Pharmaceuticals", "40": "Banking", "45": "Semiconductors", "50": "Media", "55": "Utilities",
               "60": "Real Estate"}
FUNDS = {"xle": "10", "xlb": "15", "xli": "20", "xly": "25", "xlp": "30", "xlv": "35", "xlf": "40", "xlk": "45",
         "xlc": "50", "xlu": "55", "xlre": "60"}


def xlsx(rows: list[list[str]]) -> bytes:
    """A minimal spreadsheet (shared strings and one sheet), as the SPDR funds' holdings files are."""
    import io
    import zipfile
    from xml.sax.saxutils import escape
    strings, ix = [], {}
    for r in rows:
        for v in r:
            if v not in ix:
                ix[v] = len(strings)
                strings.append(v)
    ss = ('<?xml version="1.0" encoding="UTF-8"?><sst xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
          + "".join(f"<si><t>{escape(s)}</t></si>" for s in strings) + "</sst>")
    sheet = ('<?xml version="1.0" encoding="UTF-8"?><worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
             "<sheetData>" + "".join("<row>" + "".join(f'<c t="s"><v>{ix[v]}</v></c>' for v in r) + "</row>" for r in rows)
             + "</sheetData></worksheet>")
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("xl/sharedStrings.xml", ss)
        z.writestr("xl/worksheets/sheet1.xml", sheet)
    return buf.getvalue()


def code_tree() -> dict[str, str]:
    tree = {}
    for sec in SECTORS:
        tree[sec] = f"Sector {sec}"
        ig = sec + "10"
        tree[ig] = f"Group {ig}"
        ind = ig + "10"
        tree[ind] = f"Industry {ind}"
        for sub in range(10):
            tree[ind + f"{10 + sub:02d}"] = f"Sub {ind}{10 + sub:02d}"
    return tree


def stock_code(i: int) -> str:
    sec = SECTORS[i % 11]
    return f"{sec}1010{10 + (i // 11) % 10:02d}"


def _table(head: list[str], rows: list[list[str]]) -> str:
    h = "".join(f"<th>{c}</th>" for c in head)
    body = "".join("<tr>" + "".join(f"<td>{c}</td>" for c in r) + "</tr>" for r in rows)
    return f"<table class='wikitable'><tr>{h}</tr>{body}</table>"


def wiki_html(key: str) -> str:
    tree = code_tree()
    if key == "gics":
        rows = []
        for c8 in sorted(c for c in tree if len(c) == 8):
            rows.append([c8[:2], tree[c8[:2]], c8[:4], tree[c8[:4]], c8[:6], tree[c8[:6]], c8, tree[c8]])
        return _table(["Sector", "Sector", "Industry Group", "Industry Group", "Industry", "Industry", "Sub-Industry",
                       "Sub-Industry"], rows)
    idx = {"sp500": range(0, 20), "sp400": range(20, 30), "sp600": range(30, 36)}[key]
    rows = [[SYMBOLS[i], f"Synthetic {SYMBOLS[i]} Inc.", tree[stock_code(i)[:2]], tree[stock_code(i)]] for i in idx]
    return _table(["Symbol", "Security", "GICS Sector", "GICS Sub-Industry"], rows)


def _ix(sym: str) -> int:
    return SYMBOLS.index(sym) if sym in SYMBOLS else (40 + ETF_SYMBOLS.index(sym) if sym in ETF_SYMBOLS else 7)


def price(sym: str, t: float) -> float:
    i = _ix(sym)
    m = t / 300.0
    return 50.0 + i + 2.0 * math.sin(m / 37.0 + i) + 0.4 * math.sin(m / 3.1 + 2 * i)


def iex_share(sym: str) -> float:
    """Each synthetic stock's share of its dollars on IEX: 3.6% to 7.4%; a sector fund's: 4% to 12.5% (as the real ones')."""
    if sym in ETF_SYMBOLS:
        return 0.04 + 0.005 * ETF_SYMBOLS.index(sym)
    return 0.036 + 0.002 * (_ix(sym) % 20)


def dollars(sym: str, t: float, step: float) -> float:
    i = _ix(sym)
    return (1.0 + i / 10.0) * 2e5 * (step / 300.0)


class _Resp:
    def __init__(self, status, payload, headers=None):
        self.status = status
        self._text = payload if isinstance(payload, str) else json.dumps(payload)
        self.headers = headers or {"X-RateLimit-Limit": "200", "X-RateLimit-Remaining": "190", "X-RateLimit-Reset": "0"}

    async def text(self):
        return self._text

    async def json(self, content_type=None):
        return json.loads(self._text)

    def raise_for_status(self):
        if self.status >= 400:
            raise OSError(f"HTTP {self.status}")

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False


class _BinResp(_Resp):
    def __init__(self, status, data: bytes):
        super().__init__(status, "")
        self._data = data

    async def read(self):
        return self._data


def trades_of(sym: str, t0: float, t1: float) -> list[dict]:
    """A fund's single trades from t0 to t1 (both counted, as Alpaca does), one every 75 s of the regular session: a price that wobbles
    by a few cents, some twice the same, odd lots; now and then a late print far off the market (never to be counted)."""
    out, n = [], math.ceil(t0 / 75.0)
    while n * 75.0 <= t1:
        t, h = n * 75.0, (n * 7919 + 104729 * _ix(sym)) % 1009
        if clock.us_equity_session(t) == "regular":
            late = h % 31 == 0
            out.append({"t": clock.iso(t), "x": "V" if h % 11 == 0 else "D", "p": round(price(sym, t) * (1.2 if late else 1.0) + (h % 5) / 100.0, 2),
                        "s": 10 + h, "c": ["@", "Z"] if late else ["@", "I"] if h < 90 else ["@"], "i": n, "z": "B"})
        n += 1
    return out


def trades_at_night(sym: str) -> bool:
    """Two stocks in three print in the night session."""
    return sym in SYMBOLS and _ix(sym) % 3 != 0


class FakeSession:
    """Answers the module's GETs. `now()`: the synthetic clock (the SIP embargo and IEX's newest minute). `splits`:
    [(symbol, ex date, ratio)]: from its ex-date's 04:00 New York a stock trades on the new scale (its price over the
    ratio), its bars before then come split-adjusted once it has passed (as Alpaca's), Finnhub's share count is the
    new one, and the corporate actions list it."""
    def __init__(self, now):
        self.now = now
        self.calls: list[str] = []
        self.splits: list[tuple] = []
        self.iex_day, self.iex_from = 1.0, 0.0  # IEX's share from `iex_from` on, times this
        self.cross: dict[tuple, float] = {}     # {(symbol, date): its official close over its 16:00 price}
        self.wiki_status = 200                  # (403: Wikipedia refusing, as it does without a contact)
        self.night = False                      # its SIP bars hold the night session (21:00-04:00) too
        self.bar_queries: list[dict] = []       # the bars asked for: each request's parameters
        self.trade_queries: list[dict] = []     # ...and the single trades
        self.trade_page, self.trades_status = 400, 200

    def get(self, url, params=None, headers=None, timeout=None):
        if params:
            url = url + ("&" if "?" in url else "?") + urllib.parse.urlencode(params)
        self.calls.append(url)
        if "nasdaqtrader" in url:
            if url.endswith("nasdaqlisted.txt"):
                rows = "".join(f"{s}|Synthetic {s} Inc. - Common Stock|Q|N|N|100|N|N\n" for s in SYMBOLS)
                return _Resp(200, "Symbol|Security Name|Market Category|Test Issue|Financial Status|Round Lot Size|ETF|NextShares\n"
                             + rows + "File Creation Time: x|||||||\n")
            return _Resp(200, "ACT Symbol|Security Name|Exchange|CQS Symbol|ETF|Round Lot Size|Test Issue|NASDAQ Symbol\n"
                         "File Creation Time: x|||||||\n")
        q = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(url).query))
        if "ssga.com" in url:                   # the SPDR sector funds' holdings: the S&P 500's (S000-S019) by sector
            fund = url.rsplit("-", 1)[1].split(".")[0]
            code = FUNDS.get(fund)
            if code is None:
                return _Resp(404, "{}")
            rows = [["Fund Name:", f"Synthetic {fund.upper()}"], ["Holdings:", "As of 07-Dec-2026"], [],
                    ["Name", "Ticker", "Identifier", "Weight"]]
            rows += [[f"Synthetic {SYMBOLS[i]} Inc.", SYMBOLS[i], "x", "1.0"] for i in range(20) if stock_code(i)[:2] == code]
            return _BinResp(200, xlsx(rows))
        if "wikipedia.org" in url and self.wiki_status != 200:
            return _Resp(self.wiki_status, '{"error":"refused"}')
        if "wikipedia.org" in url:
            if q.get("action") == "query":
                return _Resp(200, {"query": {"pages": [{"title": t, "revisions": [{"revid": 1}]} for t in
                                                       ("List of S&P 500 companies", "List of S&P 400 companies",
                                                        "List of S&P 600 companies", "Global Industry Classification Standard")]}})
            key = {"List of S&P 500 companies": "sp500", "List of S&P 400 companies": "sp400",
                   "List of S&P 600 companies": "sp600", "Global Industry Classification Standard": "gics"}[q["page"]]
            return _Resp(200, {"parse": {"text": wiki_html(key), "revid": 1}})
        if "/v2/stocks/bars" in url:
            return self._bars(q)
        if "/v2/stocks/trades" in url:
            return self._trades(q)
        if "finnhub.io" in url:
            return self._finnhub(urllib.parse.urlsplit(url).path, q, headers or {})
        if "sec.gov" in url:
            return self._sec(url, headers or {})
        if "/v1/corporate-actions" in url:
            return self._corporate(q)
        return _Resp(404, "{}")

    def _scale(self, sym: str, t: float, adjusted: bool) -> float:
        """What `sym`'s price at t is divided by: each split from its ex-date's 04:00 on, or before it in a
        split-adjusted answer asked after it."""
        from moneyflow.usmarket import bvc
        f = 1.0
        for s, ex, r in self.splits:
            if s == sym:
                e0 = bvc.day_start(ex)
                if t >= e0 or (adjusted and self.now() >= e0):
                    f *= r
        return f

    def _corporate(self, q):
        lo, hi = q.get("start", "0000-00-00"), q.get("end", "9999-99-99")
        fw, rv = [], []
        for s, ex, r in self.splits:
            if lo <= ex.isoformat() <= hi:
                row = {"symbol": s, "ex_date": ex.isoformat(), "old_rate": 1 if r >= 1 else round(1 / r),
                       "new_rate": r if r >= 1 else 1}
                (fw if r >= 1 else rv).append(row)
        return _Resp(200, {"corporate_actions": {**({"forward_splits": fw} if fw else {}),
                                                 **({"reverse_splits": rv} if rv else {})}, "next_page_token": None})

    SEC_SIC = {36: 2834, 37: 3674, 38: 6798, 39: 4911}

    def _sec(self, url, headers):
        """SEC's ticker list (S036-S039 only) and their filings' SIC codes; a request without a User-Agent: 403."""
        self.sec_agents = getattr(self, "sec_agents", []) + [headers.get("User-Agent")]
        if not headers.get("User-Agent"):
            return _Resp(403, "{}")
        if url.endswith("company_tickers.json"):
            return _Resp(200, {str(k): {"cik_str": 1000000 + i, "ticker": f"S{i:03d}", "title": f"Synthetic S{i:03d}"}
                               for k, i in enumerate(range(36, 40))})
        cik = int(url.rsplit("CIK", 1)[1].split(".")[0])
        return _Resp(200, {"cik": cik, "sic": str(self.SEC_SIC.get(cik - 1000000, ""))})

    def _finnhub(self, path, q, headers):
        """Peers by synthetic industry (the same i % 11, and one symbol outside the universe); profiles in USD; S039
        an ADR (its home listing in TWD, foreign peers); S037 and S038 two classes of one company."""
        if not headers.get("X-Finnhub-Token"):
            return _Resp(401, '{"error":"no token"}')
        sym = q.get("symbol", "")
        i = SYMBOLS.index(sym) if sym in SYMBOLS else None
        if path.endswith("/stock/peers"):
            if i is None:
                return _Resp(200, [])
            if i == 39:
                return _Resp(200, ["9039.TW", "2330.TW", "2454.TW"])
            return _Resp(200, [s for j, s in enumerate(SYMBOLS) if j % 11 == i % 11] + ["ZZZZ"])
        if path.endswith("/stock/profile2"):
            if i is None:
                return _Resp(200, {})
            if i == 39:
                return _Resp(200, {"ticker": "9039.TW", "name": "Synthetic Foundry", "currency": "TWD",
                                   "shareOutstanding": 25000.0, "finnhubIndustry": FH_INDUSTRY[SECTORS[i % 11]]})
            name = "Synthetic Twin Corp" if i in (37, 38) else f"Synthetic {sym} Inc."
            shares = (500.0 if i in (37, 38) else 100.0 + i) * self._scale(sym, self.now(), False)
            return _Resp(200, {"ticker": sym, "name": name, "currency": "USD", "shareOutstanding": shares,
                               "finnhubIndustry": FH_INDUSTRY[SECTORS[i % 11]]})
        return _Resp(404, "{}")

    def _trades(self, q):
        """SIP's single trades (trades_of), `trade_page` an answer; `trades_status` other than 200: refused."""
        self.trade_queries.append(q)
        if self.trades_status != 200:
            return _Resp(self.trades_status, '{"message":"no"}')
        t0, t1, at = clock.parse_iso(q["start"]), clock.parse_iso(q["end"]), int(q.get("page_token") or 0)
        if t1 > self.now() - 15 * 60:
            return _Resp(403, '{"message":"subscription does not permit querying recent SIP data"}')
        every = [(s, x) for s in sorted(q["symbols"].split(",")) for x in trades_of(s, t0, t1)]
        out = {}
        for s, x in every[at:at + self.trade_page]:
            out.setdefault(s, []).append(x)
        nxt = at + self.trade_page
        return _Resp(200, {"trades": out, "next_page_token": str(nxt) if nxt < len(every) else None})

    def _bars(self, q):
        self.bar_queries.append(q)
        syms = q["symbols"].split(",")
        tf, feed = q["timeframe"], q["feed"]
        start = clock.parse_iso(q["start"])
        explicit = bool(q.get("end"))
        end = clock.parse_iso(q["end"]) if explicit else self.now() - (15 * 60 if feed == "sip" else 0)
        if feed == "sip" and end > self.now() - 15 * 60:
            return _Resp(403, '{"message":"subscription does not permit querying recent SIP data"}')
        step = {"1Day": 86400, "5Min": 300, "1Min": 60}[tf]
        adj = q.get("adjustment") == "split"
        px = lambda s_, t_: price(s_, t_) / self._scale(s_, t_, adj)     # noqa: E731
        out = {}
        for s in syms:
            if s not in SYMBOLS and s not in ETF_SYMBOLS:
                continue
            bars = []
            t = (int(start // step) + (0 if start % step == 0 else 1)) * step if tf != "1Day" else start
            last = end if explicit else end - step          # (bars by their start; no end: closed bars only)
            while t <= last + 1e-6:
                if tf == "1Day":
                    d = clock.at(t, clock.NY).date()
                    if clock.is_us_trading_day(d):          # (closed at its 16:00 price, times `cross`)
                        c = px(s, bvc.bucket_start(d, bvc.regular_close_k(d))) * self.cross.get((s, d.isoformat()), 1.0)
                        bars.append({"t": clock.iso(t), "o": px(s, t), "h": px(s, t) * 1.01, "l": px(s, t) * 0.99,
                                     "c": c, "v": 1e6, "vw": px(s, t), "n": 1000})
                    t += 86400
                    continue
                sess = clock.us_equity_session(t)
                ok = (sess == "regular" or (sess in ("pre", "post") and (feed == "sip" or 8 <= clock.at(t, clock.NY).hour < 17))
                      or (self.night and sess == "overnight" and feed == "sip" and trades_at_night(s)))
                if ok:
                    p0, p1 = px(s, t), px(s, t + step)
                    dv = dollars(s, t, step) * (1.0 if sess == "regular" else 0.1) * (
                        iex_share(s) * (self.iex_day if t >= self.iex_from else 1.0) if feed == "iex" else 1.0)
                    bars.append({"t": clock.iso(t), "o": p0, "h": max(p0, p1) * 1.001, "l": min(p0, p1) * 0.999,
                                 "c": p1, "v": dv / ((p0 + p1) / 2), "vw": (p0 + p1) / 2, "n": 10})
                t += step
            if bars:
                out[s] = bars
        return _Resp(200, {"bars": out, "next_page_token": None})
