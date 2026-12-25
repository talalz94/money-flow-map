"""Sector ETF activity: 18 sector and industry funds, read as the stocks are (dollars traded, net buying pressure
by BVC on 5-minute buckets, return, rvol, flow z), shown beside the groups as "Sector ETF activity (trading, not
fund flow)": an ETF's trading is not its creations and redemptions. Never added into the stock groups; leveraged
and inverse funds left out everywhere.

Their bars come in the stocks' own requests (18 more symbols: rarely another page), into a book of their own and
their own day files (data/cache/us/etf/days/); their history, 1-2 requests a session, after the stocks'. A flat
tree: each fund a group of its own (so the history tables' same-clock baselines apply unchanged)."""
from __future__ import annotations

import datetime as dt
import math
from pathlib import Path

from .. import stats
from . import book as B, bvc, reads, sessions, signed, store, tables, tree as T

ETFS = {"XLK": "Technology", "XLF": "Financials", "XLV": "Health Care", "XLE": "Energy",
        "XLP": "Consumer Staples", "XLI": "Industrials", "XLY": "Consumer Discretionary", "XLU": "Utilities",
        "XLC": "Communication Services", "XLB": "Materials", "XLRE": "Real Estate", "SMH": "Semiconductors",
        "KRE": "Regional Banks", "XBI": "Biotech", "IGV": "Software", "XOP": "Oil & Gas Exploration",
        "XRT": "Retail", "GDX": "Gold Miners"}
TITLE = "Sector ETF activity (trading, not fund flow)"
IEX_SHARE = 0.08                        # IEX's part of the funds' dollars in the regular session (7.9%; 6.7 to 9.3% by the
                                        # day, 4 to 13% by fund: 29 sessions), where a fund's own is not known yet
IEX_KAPPA = 2e7                         # ...and what its own share is drawn to it by, in dollars
SIGMA_DAILY = 0.012                     # a fund's typical day before its own history is in
NAN = float("nan")


class EtfLayer:
    def __init__(self, base: Path, by_trades: bool = False):
        self.by_trades = by_trades              # their net from their own trades (signed.py), where those are in
        self.symbols = list(ETFS)
        self.sym_index = {s: i for i, s in enumerate(self.symbols)}
        codes = [f"e{i:x}" if i < 16 else f"f{i - 16:x}" for i in range(len(self.symbols))]
        self.tree = T.Tree({T.group_id("sector", c): s for c, s in zip(codes, self.symbols)}, codes)
        self.group_of = [self.tree.anc[i][1] for i in range(len(self.symbols))]   # each fund's own group
        self.base = Path(base) / "etf"
        (self.base / "days").mkdir(parents=True, exist_ok=True)
        n = len(self.symbols)
        self.book: B.TodayBook | None = None
        self.tables: tables.Tables | None = None
        self.prev_close = [NAN] * n
        self.anchor_date: dt.date | None = None
        self.weights = [1.0] * n
        self.s5 = [SIGMA_DAILY / math.sqrt(78)] * n
        self.u = bvc.generic_u()
        self.iex_a, self.iex_b = [0.0] * n, [0.0] * n       # matched IEX dollars, and SIP's: a fund's IEX share
        self.tail: dict[tuple[int, int], dict] = {}
        self._past: tuple | None = None
        self._sig = None                        # (today, the day files' dates and times): rebuilt when it changes
        self._signed: dict[dt.date, signed.Day] = {}    # each session's nets by the funds' own trades (signed.py)

    # ── the book ─────────────────────────────────────────────────────────────────────────────────
    def ensure_book(self, td: dt.date) -> None:
        if self.book is not None and self.book.date == td:
            return
        bk = B.TodayBook(td, self.tree, len(self.symbols))
        p = store.day_path(self.base, td)
        if p.exists():
            try:
                head, cols = store.read_day(p)
                _load(bk, head, cols, self.sym_index)
            except store.Corrupt:
                pass
        self.book, self.tail = bk, {}

    def iex_share(self, i: int) -> float:
        """A fund's IEX share: its matched dollars (the priors' sessions, then the live lane's own buckets)."""
        return (self.iex_a[i] + IEX_KAPPA * IEX_SHARE) / (self.iex_b[i] + IEX_KAPPA)

    def apply_sip(self, bars: dict, k_lo: int, k_hi: int, held=lambda k: False) -> None:
        """SIP's bars into the funds' book, their IEX shares learning from them first (`held(k)`: the live lane held
        bucket k whole)."""
        from .. import clock
        from .service import fill_sip
        if self.book is None:
            return
        mine = {s: b for s, b in bars.items() if s in self.sym_index}
        for s, bs in mine.items():
            i = self.sym_index[s]
            for b in bs:
                k = bvc.bucket_of(clock.parse_iso(b["t"]), self.book.date)
                iex = sum(v[2] for v in self.tail.get((i, k), {}).values())
                if iex > 0 and k > bvc.REG_OPEN_K and held(k):
                    self.iex_a[i] += iex
                    self.iex_b[i] += b["v"] * b["vw"]
        fill_sip(self.book, mine, k_lo, k_hi, self.sym_index, self.symbols, self.s5, self.u, set())
        self.tail = {key: v for key, v in self.tail.items() if key[1] >= k_hi}

    def apply_live(self, bars: dict, m0: int, last_min: int) -> None:
        """IEX 1-minute bars up to the minute `last_min` (`m0`: the day's first): each bucket's IEX dollars over the
        fund's IEX share (an estimate, replaced by SIP), all of them again each round: its share is learned meanwhile."""
        from .. import clock
        if self.book is None:
            return
        for sym, bs in bars.items():
            i = self.sym_index.get(sym)
            if i is None:
                continue
            for b in bs:
                m = int(clock.parse_iso(b["t"]) // 60)
                k = (m - m0) // 5
                if bvc.REG_OPEN_K <= k < self.book.auction_k:       # (the regular session's: service._live_at)
                    self.tail.setdefault((i, k), {})[m] = [b["o"], b["c"], b["v"] * b["vw"]]
        self._estimate(self.book, self.tail, m0, (last_min + 1) * 60.0)

    def ahead(self, minutes: dict, m0: int, edge: int, until: float) -> B.TodayBook:
        """The book as far as the moment `until`: the stream's minutes (tap.Tap.newer: from the minute `edge` on, the first
        one the minute lane has not got) laid over a copy. The book itself holds the lanes' alone."""
        k0 = max(bvc.REG_OPEN_K, (edge - m0) // 5)
        got = {key: dict(v) for key, v in self.tail.items() if key[1] >= k0}
        for (i, m), x in minutes.items():
            if k0 <= (k := (m - m0) // 5) < self.book.auction_k:
                got.setdefault((i, k), {})[m] = x
        bk = self.book.over(k0, self.book.auction_k)
        self._estimate(bk, got, m0, until)
        return bk

    def _estimate(self, bk: B.TodayBook, minutes: dict, m0: int, until: float) -> None:
        """The buckets not confirmed yet from their minutes ({(fund, bucket): {minute: (open, close, IEX dollars)}}), the one
        in progress with its sigma as far as it goes (`until`; a minute's at least: a cent is much in a second)."""
        from .service import _sigma5_of
        for (i, k), got in minutes.items():
            mins = sorted(got.items())
            o, c = mins[0][1][0], mins[-1][1][1]
            part = min(1.0, max(0.2, (until / 60.0 - m0) / 5.0 - k))
            bk.apply(i, k, o, c, sum(v[2] for _, v in mins) / self.iex_share(i), "live",
                     _sigma5_of(self.s5, self.u, i, k, c, bk.date, part))

    def write_day(self, bk: B.TodayBook | None = None) -> None:
        bk = bk or self.book
        if bk is None:
            return
        from .service import _day_cols
        store.write_day(self.base, bk.date, self.symbols, _day_cols(bk))

    # ── history ──────────────────────────────────────────────────────────────────────────────────
    def missing(self, dates: list[dt.date]) -> list[dt.date]:
        have = set(store.days_on_disk(self.base))
        return [d for d in dates if d not in have]

    async def backfill_session(self, bars_fn, d: dt.date) -> None:
        """One regular session of the funds' SIP 5-minute bars into its day file (`bars_fn(symbols, start, end)`)."""
        import asyncio
        from .service import _day_cols, _z, fill_sip
        k0, k1 = bvc.REG_OPEN_K, bvc.regular_close_k(d) + 1
        bars, bad, failed = await bars_fn(self.symbols, _z(bvc.bucket_start(d, k0)), _z(bvc.bucket_start(d, k1) - 1))
        if failed:
            raise OSError(f"{len(failed)} funds failed for {d}")

        def build():
            bk = B.TodayBook(d, self.tree, len(self.symbols), sums=False)
            fill_sip(bk, bars, k0, k1, self.sym_index, self.symbols, self.s5, self.u, set(bad))
            store.write_day(self.base, d, self.symbols, _day_cols(bk))
        await asyncio.to_thread(build)

    def build_tables(self, today: dt.date, keep: int) -> None:
        """The funds' history tables (sessions before `today`) and their previous closes."""
        days = [d for d in store.days_on_disk(self.base) if d < today][-keep:]
        sig = (today, tuple((d, _mtime(store.day_path(self.base, d))) for d in days))
        if sig == self._sig:
            return
        self._sig = sig
        aggs, prev, prev_d = [], {}, None
        for d in days:
            try:
                head, cols = store.read_day(store.day_path(self.base, d))
            except store.Corrupt:
                continue
            anchored = prev_d is not None and prev_d == sessions.trading_date_on_or_before(d - dt.timedelta(days=1))
            aggs.append(tables.aggregate(head, cols, self.tree, self.sym_index, self.weights, dict(prev) if anchored else {}))
            ck = bvc.regular_close_k(d)
            closes = {}
            for j, s in enumerate(head["symbols"]):
                for k in range(min(ck, head["buckets"] - 1), bvc.REG_OPEN_K - 1, -1):
                    c = cols["close"][k][j]
                    if c == c and c > 0:
                        closes[s] = c
                        break
            prev = {**prev, **closes} if anchored else dict(closes)
            prev_d = d
        self.tables = tables.Tables(self.tree, aggs)
        if prev_d is not None:
            self.prev_close = [prev.get(s, NAN) for s in self.symbols]
            self.anchor_date = prev_d
            rets = {s: [] for s in self.symbols}
            for a in aggs:
                for s in self.symbols:
                    px, p0 = a.stock_px.get(s), a.stock_prev.get(s)
                    if px is not None and p0 and p0 == p0 and p0 > 0 and px[a.close_k] == px[a.close_k]:
                        rets[s].append(math.log(px[a.close_k] / p0))
            self.s5 = [(stats.robust_rms(rets[s]) if len(rets[s]) >= 5 else SIGMA_DAILY) / math.sqrt(78)
                       for s in self.symbols]
        self._past = None

    # ── the net by their own trades ──────────────────────────────────────────────────────────────
    def day(self, d: dt.date) -> signed.Day:
        return self._signed.get(d) or self._signed.setdefault(d, signed.Day(self.base, d))

    def net_to(self, w) -> int | None:
        """The bucket a window's net is their own trades' up to (what follows, and the extended hours: the bars' estimate).
        None: all of it is the bars'."""
        if not self.by_trades or w.dates or w.session not in ("reg", "all"):
            return None
        k = min(w.k1, self.day(w.trade_date).k)
        return k if k > max(w.k0, bvc.REG_OPEN_K) else None

    def _flow_z(self, i: int, w, phi: float | None, tbl) -> float | None:
        """A window's net by trades, as a share of its dollars, over the robust RMS of the same clock window's on the
        sessions whose trades are in."""
        close, xs = bvc.regular_close_k(w.trade_date), []
        for a in tbl.days:
            d, runs = self.day(a.date), tables.like(close, a, [(w.k0, w.k1)])
            cum = d.cum(self.symbols[i]) if d.whole and runs is not None else None
            if cum is not None and (gross := tables.part(a.cum_g[self.group_of[i]], runs, w.frac)) > 0:
                xs.append(tables.part(cum, runs, w.frac) / gross)
        rms = stats.robust_rms(xs) if len(xs) >= tables.MIN_Z_DAYS else None
        return phi / rms if (rms and phi is not None) else None

    # ── reads ────────────────────────────────────────────────────────────────────────────────────
    def _book_for(self, td: dt.date):
        """(book, previous closes, tables) for a TODAY / 1H window's trade date (a past one from its day file)."""
        if self.book is not None and self.book.date == td:
            want = sessions.trading_date_on_or_before(td - dt.timedelta(days=1))
            return self.book, (self.prev_close if self.anchor_date == want else [NAN] * len(self.symbols)), self.tables
        if self._past is not None and self._past[0].date == td:
            return self._past
        p = store.day_path(self.base, td)
        if not p.exists():
            return None
        try:
            head, cols = store.read_day(p)
        except store.Corrupt:
            return None
        bk = B.TodayBook(td, self.tree, len(self.symbols))
        _load(bk, head, cols, self.sym_index)
        days = self.tables.days if self.tables is not None else []
        agg = next((a for a in days if a.date == td), None)
        prev = [agg.stock_prev.get(s, NAN) for s in self.symbols] if agg else [NAN] * len(self.symbols)
        self._past = (bk, prev, tables.Tables(self.tree, [a for a in days if a.date < td]))
        return self._past

    def rows(self, w, lane: str, keep=None, book: B.TodayBook | None = None) -> list[dict] | None:
        """The funds' figures over a TODAY / 1H window (None for 1W / 1M, or while its session is not in). `book`: today's
        as the stream has it (ahead)."""
        if w.dates:
            return None
        got = self._book_for(w.trade_date)
        if got is None:
            return None
        bk, prev, tbl = got
        bk = book or bk
        stocks = reads.stock_rows(bk, w.k0, w.k1, prev, keep, lane)
        to, lo = self.net_to(w), max(w.k0, bvc.REG_OPEN_K)
        rest = None if to is None else bk.stock_sums(w.k0, w.k1, lambda k: not lo <= k < to and (keep is None or keep(k)))
        out = []
        for i, s in enumerate(self.symbols):
            g = self.group_of[i]
            r = reads.group_read(bk, g, w.k0, w.k1, prev, self.weights, self.symbols, 0.0, keep=keep, lane=lane,
                                 stocks=stocks)
            base = {}
            if tbl is not None and len(tbl) and w.session == "reg":
                ret = r["ret_pct"] / 100.0 if r["ret_pct"] is not None else None
                base = tbl.read(g, w.k0, w.k1, r["gross_usd"], r["net_usd"], ret, w.frac, bvc.regular_close_k(w.trade_date))
            if to is not None and (cum := self.day(w.trade_date).cum(s)) is not None:
                r["net_usd"] = cum[to] - cum[lo] + reads.lane_sums(rest[i], lane)[1]
                r["phi"] = B.phi(r["net_usd"], r["gross_usd"])
                if base:
                    base["flow_z"] = self._flow_z(i, w, r["phi"], tbl)
            out.append({"id": f"us:etf:{s}", "symbol": s, "name": ETFS[s], "gross_usd": r["gross_usd"],
                        "net_usd": r["net_usd"], "phi": r["phi"], "est_share": r["est_share"], "ret_pct": r["ret_pct"],
                        "rvol": base.get("rvol"), "flow_z": base.get("flow_z"), "z": base.get("z"),
                        "status": "final" if w.pinned else "live_estimate" if r["est_usd"] > 0 else "confirmed"})
        return out


def _mtime(p: Path) -> int | None:
    try:
        return p.stat().st_mtime_ns
    except OSError:
        return None


def _load(bk: B.TodayBook, head: dict, cols: dict, sym_index: dict) -> None:
    from .service import _load_day_into
    _load_day_into(bk, head, cols, sym_index)
