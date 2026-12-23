"""The night session (21:00-04:00 New York; 23/5, from trade date 7 Dec 2026): NIGHT, a session set of its own.

84 five-minute buckets (k = 0 at 21:00 the evening before its trade date), read as the day's are (dollars traded, net
buying pressure by BVC against each stock's regular-session sigma5, breadth, return) but in a book of its own and its
own files (data/cache/us/nights/days/): the day's figures, baselines and exports hold no night prints.

- SIP only, 16-21 minutes late: IEX, the live lane's source, is shut at night, so nothing is estimated.
- Shown: the night in progress once its first bucket is confirmed (about 21:21), else the last one, final.
- The return runs from the last price of the day session before it, its post-market included. A stock that splits the
  next morning has none that night (its two prices can be on two scales).
- Its bars are asked unadjusted: Alpaca's split adjustment changes at midnight New York, so on the night before an
  ex-date the adjusted price jumped by the ratio at 00:00 (seen on 14 Dec 2026), a false flow.
- Baselines: the same clock window of the previous nights (up to `history_sessions` of them, fetched after the day
  sessions): rvol from 3 nights, flow z from 8 and only for a group 70% of them traded near the window's end
  (tables.read_set, as EXT's). No price z.
- On by itself once this plan's data has shown a night's prints (`verified`); never marked live."""
from __future__ import annotations

import datetime as dt
from array import array
from pathlib import Path

from .. import clock
from . import book as B, bvc, sessions, splits as SP, store, tables
from .sources import alpaca as A
from .tree import Tree

K = sessions.NIGHT_BUCKETS
SPAN_S = K * bvc.BUCKET_S               # 7 hours
NO_PRINTS_S = 3600.0                    # a night asked for that came back empty: again an hour later
NAN = float("nan")


class NightBook(B.TodayBook):
    """A night's book: 84 buckets from 21:00, one segment, no auction."""
    K = K
    open_k = 0

    def __init__(self, trade_date: dt.date, tree: Tree, n: int, sums: bool = True):
        self.t0 = sessions.night_start(trade_date)
        super().__init__(trade_date, tree, n, sums)

    def bucket_of(self, ts: float) -> int | None:
        k = int((ts - self.t0) // bvc.BUCKET_S)
        return k if 0 <= k < K else None

    def seg(self, k: int) -> str:
        return "night"

    def closing_k(self) -> int:
        return -1


def aggregate(head: dict, cols: dict, tree: Tree, sym_index: dict[str, int]) -> tables.DayAgg:
    """A night's file on the current tree: each group's cumulative dollars and net (what tables.read_set reads)."""
    n, G = head["buckets"], len(tree)
    cg, cn = array("d", [0.0]) * (G * (n + 1)), array("d", [0.0]) * (G * (n + 1))
    for j, s in enumerate(head["symbols"]):
        i = sym_index.get(s)
        if i is None:
            continue
        anc = tree.anc[i]
        for k in range(n):
            g, x = cols["gross"][k][j], cols["net"][k][j]
            if g == g and g > 0:
                for a in anc:
                    cg[a * (n + 1) + k + 1] += g
                    if x == x:
                        cn[a * (n + 1) + k + 1] += x
    for col in (cg, cn):
        for g in range(G):
            b = g * (n + 1)
            for k in range(1, n + 1):
                col[b + k] += col[b + k - 1]
    agg = tables.DayAgg(dt.date.fromisoformat(head["date"]), -1, ext=True, late_k=n)
    agg.cum_g, agg.cum_n = tables.Rows(array("f", cg), n + 1), tables.Rows(array("f", cn), n + 1)
    return agg


class NightLane:
    def __init__(self, svc):
        self.svc = svc
        self.base = Path(svc.base) / "nights"
        (self.base / "days").mkdir(parents=True, exist_ok=True)
        self.book: NightBook | None = None      # the night shown...
        self.through = 0                        # ...and its buckets confirmed so far
        self.prev: list[float] = []             # each stock's last price of the day session before it
        self.tables: tables.Tables | None = None    # the nights before it
        self.seen = bool(store.days_on_disk(self.base))     # this plan's data has shown a night's prints
        self.next_at = 0.0
        self.empty: dict[dt.date, float] = {}   # nights that came back without a print: when to ask again
        self._prev_key = self._tables_key = None
        self._aggs: dict = {}                   # trade date -> ((the file's time, the tree), DayAgg)

    # ── what it says ────────────────────────────────────────────────────────────
    def off(self) -> bool:
        return self.svc.s.get("night") == "off" or clock.US_23X5_FIRST_TRADE_DATE is None

    def why(self) -> str:
        """Why there is no night to show."""
        if self.off():
            return "the night session is switched off ([us_market] night, or general.us_23x5_first_trade_date)"
        now = self.svc.host.now()
        if not sessions.night_dates(now - self.svc.LAG_S - bvc.BUCKET_S, 1):
            return (f"no night session yet: the first opens at 21:00 New York the evening before "
                    f"{clock.US_23X5_FIRST_TRADE_DATE.isoformat()}")
        if self.empty and not self.seen:
            return "Alpaca sent no trades for the last night session (asked again within the hour)"
        return "loading the last night session"

    def open(self) -> bool:
        """Is the night shown still in progress (its last bucket not confirmed yet)?"""
        return self.book is not None and self.through < K and not self.off()

    def edge(self) -> float | None:
        return None if self.book is None else self.book.t0 + self.through * bvc.BUCKET_S

    def ctx(self):
        """(book, the prices its returns run from, tables): service._ctx for a night window."""
        prev = self.prev if len(self.prev) == self.book.n else [NAN] * self.book.n
        return self.book, prev, self.tables

    # ── the tree ────────────────────────────────────────────────────────────────
    def regroup(self, tree: Tree, keep: bool) -> None:
        """A new tree (in the worker, with the service's own): the same stocks re-grouped, or another universe."""
        if keep and self.book is not None:
            self.book = self.book.regroup(tree)
        else:
            self.book, self.through, self.prev, self._prev_key = None, 0, [], None
        self.tables, self._tables_key, self._aggs = None, None, {}
        self.next_at = 0.0

    # ── the job ─────────────────────────────────────────────────────────────────
    async def job(self, now: float) -> bool:
        """The night shown, a step on: its newly confirmed buckets (the last two read again: late prints), a new
        night's from 21:00, or the last whole one. True: it asked Alpaca (the next round goes on)."""
        s = self.svc
        if now < self.next_at or self.off():
            return False
        self.next_at = now + 60.0
        tds = sessions.night_dates(now - s.LAG_S - bvc.BUCKET_S, 1)      # (with one confirmed bucket at least)
        if not tds:
            return False
        td = tds[0]
        t0 = sessions.night_start(td)
        k_hi = min(K, int((now - s.LAG_S - t0) // bvc.BUCKET_S))
        fresh = self.book is None or self.book.date != td
        worked = False
        if fresh and k_hi >= K and store.day_path(self.base, td).exists() and await s.off(self._load, td):
            fresh, worked = False, True
        if (fresh and now >= self.empty.get(td, 0.0)) or (not fresh and k_hi > self.through):
            if not await self._fetch(td, 0 if fresh else max(0, self.through - 2), k_hi, fresh):
                return True
            worked = True
        if self.book is not None:
            if self.through < K:                        # (when the next bucket has ended 16 min 20 s ago)
                self.next_at = max(now + 1.0, self.book.t0 + (self.through + 1) * bvc.BUCKET_S + s.LAG_S)
            worked = await self._refresh() or worked
        if worked:
            s.bump()
        return worked

    async def _ask(self, a: float, b: float, lane: str):
        from .service import _z
        s = self.svc
        bars, bad, failed = await A.bars(s.host.session, s.host.keys, s._asked(), timeframe="5Min", feed="sip",
                                         start=_z(a), end=_z(b - 1), adjustment="raw", gate=s._bars(lane),
                                         note=s.budget.note_headers)
        day = clock.at(s.host.now(), clock.NY).date().isoformat()
        for x in bad:
            s.quarantine[x] = day
        return bars, failed

    async def _fetch(self, td: dt.date, k_lo: int, k_hi: int, fresh: bool) -> bool:
        from .service import fill_sip
        s, t0, gen = self.svc, sessions.night_start(td), self.svc._tree_gen
        bars, failed = await self._ask(t0 + k_lo * bvc.BUCKET_S, t0 + k_hi * bvc.BUCKET_S,
                                       "catchup" if fresh else "confirmed")
        if gen != s._tree_gen:
            self.next_at = 0.0                          # (regrouped meanwhile: again, on the new tree)
            return False
        if failed:
            s._err("night session", RuntimeError(f"{len(failed)} symbols failed"))
            self.next_at = s.host.now() + 120.0
            return False
        if fresh and not any(bars.get(x) for x in bars):
            self.empty[td] = s.host.now() + NO_PRINTS_S
            return False

        def apply():                                    # (in the worker: a read sees the old night or the new one)
            bk = NightBook(td, s.tree, len(s.symbols)) if fresh else self.book
            fill_sip(bk, bars, k_lo, k_hi, s.sym_index, s.symbols, s.s5, [], set(s.quarantine))
            if k_hi >= K:
                self._write(bk, list(s.symbols))
            if fresh:
                self.prev, self._prev_key = [], None
            self.book, self.through, self.seen = bk, k_hi, True
        await s.off(apply)
        self.empty.pop(td, None)
        return True

    def _write(self, bk: NightBook, symbols: list[str]) -> None:
        from .service import _day_cols
        store.write_day(self.base, bk.date, symbols, _day_cols(bk), ext=True, fetched_ts=self.svc.host.now())
        store.prune(self.base, self.svc.s["history_sessions"] + 6)

    def _load(self, td: dt.date) -> bool:
        """A whole night from its file (False: unreadable, or it lacks stocks of the universe: fetched again)."""
        from .service import _load_day_into
        s = self.svc
        try:
            head, cols = store.read_day(store.day_path(self.base, td))
        except (store.Corrupt, OSError):
            return False
        if not set(s._asked()) <= set(head["symbols"]):
            return False
        bk = NightBook(td, s.tree, len(s.symbols))
        _load_day_into(bk, head, cols, s.sym_index)
        self.book, self.through, self.seen, self.prev, self._prev_key = bk, K, True, [], None
        return True

    # ── what it is read against ───────────────────────────────────────────────────
    async def _refresh(self) -> bool:
        """The prices the returns run from (the day before's file), and the previous nights' tables: built again
        only when a file or the tree changed."""
        s, td = self.svc, self.book.date
        d = sessions.trading_date_on_or_before(td - dt.timedelta(days=1))
        did = False
        key = (d, _mtime(store.day_path(s.base, d)), s._splits_gen, self.book.n)
        if key[1] is not None and key != self._prev_key:
            await s.off(self._anchor, d, td)
            self._prev_key, did = key, True
        days = [x for x in store.days_on_disk(self.base) if x < td][-s.s["history_sessions"]:]
        files = tuple((x, _mtime(store.day_path(self.base, x))) for x in days)
        key = (td, s._tree_gen, files)
        if key != self._tables_key:
            out = {}
            for x, m in files:
                hit = self._aggs.get(x)
                if hit is None or hit[0] != (m, s._tree_gen):
                    agg = await s.off(self._agg, x)     # (a night at a time: a read gets its turn between)
                    if agg is None:
                        continue
                    hit = ((m, s._tree_gen), agg)
                out[x] = hit
            if key[1] != s._tree_gen or self.book is None:
                return did
            self._aggs, self._tables_key = out, key
            self.tables, did = tables.Tables(s.tree, [out[x][1] for x in sorted(out)], "nights"), True
        return did

    def _agg(self, d: dt.date):
        try:
            head, cols = store.read_day(store.day_path(self.base, d))
        except (store.Corrupt, OSError):
            return None
        return aggregate(head, cols, self.svc.tree, self.svc.sym_index)

    def _anchor(self, d: dt.date, td: dt.date) -> None:
        """Each stock's last price of session `d` (its post-market where the file holds it) on `td`'s scale."""
        s = self.svc
        try:
            path = store.day_path(s.base, d)
            head, cols = store.read_day(path)
        except (store.Corrupt, OSError):
            return
        SP.adjust(head, cols, d, head.get("fetched_ts") or path.stat().st_mtime, s.splits, td)
        prev = [NAN] * len(s.symbols)
        for j, sym in enumerate(head["symbols"]):
            i = s.sym_index.get(sym)
            if i is None or any(ex == td for ex, _ in s.splits.by_sym.get(sym, ())):
                continue
            for k in range(head["buckets"] - 1, -1, -1):
                c = cols["close"][k][j]
                if c == c and c > 0:
                    prev[i] = c
                    break
        self.prev = prev

    # ── history ─────────────────────────────────────────────────────────────────
    def missing(self, now: float) -> list[dt.date]:
        """The whole nights without a file, or whose file lacks stocks of the universe, newest first (none before
        this plan's data has shown a night: the lane asks for the last one first)."""
        s = self.svc
        if self.off() or not self.seen:
            return []
        want, out = set(s._asked()), []
        for td in sessions.night_dates(now - s.LAG_S - SPAN_S, s.s["history_sessions"] + 1):
            if now < self.empty.get(td, 0.0) or (self.book is not None and td == self.book.date):
                continue
            h = store.read_head(store.day_path(self.base, td))
            if h is None or not want <= set(h.get("symbols") or []):
                out.append(td)
        return out

    async def backfill(self, td: dt.date, snap) -> bool:
        """One past night into its file. False: some of it failed (tried again later)."""
        from .service import fill_sip
        tree, symbols, sym_index, s5, _u, _gen = snap
        t0 = sessions.night_start(td)
        bars, failed = await self._ask(t0, t0 + SPAN_S, "backfill")
        if failed:
            return False
        if not any(bars.get(x) for x in bars):
            self.empty[td] = self.svc.host.now() + 24 * NO_PRINTS_S
            return True
        quarantined = set(self.svc.quarantine)

        def build():
            bk = NightBook(td, tree, len(symbols), sums=False)
            fill_sip(bk, bars, 0, K, sym_index, symbols, s5, [], quarantined)
            self._write(bk, symbols)
        await self.svc.off(build)
        self.next_at = 0.0                              # (the lane's next round reads it into the tables)
        return True


def _mtime(p: Path) -> int | None:
    try:
        return p.stat().st_mtime_ns
    except OSError:
        return None
