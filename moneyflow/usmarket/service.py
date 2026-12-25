"""The US view's service: its state for the run, its jobs, and its read API.

Each round (the connector's) does the next job that is due, in the design's order of priority:
  1. what a first run cannot do without: the classification (Wikipedia), then the universe (the symbol
     directory ranked by 20 sessions of SIP daily bars);
  2. the lanes: the live lane while someone watches the live estimate (HOT: IEX 1-minute bars every minute of the
     regular session), then the confirmed lane (SIP 5-minute bars every 5 minutes, a bucket's end + 16 min 20 s),
     whose first call is today's catch-up (04:00 to 16 minutes ago; a past session's whole day at once);
  3. the close-out (the trade date's day file, after the late session), and the pinned last session's book (the
     regular session before 09:30 shows the last one: read from its day file, no request);
  4. history: the last `history_sessions` regular sessions of SIP 5-minute bars, newest first, a day file each,
     as a task beside the rounds (the budget serves the lanes first). Alpaca's pages count minute bars (10,000
     a page, ~2,000 five-minute bars): a session of 1,500 stocks is ~55 requests;
  5. the weekly refresh of the classification and the universe, outside the US day session.
Nothing runs before first use in a run (activate = on_use), nothing before the map's history is in.

Reads build their payload lazily per generation (`gen` changes with the data), cached by their parameters."""
from __future__ import annotations

import asyncio
import concurrent.futures
import datetime as dt
import functools
import logging
import math
import statistics
from collections import OrderedDict, deque
from pathlib import Path

from .. import clock, stats
from . import CONTRACT_ID, book as B, bvc, config as uscfg, daily as DY, etf as ETF, labels as LB, night as NT, reads
from . import rotation, sectors as SX, sessions, signed, splits as SP
from . import store, tables, tap, taxonomy as tx, tree as T
from . import universe as U
from .budget import Budget
from .sources import alpaca as A, reference

log = logging.getLogger("moneyflow.usmarket")

WEEK = 7 * 86400
HOUR_BUCKETS = 12                       # the live estimate follows today's own IEX share over the last hour confirmed
# ...and IEX's share rises into the close: its last 15 minutes, the 15 before them, the half hour before those, over the
# two hours before that (medians of 28 sessions, two of them early closes)
CLOSE_SHARE = ((3, 1.24), (6, 1.15), (12, 1.06))
IEX_PRIOR = 0.055                       # IEX's share of the 1,500 stocks' regular dollars (5.1 to 6.2% by the day, 28
                                        # sessions, Nov-Dec 2026): what is known before any stock's own is learned
HOT_S = 600.0                           # the live lane runs while someone asked for it in the last 10 minutes
CONFIRMED_LAG_S = 16 * 60 + 20          # a bucket is asked for 16 min 20 s after it ends (the SIP embargo: 15 min)
BACKFILL_RETRY_S = 120.0                # a history session that failed: the task starts again 2 minutes later
REFUSED_RETRY_S = 600.0                 # keys Alpaca refused (this module's own requests): asked again 10 min later
MONTH = 30 * 86400
EXT_SESSIONS = 10                       # history's newest sessions given their pre- and post-market (EXT baselines)
PRIOR_SESSIONS = 3                      # ...and IEX's own bars (each stock's IEX share before the live lane matches)
LABELS_RETRY_S = 3600.0                 # the labels task stopped (the network, a refusal): again an hour later
LABELS_LIMITED_S = 120.0                # ...Finnhub's rate limit (a 429, its 60 a minute shared with the map): 2 minutes
NAN = float("nan")
NOTICES = [
    "Derived figures only; net buying pressure is an estimate (every trade has a buyer and a seller); not advice.",
    tx.NOTICE_GICS,
    "Market data from Alpaca (personal use): IEX in real time, SIP (every venue) 16-21 minutes late.",
]
LEVELS = ("sector", "industry_group", "industry", "sub_industry", "stock")
TFS = ("1h", "today", "1w", "1m")
MOVER_KEYS = {"flow_z": "flow_z", "net": "net_usd", "rvol": "rvol", "z": "z"}
BASE_KEYS = ("rvol", "share_usual", "flow_z", "flow_sigma_method", "sigma_pct", "z")
CORE_FIELDS = ("id", "name", "symbol", "level", "parent", "gross_usd", "net_usd", "phi", "flow_z", "rvol", "ret_pct",
               "z", "rel_z", "share", "est_share", "status", "direction", "sessions", "approx")
EXPORT_SCHEMA = "moneyflow.us.export/1"
EXPORT_COLUMNS = ("date", "id", "name", "level", "parent", "members", "gross_usd", "net_usd", "phi", "ret_pct")


def _no_paths(text: str, *folders) -> str:
    """An error's text without local paths (an OSError names its file, and the account's name is in the path): the
    data and home folders named so, a quoted path cut to its file name."""
    import re
    for f, name in folders:
        if f:
            for v in {str(f), str(f).replace(chr(92), "/"), str(f).replace("/", chr(92))}:
                text = text.replace(v, name)
    text = re.sub(r"'[^']*[/\\]([^'/\\]*)'", r"'\1'", text)
    return re.sub(r'"[^"]*[/\\]([^"/\\]*)"', r'"\1"', text)


class NotReady(Exception):
    """A read the module cannot answer yet (the API's 503 "warming up")."""


def _iso(ts: float | None) -> str | None:
    return None if ts is None else clock.iso(ts)


def _z(ts: float) -> str:
    return clock.iso(ts).replace(".000Z", "Z")


def _date(s) -> dt.date | None:
    try:
        return dt.date.fromisoformat(s) if s else None
    except (TypeError, ValueError):
        return None


def _closes(head: dict, cols: dict, d: dt.date) -> dict[str, float]:
    """Each stock's last regular-session close in a day file (the next session's anchor)."""
    ck = min(bvc.regular_close_k(d), head["buckets"] - 1)
    out = {}
    for j, s in enumerate(head["symbols"]):
        for k in range(ck, bvc.REG_OPEN_K - 1, -1):
            c = cols["close"][k][j]
            if c == c and c > 0:
                out[s] = c
                break
    return out


OFFICIAL_WITHIN = 0.05          # how far a session's official close may be from its closing bucket's first print


def _official(head: dict, cols: dict, d: dt.date, ix: dict[str, int], closes) -> None:
    """The session's official closes (the daily bars') into its closing auction's bucket, in place: that bucket's first
    print is often a late trade of the continuous session, not the cross. A stock without a trade there, or whose
    two prices are further apart (on another scale: a split just in), keeps what it has."""
    k = bvc.regular_close_k(d)
    if k >= head["buckets"]:
        return
    row = cols["close"][k]
    for j, s in enumerate(head["symbols"]):
        i, p = ix.get(s), row[j]
        if i is not None and p > 0 and closes[i] > 0 and abs(closes[i] / p - 1.0) <= OFFICIAL_WITHIN:   # (NaN: False)
            row[j] = closes[i]


def _rebase(bars: dict, ratio: dict[str, float]) -> None:
    """Bars fetched after a split's ex-date put back on a day file's older scale, in place: prices x the ratio,
    shares / it (the dollars unchanged)."""
    for s, f in ratio.items():
        b = bars.get(s)
        if b is None or f == 1.0:
            continue
        if isinstance(b, list):                 # (bars as the answer's dicts)
            for x in b:
                for k in ("o", "h", "l", "c", "vw"):
                    if x.get(k) is not None:
                        x[k] *= f
                if x.get("v") is not None:
                    x["v"] /= f
            continue
        for a in (b.o, b.h, b.l, b.c, b.vw):
            for i in range(len(a)):
                a[i] *= f
        for i in range(len(b.v)):
            b.v[i] /= f


def close_rise(k: int, auction_k: int) -> float:
    """IEX's share of the trading in bucket k over the day's ordinary one: more in the last hour before the close."""
    left = auction_k - k
    return next((x for n, x in CLOSE_SHARE if 0 < left <= n), 1.0)


def _load_day_into(bk: B.TodayBook, head: dict, cols: dict, sym_index: dict[str, int]) -> None:
    """A day file's buckets into a book, as confirmed (SIP)."""
    at = [(j, i) for j, s in enumerate(head["symbols"]) if (i := sym_index.get(s)) is not None]
    for k in range(min(head["buckets"], bk.K)):
        gs, cs, ns = cols["gross"][k], cols["close"][k], cols["net"][k]
        o, c, gross, net, state = bk.o[k], bk.c[k], bk.gross[k], bk.net[k], bk.state[k]
        for j, i in at:
            x, g = cs[j], gs[j]
            if x == x:
                o[i] = c[i] = x
            if g > 0:                               # (NaN > 0 is false)
                n = ns[j]
                gross[i], net[i], state[i] = g, n if n == n else 0.0, B.SIP
    if bk.groups is not None:
        bk.sum_groups()


def _day_cols(bk: B.TodayBook) -> dict:
    """A book's columns for its day file; the closing auction's bucket closes at its first print, the cross (the
    session's close: the next session's anchor and the history's index; its bar's close is the last post-market
    trade before 16:05)."""
    from array import array
    close = [array("f", bk.c[k]) for k in range(bk.K)]
    ak = bk.auction_k
    if 0 <= ak < bk.K:
        row, o = close[ak], bk.o[ak]
        for i in range(len(row)):
            if o[i] == o[i] and o[i] > 0:
                row[i] = o[i]
    return {"close": close,
            "gross": [array("f", bk.gross[k]) for k in range(bk.K)],
            "net": [array("f", bk.net[k]) for k in range(bk.K)]}


def _sigma5_of(s5: list[float], u: list[float], i: int, k: int, price: float, td: dt.date,
               partial: float = 1.0) -> float:
    seg = bvc.segment(td, k)
    j = k - bvc.REG_OPEN_K
    slot = u[j] if seg == bvc.REG and 0 <= j < len(u) else 1.0
    return bvc.sigma5(s5[i], slot, price, partial)


def fill_sip(bk: B.TodayBook, bars: dict, k_lo: int, k_hi: int, sym_index: dict[str, int], symbols: list[str],
             s5: list[float], u: list[float], quarantined: set) -> None:
    """SIP 5-minute bars into buckets [k_lo, k_hi) of a book. A stock asked for with no bar in a covered bucket
    did not trade there (SIP_ZERO); one not asked (quarantined: Alpaca refused it) stays unknown. `u`: the regular
    session's time-of-day profile ([]: none, every bucket at the stock's own level, as at night)."""
    at: dict[str, int | None] = {}                  # a bar's time -> its bucket (the same few times in every stock)
    slot = [u[k - bvc.REG_OPEN_K] if g == bvc.REG and k - bvc.REG_OPEN_K < len(u) else 1.0 for k, g in enumerate(bk.segs)]
    seen: dict[int, set] = {}
    for sym, bs in bars.items():
        i = sym_index.get(sym)
        if i is None:
            continue
        ks, s = seen.setdefault(i, set()), s5[i]
        for t, o, c, v, vw in (zip(bs.t, bs.o, bs.c, bs.v, bs.vw) if isinstance(bs, A.Bars) else
                               ((b["t"], b["o"], b["c"], b["v"], b["vw"]) for b in bs)):
            if t not in at:
                at[t] = bk.bucket_of(clock.parse_iso(t))
            k = at[t]
            if k is None or not (k_lo <= k < k_hi):
                continue
            bk.apply(i, k, o, c, v * vw, "sip", bvc.sigma5(s, slot[k], c))
            ks.add(k)
    for i, s in enumerate(symbols):
        q, ks = s in quarantined, seen.get(i, ())
        for k in range(k_lo, k_hi):
            if k not in ks and bk.state[k][i] != B.SIP:
                if q:
                    bk.unknown(i, k)
                else:
                    bk.zero(i, k)


class UsMarketService:
    LAG_S = CONFIRMED_LAG_S                    # (the night lane's too: night.py)
    RETRY_FIRST_S, RETRY_S = 600.0, 3600.0     # a reference job that failed: again in 10 min (never done) or an hour

    def __init__(self, host, cfg: dict):
        self.host = host
        # the view's own worker: all its CPU work (reads, the lanes' updates, the tables) runs there, one job at a
        # time, off the map's event loop (its 1 s tick, its streams): on it, a read held the loop 0.3-1.7 s
        self._cpu = concurrent.futures.ThreadPoolExecutor(max_workers=1, thread_name_prefix="us-view")
        self.s = uscfg.settings(cfg)
        self.base = store.us_dir(host.data_dir)
        self.budget = Budget(per_min=self.s["alpaca_max_per_min"])
        self.budget.ready = host.map_ready
        self.active = self.s["activate"] == "always"
        self.state, self.detail = ("warming", "starting") if self.active else ("idle", "not used yet this run")
        self.hot_until = 0.0
        self.universe = store.read_json(self.base / "universe.json")
        self.taxonomy = store.read_json(self.base / "taxonomy.json")
        self.symbols: list[str] = []
        self.sym_index: dict[str, int] = {}
        self.info: dict[str, dict] = {}
        self.cls: dict[str, dict] = {}
        self.tree: T.Tree | None = None
        self._tree_gen = 0
        self.book: B.TodayBook | None = None
        self.past: B.TodayBook | None = None    # the pinned last session's book (its day file), while shown
        self._past_key = None
        self._closes_of: tuple | None = None    # the daily bars' official closes: (the file's time, columns, by date)
        self.official_for: dt.date | None = None    # the trade date whose book has its own official closes
        self._official_next = 0.0
        self.tables: tables.Tables | None = None
        self._tables_stale = True
        self._agg_cache: dict = {}              # date -> (key, DayAgg, closes): a day aggregated once per tree
        self.daily: DY.DailyTable | None = None   # a year of daily bars on the current tree (1M's yardsticks)
        self._daily_key = None                    # (its file's mtime, the tree): built again only when one changes
        self.finnhub = store.read_json(self.base / "finnhub.json") or {}   # profiles, peers, the gate's scores
        self.ssga = store.read_json(self.base / "ssga.json") or {}         # the SPDR sector funds' members (no contact)
        self._splits_meta = store.read_json(self.base / "splits.json") or {}   # Alpaca's splits (corporate actions)
        self.splits = SP.Splits(self._splits_meta.get("rows"))
        self._splits_gen = 0
        self.fh_budget = Budget(per_min=30, burst=5)   # Finnhub's own (its free plan: 60 a minute, the map's too)
        self._labels_task: asyncio.Task | None = None
        self.sec = store.read_json(self.base / "sec.json") or {}   # the SEC rung's cache (off unless set up)
        self._sec_task: asyncio.Task | None = None
        self._sec_after = 0.0
        self._labels_after = 0.0
        self.labels = {"state": "idle", "done": 0, "of": 0}
        self.cap_real: list[bool] = []
        self.weights: list[float] = []
        self.prev_close: list[float] = []       # each stock's previous regular close: today's anchor...
        self.anchor_date: dt.date | None = None  # ...and the session it is the close of
        self.s5: list[float] = []               # each stock's 5-minute sigma level (log)
        self.u = bvc.generic_u()
        self.iex_a: list[float] = []            # matched IEX dollars per stock (the nowcast's numerator)
        self.iex_b: list[float] = []            # ...and SIP dollars (its denominator)
        self.relearned = False                  # ...learned anew: the next live round estimates all of its buckets again
        self.hour: dict[int, dict[int, tuple]] = {}    # bucket -> {stock: (IEX dollars, SIP's)}: the last hour confirmed
        self.day_scale: dict[int, float] = {}          # ...and so what each sector's live estimate is multiplied by
        self.tail: dict[tuple[int, int], dict] = {}    # (stock, bucket) -> {minute: [o, c, dollars]}: IEX 1-min bars
        self.nowcast_err: deque = deque(maxlen=400)       # the market's estimate against SIP, bucket by bucket
        self.nowcast_err_sec: deque = deque(maxlen=2000)  # ...each sector's
        # the stretch the live lane has held without a break, (from, to): its buckets inside it are whole (the
        # nowcast learns from those only), and a window's data run on from the SIP edge to its end when it holds it
        self.live_cov: tuple[float, float] | None = None
        self.live_next_min: int | None = None             # the first minute the live lane does not hold yet
        self.confirmed_k: int | None = None     # the newest bucket the confirmed lane covered today
        self.live_through: float | None = None
        self.next_confirmed = 0.0
        self.next_live = 0.0
        self.closed_out: set = set()
        self.quarantine: dict[str, str] = {}
        self._regroup = False               # (a loop task's new grouping: built next round, in the worker)
        self.errors: deque = deque(maxlen=20)
        self.gen = 0
        self._frames: OrderedDict = OrderedDict()
        self._backfill_task: asyncio.Task | None = None
        self._backfill_after = 0.0
        self._pending_checked = -1e18
        self.backfill = {"state": "idle", "done": 0, "of": 0, "session": None}
        self._refused_until = 0.0
        self.connector = None                   # (set by create(): its kick() starts a round now)
        self.counters = {"requests": 0}
        self.etf = ETF.EtfLayer(self.base, self.s["fund_trades"])   # the sector funds' own book and history (never in
                                               # the stock groups)
        self._signed_task: asyncio.Task | None = None       # ...and the task that asks for their trades (signed.py)
        self._signed_after = 0.0
        self.tap = tap.Tap(self.etf.symbols)   # ...their trades from the map's stream, past the minute lane
        self._lent: list[str] = []             # the funds asked of it now
        self.night = NT.NightLane(self)         # the night session's own book, files and baselines (session=night)
        self.webhooks = None                    # the map's Webhooks (server.py), when it has targets
        self._listing_for, self._listing_tried = None, -1e18
        self._hook_state: dict = {"rotation": None, "extreme": set(), "summary": None, "day": None}

    # ── availability and activation ──────────────────────────────────────────────────────────────
    async def off(self, fn, *a, **k):
        """`fn(*a, **k)` in the view's worker thread (one job at a time: what the reads use is swapped there too)."""
        return await asyncio.get_running_loop().run_in_executor(self._cpu, functools.partial(fn, *a, **k))

    async def stop(self) -> None:
        """With the map's stop: the tasks beside the rounds (history, the labels, SEC) cancelled and the worker let
        go (a job under way finishes, nothing new starts): no request of the view during the final save."""
        self.active = False
        self._listen([])
        tasks = [t for t in (self._backfill_task, self._labels_task, self._sec_task, self._signed_task)
                 if t is not None and not t.done()]
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self._cpu.shutdown(wait=False, cancel_futures=True)

    def available(self) -> tuple[bool, str]:
        if not self.host.keys.has("ALPACA_KEY_ID", "ALPACA_SECRET"):
            return False, "the US view needs the Alpaca keys"
        if self.s["activate"] == "off":
            return False, "us_market.activate = off"
        return True, ""

    def activate(self, lane: str | None = None) -> None:
        """First use (the tab or the API) turns the module on for the run; lane=live keeps the live lane on."""
        if self.s["activate"] == "off":
            return
        if not self.active:
            self.active = True
            self.state, self.detail = "warming", "starting"
            self.bump()
            self._kick()
        if lane == "live":
            was = self.hot()
            self.hot_until = self.host.now() + HOT_S
            if not was:
                self._kick()

    def hot(self) -> bool:
        return self.host.now() < self.hot_until

    def bump(self) -> None:
        self.gen += 1
        self._frames = OrderedDict()        # (another one: a read under way in the worker keeps its own)

    def _kick(self) -> None:
        c = self.connector
        if c is not None:
            try:
                c.kick()
            except Exception:  # noqa: BLE001 - a wake-up only
                pass

    def _err(self, what: str, e: Exception) -> None:
        import os                           # (/status answers any origin: no local paths in it)
        msg = _no_paths(self.host.keys.redact(f"{what}: {type(e).__name__}: {e}"),
                        (self.base, "<data>"), (self.host.data_dir, "<data>"), (os.path.expanduser("~"), "~"))[:240]
        self.errors.append({"at": _iso(self.host.now()), "error": msg})
        log.warning("US view %s", msg)

    def _refused(self, e: Exception) -> None:
        self.state, self.detail = "failed", "Alpaca refused the keys (US view): standing by, asked again in 10 minutes"
        self._refused_until = self.host.now() + REFUSED_RETRY_S
        self._stop_backfill()
        self._listen([])
        self._err("auth", e)

    # ── the rounds (the connector calls this) ────────────────────────────────────────────────────
    async def round(self) -> bool:
        """Does the next job that is due. True: it worked, False: nothing to do (standby)."""
        if not self.active:
            return False
        flags = self.host.alpaca_flags()
        if flags.get("auth_failed") or flags.get("rest_refused"):
            self.state, self.detail = "failed", "Alpaca refused the keys (the map's flags): standing by, read-only"
            self._stop_backfill()
            self._listen([])
            return False
        if not self.host.map_ready():
            self.detail = "waiting for the map's history"
            return False
        now = self.host.now()
        if now < self._refused_until:
            return False
        try:
            # 1. what a first run cannot do without
            if self._due_taxonomy(now) and not (self.taxonomy or {}).get("fetched_ts"):
                await self._job_taxonomy(now)
                return True
            if self._due_sectors(now) and not (self.ssga or {}).get("fetched_ts"):
                await self._job_sectors(now)
                return True
            if self._due_universe(now) and not (self.universe or {}).get("symbols"):
                await self._job_universe(now)
                return True
            if not (self.universe or {}).get("symbols"):
                self.state = "warming"
                self.detail = "ranking the universe failed (the symbol directory or Alpaca): tried again in 10 minutes"
                return False
            if self.tree is None or self._regroup:
                self._regroup = False               # (asked by a loop task: the tree is replaced whole, in the
                try:                                #  worker, never set to None under a read running there)
                    await self._setup()
                except BaseException:
                    self._regroup = True
                    raise
            await self._ensure_book(sessions.current_trade_date(now))
            self._listen(self._funds_wanted(now))
            if await self._job_splits(now):
                return True
            if self.book.date == sessions.current_trade_date(now) and await self._job_listing(now):
                return True
            if self._tables_stale:
                await self._job_tables()
            if await self._job_official(now) or await self._job_closeout(now):
                return True
            # 2. the lanes
            if self.hot() and await self._job_live(now):
                return True
            if await self._job_confirmed(now):
                return True
            # 3. the pinned last session (no request)
            if await self._job_past(now):
                return True
            # ...and the night session: the one in progress as it is confirmed, else the last one
            if await self._job_night(now):
                return True
            # 4. history, beside the rounds, and the funds' own trades
            self._ensure_backfill(now)
            self._ensure_signed(now)
            # 5. the weekly refresh, outside the US day session, once history is in (the re-rank's requests are
            #    the budget's last: behind a running back-fill they would hold this round, and the lanes, up)
            backfilling = self._backfill_task is not None and not self._backfill_task.done()
            if not backfilling and self.backfill["state"] == "done" and await self._job_daily(now):
                return True
            if not backfilling and self.backfill["state"] == "done":
                self._ensure_labels(now)
            if not backfilling and self._due_taxonomy(now) and self._refresh_ok(self.taxonomy, "fetched_ts", now):
                await self._job_taxonomy(now)
                return True
            if self._due_sectors(now):
                await self._job_sectors(now)
                return True
            if self.fallback() and self.backfill["state"] != "done":
                self._ensure_labels(now)            # (without GICS the sectors need the profiles: not after history)
            if not backfilling and self._due_universe(now) and self._refresh_ok(self.universe, "ranked_ts", now):
                await self._job_universe(now)
                return True
            past = self._past_date(now)
            if past is not None and (self.past is None or self.past.date != past):
                self.state = "warming"
                self.detail = (f"loading the last session ({past:%a} {past.day} {past:%b}): its history first, "
                               f"{self.backfill['done']}/{self.backfill['of']} sessions in")
                return False
            if self.state != "ready":
                self.state = "ready"
                self.bump()
            self.detail = self._detail()
            await self._webhook_events(now)
            return False
        except A.AuthRefused as e:
            self._refused(e)
            return False
        except A.RateLimited as e:
            self.budget.note_429(e.retry_after)
            self._err("rate limited", e)
            return False

    def _detail(self) -> str:
        b = self.backfill
        if b["state"] in ("running", "waiting") and b["of"]:
            return (f"current · history {b['done']}/{b['of']} sessions (rvol from {tables.MIN_RVOL_DAYS}, "
                    f"z from {tables.MIN_Z_DAYS})")
        return "current"

    def next_interval(self) -> float:
        if not self.active:
            return 10.0
        now = self.host.now()
        if self.state == "failed":
            return max(5.0, min(60.0, self._refused_until - now))
        if self.state != "ready" or self._tables_stale:
            return 2.0
        waits = [self.next_confirmed - now]
        if self.hot() and (at := self._live_at(now)) is not None:
            waits.append(at - now)
        if self.backfill["state"] == "waiting":
            waits.append(self._backfill_after - now)
        return max(1.0, min(60.0, min(waits)))

    # ── the sector funds on the map's stream (tap.py) ─────────────────────────────────────────────
    def _funds_wanted(self, now: float) -> list[str]:
        """The funds whose trades the map's stream is asked for: all while someone watches the live estimate in the
        regular session (from 5 minutes before it on: its first minutes heard whole), else none."""
        bk = self.book
        if not (self.s["fund_stream"] and self.hot()) or bk is None:
            return []
        first, end = (bvc.bucket_start(bk.date, k) for k in (bvc.REG_OPEN_K, bk.auction_k))
        return self._etf_asked() if first - 300 <= now < end else []

    def _listen(self, symbols: list[str]) -> None:
        if symbols != self._lent:
            self._lent = symbols
            if not self.host.lend_stream(symbols, self.tap):
                self.tap.closed("no stream")

    def _funds_edge(self, now: float) -> float | None:
        """How far the stream's trades carry the funds past the minute lane: to now, where they run on from its last minute
        without a break. None: they do not (the lane's edge then)."""
        cov, edge = self.live_cov, self.data_edge("live")
        if cov is None or edge != cov[1] or not self.tap.runs_on(int(edge // 60)):
            return None
        t = min(now, bvc.bucket_start(self.book.date, self.book.auction_k))
        return t if t > edge else None

    def funds_version(self, p: dict) -> tuple | None:
        """What the funds' rows follow between two snapshots: their trades. None: nothing newer than the snapshot has."""
        if p.get("lane") != "live" or p.get("session", "reg") not in ("reg", "all"):
            return None
        return None if self._funds_edge(self.host.now()) is None else (self.tap.trades,)

    def funds(self, tf: str = "today", session: str = "reg", lane: str = "live") -> dict | None:
        """The sector funds' part of a snapshot of the market, as of now."""
        now = self.host.now()
        return self._funds(tf, self._window(tf, session, now, lane), lane, now)

    def _funds(self, tf: str, w, lane: str, now: float) -> dict | None:
        """The sector funds' figures over a window (None: the night's, their book is the day's; 1W and 1M), on the live lane as
        far as the stream's trades reach (`through`): their window and its usual then end there too."""
        t = bk = None
        if lane == "live" and w.session in ("reg", "all") and not w.dates and not w.pinned and w.trade_date == self.book.date:
            t = self._funds_edge(now)
        if t is not None:
            edge = int(self.live_cov[1] // 60)
            bk = self.etf.ahead(self.tap.newer(edge), self._m0(self.book), edge, t)
            w = self._window(tf, w.session, now, lane, t)
        rows = None if w.session == "night" else self.etf.rows(w, lane, self._keep(w), bk)
        if rows is None:
            return None
        if t is not None and len(on := set(self.tap.symbols)) < len(rows):      # (no free channel for some: the minute's)
            w = self._window(tf, w.session, now, lane)
            rows = [a if a["symbol"] in on else b for a, b in zip(rows, self.etf.rows(w, lane, self._keep(w)))]
        to = self.etf.net_to(w)                                                 # (whole: to the window's own end)
        by = None if to is None else w.end if to >= min(w.k1, bvc.regular_close_k(w.trade_date)) else bvc.bucket_start(w.trade_date, to)
        return {"title": ETF.TITLE, "rows": rows, **({"through": _iso(t)} if t is not None else {}),
                **({"net_through": _iso(by)} if by is not None else {})}

    # ── the sector funds' net from their own trades (signed.py) ───────────────────────────────────
    def _sign_next(self) -> tuple | None:
        """(a session of the funds, the bucket its next slice ends at, the budget's lane): today's confirmed buckets,
        then history's newest sessions once its bars are in."""
        bk = self.book
        if bk is None:
            return None
        day = self.etf.day(bk.date)
        hi = day.close_k if bk.date in self.closed_out else min(self.confirmed_k or 0, day.close_k)
        if day.k < hi:
            return day, min(hi, day.k + signed.SLICE), "catchup"
        for d in self._history_dates(bk.date)[:signed.SESSIONS] if self.backfill["state"] == "done" else ():
            day = self.etf.day(d)
            if not day.whole:
                return day, min(day.close_k, day.k + signed.SLICE), "backfill"
        return None

    def _ensure_signed(self, now: float) -> None:
        t = self._signed_task
        if (self.etf.by_trades and (t is None or t.done()) and now >= self._signed_after and self._etf_asked()
                and self._sign_next() is not None):
            self._signed_task = asyncio.get_running_loop().create_task(self._sign_funds(), name="us_market funds' trades")

    async def _sign_funds(self) -> None:
        """The funds' trades, a slice at a time, until none is due. What fails is asked for again later: the net is the
        bars' estimate until then."""
        try:
            while self.active and (job := self._sign_next()) is not None:
                day, hi, lane = job
                got = signed.Slice(day, hi)
                await A.trades(self.host.session, self.host.keys, self._etf_asked(), feed="sip", start=got.start,
                               end=got.end, take=got.page, gate=self._bars(lane), note=self.budget.note_headers)
                await self.off(day.take, got)
                if day.whole:
                    await self.off(signed.prune, self.etf.base)
                if day.whole or day.date == self.book.date:
                    self.bump()
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001 - the network, a 429, a plan without trades: the bars' estimate stays
            if isinstance(e, A.RateLimited):
                self.budget.note_429(e.retry_after)
            self._err("the funds' trades", e)
            self._signed_after = self.host.now() + (self.RETRY_S if isinstance(e, A.AuthRefused) else BACKFILL_RETRY_S)

    def _etf_asked(self) -> list[str]:
        return [s for s in self.etf.symbols if s not in self.quarantine]

    async def _etf_bars(self, symbols: list[str], start: str, end: str):
        return await A.bars(self.host.session, self.host.keys, [s for s in symbols if s not in self.quarantine],
                            timeframe="5Min", feed="sip", start=start, end=end, adjustment="split",
                            gate=self._bars("backfill"), note=self.budget.note_headers)

    def _asked(self) -> list[str]:
        """The symbols a request asks for: the universe less those Alpaca refused (a 400 bisected down to them:
        each search costs ~2 log2(chunk) requests, so a refused symbol is not asked again this run)."""
        return [s for s in self.symbols if s not in self.quarantine]

    async def _gate(self, lane: str):
        await self.budget.acquire(lane)
        self.counters["requests"] += 1

    def _bars(self, lane):
        async def gate():
            await self._gate(lane)
        return gate

    # ── the taxonomy and the universe ────────────────────────────────────────────────────────────
    def _due(self, rec: dict | None, done_key: str, now: float) -> bool:
        """A weekly reference job: due a week after it was done, and never sooner than RETRY_*_S after it was
        last tried (its requests to Wikipedia and Nasdaq Trader are not the Alpaca budget's: retried each round,
        a refusal was asked again ~1,000 times in a minute)."""
        rec = rec or {}
        done = rec.get(done_key)
        if now - rec.get("tried_ts", -1e18) < (self.RETRY_FIRST_S if done is None else self.RETRY_S):
            return False
        return done is None or now - done > WEEK

    @staticmethod
    def _refresh_ok(rec: dict | None, done_key: str, now: float) -> bool:
        """A refresh runs outside the US day session (04:00-20:30 New York on a trading day: it starts today's
        book again), or once it is two weeks old."""
        done = (rec or {}).get(done_key)
        if done is None or now - done > 2 * WEEK:
            return True
        d = clock.at(now, clock.NY)
        hm = d.hour * 60 + d.minute
        return not (clock.is_us_trading_day(d.date()) and 4 * 60 <= hm < 20 * 60 + 30)

    def fallback(self) -> bool:
        """No GICS from Wikipedia to classify with (no contact, Wikipedia refusing, or not asked for): the sectors
        without a contact (sectors.py)."""
        return not (self.taxonomy or {}).get("stocks")

    def _taxonomy_in_use(self, symbols: list[str]) -> dict | None:
        if not self.fallback():
            return self.taxonomy
        return SX.taxonomy(symbols, (self.ssga or {}).get("members") or {}, (self.finnhub or {}).get("profiles") or {})

    def _taxonomy_out(self) -> dict:
        """The payloads' taxonomy: its source, and without GICS what a contact is and what it is for."""
        if not self.fallback():
            t = self.taxonomy or {}
            out = {"id": "gics-wikipedia", "as_of": t.get("as_of")}
            if t.get("review"):                     # (a refresh the checks rejected: the last good one is in use)
                out["review"] = ("An update of the classification was held for review (the last good one is in use): "
                                 + str(t.get("review_reason") or "it failed a check"))
            return out
        contact = str(self.s.get("contact") or "").strip()
        prompt = ("Sectors are approximate: the S&P 500's from the SPDR sector funds' holdings, the other stocks' from "
                  "Finnhub's industry, each sector's stocks grouped by that industry (no GICS industries below them). "
                  + ("Wikipedia has not answered yet: GICS from it once it does." if contact else
                     "For GICS from Wikipedia, set [us_market] contact in moneyflow.local.toml to an email address or a "
                     "web page of yours: it is sent only to Wikipedia (wikipedia.org), in the User-Agent of the view's "
                     "few requests a week, as Wikimedia's policy asks of automated clients. It is never filled in for "
                     "you. ")
                  + SX.CONTACT_DIFF_TEXT)
        return {"id": "sectors-approx", "as_of": (self.ssga or {}).get("as_of"), "prompt": prompt,
                "with_contact": SX.CONTACT_DIFF}

    def _due_taxonomy(self, now: float) -> bool:
        rec = self.taxonomy or {}
        if (not str(self.s.get("contact") or "").strip() and not rec.get("fetched_ts")
                and now - rec.get("tried_ts", -1e18) < 86400.0):
            return False                            # (without a contact, Wikipedia refuses: asked once a day, not
        return "gics_wikipedia" in self.s["classification"] and self._due(self.taxonomy, "fetched_ts", now)  # every 10 min)

    def _due_sectors(self, now: float) -> bool:
        return self.fallback() and self._due(self.ssga, "fetched_ts", now)

    async def _job_sectors(self, now: float) -> None:
        """The SPDR sector funds' members (11 small downloads a week), for the sectors without a contact."""
        self.detail = "fetching the sector funds' holdings (no contact: approximate sectors)"
        try:
            members = await SX.fetch_members(self.host.session, self.user_agent(contact=False))   # (no contact)
            self.ssga = {"members": members, "fetched_ts": now, "as_of": _iso(now)[:10], "tried_ts": now}
            self._regroup = True                    # (re-grouped next round)
        except Exception as e:  # noqa: BLE001 - tried again later; the crosswalk places the stocks meanwhile
            self._err("sector funds (SSGA)", e)
            self.ssga = {**(self.ssga or {}), "tried_ts": now}
        await self.off(store.write_json, self.base / "ssga.json", self.ssga)

    def user_agent(self, contact: bool = True) -> str:
        """For Wikimedia (its robot policy asks for an identifying User-Agent): the client, the library, and the
        user's own contact only if they set one ([us_market] contact; never filled in automatically). The contact
        goes to Wikipedia only: `contact=False` for any other site (the sector funds' holdings, State Street's)."""
        import aiohttp
        from .. import __version__
        c = (self.s.get("contact") or "").strip() if contact else ""
        return (f"moneyflow/{__version__} (Money Flow Map US stocks view; personal use{'; ' + c if c else ''}) "
                f"aiohttp/{aiohttp.__version__}")

    async def _job_taxonomy(self, now: float) -> None:
        self.detail = "fetching the classification (Wikipedia)"
        ua = self.user_agent()
        try:
            old = self.taxonomy or {}
            revids = await tx.revisions(self.host.session, ua)
            if old.get("fetched_ts") and old.get("revids") == revids and all(revids.values()):
                # (no page changed: nothing to download or build again; a rejected one waits for a new revision)
                self.taxonomy = {**old, "fetched_ts": now if not old.get("review") else old["fetched_ts"],
                                 "tried_ts": now, "checked_ts": now}
            else:
                html, revids = await tx.fetch(self.host.session, None, ua, revids)
                built = await self.off(tx.build, html, self.taxonomy)
                built.update(fetched_ts=now, as_of=_iso(now)[:10], revids=revids, tried_ts=now)
                self.taxonomy = built
        except tx.Invalid as e:
            self._err("taxonomy (the last good one is kept)", e)
            self.taxonomy = {**(self.taxonomy or {}), "tried_ts": now, "review": True, "revids": revids,
                             "review_reason": str(e)[:200]}
        except Exception as e:  # noqa: BLE001 - the network, a refusal: tried again later (stocks Unclassified meanwhile)
            hint = (" (Wikimedia asks for a contact in the User-Agent: [us_market] contact in moneyflow.local.toml)"
                    if "403" in str(e) and not (self.s.get("contact") or "").strip() else "")
            self._err("taxonomy" + hint, e)
            self.taxonomy = {**(self.taxonomy or {}), "tried_ts": now}
        await self.off(store.write_json, self.base / "taxonomy.json", self.taxonomy)
        if self.taxonomy.get("fetched_ts") == now:
            self._regroup = True                    # (re-grouped next round: the same stocks keep today's book)

    async def _job_listing(self, now: float) -> bool:
        """Once a trade date: the symbol directory (2 small files) against the universe. A stock missing from it (a
        ticker change, a delisting) is not asked any more (its buckets unknown, not 'did not trade' at $0) and the
        ranking is asked again outside the US day session (the new ticker joins then)."""
        td = sessions.current_trade_date(now).isoformat()
        if self._listing_for == td or now - self._listing_tried < self.RETRY_FIRST_S:
            return False
        self._listing_tried = now
        try:
            listed = {c["symbol"] for c in U.parse(*await reference.directory(self.host.session))}
        except Exception as e:  # noqa: BLE001 - tried again in 10 minutes
            self._err("symbol directory", e)
            return True
        self._listing_for = td
        gone = [s for s in self.symbols if s not in listed]
        if gone and len(gone) < 0.1 * max(1, len(self.symbols)):       # (a broken file is not 150 delistings)
            for s in gone:
                self.quarantine[s] = f"not listed on {td}"
            self.universe = {**(self.universe or {}), "stale": True}
            self._err("symbol directory", RuntimeError(f"not listed today: {', '.join(gone[:10])}"
                                                       f"{' and more' if len(gone) > 10 else ''} (the ranking again tonight)"))
        return True

    def _due_universe(self, now: float) -> bool:
        """Weekly; or, a member gone from the symbol directory (`stale`), tonight, never sooner than RETRY_S after
        the last try (a failing re-rank was asked every round, about once a second at night)."""
        u = self.universe or {}
        if u.get("stale") and now - u.get("tried_ts", -1e18) >= self.RETRY_S:
            return True
        return self._due(u, "ranked_ts", now)

    async def _job_universe(self, now: float) -> None:
        """The symbol directory ranked by its last 20 completed sessions' dollars traded (SIP daily bars ending
        before the current trade date: never a partial day). The last bar's close is each stock's anchor until
        history has the session itself."""
        self.detail = "ranking the universe (20 sessions of daily bars)"
        try:
            cands = U.parse(*await reference.directory(self.host.session))
            listed = {c["symbol"] for c in cands}
            sp500 = ({s for s, v in ((self.taxonomy or {}).get("stocks") or {}).items() if v.get("index") == "sp500"}
                     or set((self.ssga or {}).get("members") or {}))      # (without GICS: the sector funds' members)
            # only the directory's stocks: one gone from it (a delisting Alpaca still has a month of bars for) was
            # kept by the ranking, and the next day's directory check asked for a re-rank every night
            sp500 &= listed
            syms = sorted(listed)
            td = sessions.current_trade_date(now)
            end = bvc.day_start(td) - 4 * 3600 - 1             # 23:59:59 New York before the current trade date
            daily, bad, failed = await A.bars(self.host.session, self.host.keys, syms, timeframe="1Day", feed="sip",
                                              start=_z(now - 45 * 86400), end=_z(end), adjustment="split",
                                              gate=self._bars("reference"), note=self.budget.note_headers)
            if failed:                      # (not a ranking: every chunk failing saved an empty universe as ranked)
                raise RuntimeError(f"the daily bars of {len(failed)} of {len(syms)} symbols failed (the last ranking kept)")
            def rank():                     # (in the worker: ~5,000 symbols' daily bars)
                ranked = U.dollar_volumes(daily)
                sel = U.select(ranked, self.s["universe_size"], sp500, self.universe)
                info = {}
                names = {c["symbol"]: c for c in cands}
                for s in sel["symbols"]:
                    r = ranked.get(s, {})
                    bars = daily.get(s) or []
                    rets = [math.log(b["c"] / a["c"]) for a, b in zip(bars, bars[1:]) if a["c"] > 0 and b["c"] > 0]
                    info[s] = {"name": (names.get(s) or {}).get("name", s), "exchange": (names.get(s) or {}).get("exchange"),
                               "adv20": r.get("adv20", 0.0), "prev_close": r.get("prev_close"),
                               "sigma_daily": stats.robust_rms(rets) if len(rets) >= 5 else None,
                               "new": s in sel["new"]}
                last = [clock.at(clock.parse_iso(bs[-1]["t"]), clock.NY).date() for bs in daily.values() if bs]
                return sel, info, last
            sel, info, last = await self.off(rank)
            daily = None
            self.universe = {"ranked_ts": now, "as_of": _iso(now)[:10], "symbols": sel["symbols"],
                             "strikes": sel["strikes"], "info": info, "candidates": len(cands), "tried_ts": now,
                             "quarantined": bad, "prev_close_date": max(last).isoformat() if last else None}
            self._regroup = True
        except (A.AuthRefused, A.RateLimited):
            raise
        except Exception as e:  # noqa: BLE001
            self._err("universe", e)
            self.universe = {**(self.universe or {}), "tried_ts": now}
        await self.off(store.write_json, self.base / "universe.json", self.universe)

    async def _setup(self) -> None:
        """The tree and each stock's row, from the universe and the taxonomy (and the overrides). The same stocks
        under a new classification keep today's book, re-grouped; a new universe starts it again."""
        u = self.universe or {}
        symbols = list(u.get("symbols") or [])
        info = u.get("info") or {}
        overrides = tx.read_overrides(Path(self.host.data_dir) / "us" / "overrides.csv")   # (the user's own)

        def classify():                     # (in the worker: the peers' votes over 1,500 stocks, the tree)
            tax = self._taxonomy_in_use(symbols)
            cls = tx.classify(symbols, tax, overrides, self._approx(symbols, overrides))
            return cls, T.Tree(tx.names(tax), [cls[s]["code"] for s in symbols])
        cls, tree = await self.off(classify)
        keep = self.book is not None and symbols == self.symbols
        book = (await self.off(self.book.regroup, tree)) if keep else None
        if not keep:
            self._stop_backfill()                   # (history's files hold stocks, not groups: a regroup keeps it)
        if not keep:
            self._pending_checked = 0.0             # (new stocks: history's later stages checked at once)

        def install():                      # (in the worker: a read sees the old tree or the new one, whole)
            n = len(symbols)
            self.symbols, self.info, self.cls, self.tree = symbols, info, cls, tree
            self.sym_index = {s: i for i, s in enumerate(symbols)}
            self._tree_gen += 1
            self.s5 = [((info.get(s) or {}).get("sigma_daily") or 0.02) / math.sqrt(78) for s in symbols]
            if not keep:
                self.prev_close = [float((info.get(s) or {}).get("prev_close") or NAN) for s in symbols]
                self.anchor_date = _date(u.get("prev_close_date"))
                self.iex_a, self.iex_b = [0.0] * n, [0.0] * n
                self.hour, self.day_scale = {}, {}               # (by stock and sector: both are new)
                self._apply_priors(store.read_json(self.base / "iex_priors.json"))
            self._weigh()
            self.book = book
            if self.hour:
                self._rescale()                                  # (the same stocks in other sectors)
            self.past, self._past_key = None, None
            self.tables, self._tables_stale = None, True
            self.night.regroup(tree, keep)
        await self.off(install)
        self.bump()

    def _weigh(self) -> None:
        """Each stock's index weight: its cap (Finnhub's shares x the ranking's close) where the labels have it, else
        its dollars traded. A share count or a close from before a split is put on today's scale (a 4:1 split's
        cap read a quarter for up to a month)."""
        symbols, info = self.symbols, self.info
        adv = [float((info.get(s) or {}).get("adv20") or 0.0) for s in symbols]
        fh = self.finnhub or {}
        prof = fh.get("profiles") or {}
        if prof and ({"peers", "finnhub_label"} & set(self.s["classification"])):
            today = sessions.current_trade_date(self.host.now())
            ranked = (self.universe or {}).get("ranked_ts")
            pts = fh.get("profiles_ts") or {}
            pc, prof2 = [], dict(prof)
            for s in symbols:
                c = float((info.get(s) or {}).get("prev_close") or NAN)
                pc.append(c / self.splits.since(s, ranked, today))
                p = prof.get(s)
                f = self.splits.since(s, pts.get(s), today)
                if p and p.get("shares") and f != 1.0:
                    prof2[s] = {**p, "shares": p["shares"] * f}
            self.weights, self.cap_real = LB.weights(LB.caps(symbols, prof2, pc, adv), adv)
        else:
            self.weights, self.cap_real = adv, [False] * len(symbols)

    async def _job_splits(self, now: float) -> bool:
        """Alpaca's splits with an ex-date in the last LOOKBACK_DAYS, once per trade date (a request, rarely two):
        the day files read on today's scale, a split stock's daily bars fetched again, the cap weights."""
        meta = self._splits_meta
        td = self.book.date
        if meta.get("for") == td.isoformat() or now - meta.get("tried_ts", -1e18) < self.RETRY_FIRST_S:
            return False
        meta["tried_ts"] = now
        self.detail = "splits (corporate actions)"
        rows, token = [], None
        try:
            for _ in range(10):
                await self._gate("reference")
                j, rl, _n = await A.get(self.host.session, SP.PATH,
                                        {"types": SP.TYPES, "start": (td - dt.timedelta(days=SP.LOOKBACK_DAYS)).isoformat(),
                                         "end": td.isoformat(), "limit": 1000, "page_token": token}, self.host.keys)
                self.budget.note_headers(rl)
                rows += SP.parse(j)
                token = j.get("next_page_token") if isinstance(j, dict) else None
                if not token:
                    break
        except A.RateLimited:
            raise
        except A.AuthRefused as e:      # (refused for this endpoint alone, a plan without it: once a trade date)
            meta["for"] = td.isoformat()
            self._err("splits", e)
            await self.off(store.write_json, self.base / "splits.json", meta)
            return True
        except Exception as e:  # noqa: BLE001 - again in 10 minutes (the last list stays meanwhile)
            self._err("splits", e)
            await self.off(store.write_json, self.base / "splits.json", meta)
            return True
        new = SP.Splits(rows)
        mine = set(self.sym_index)
        changed = any(new.by_sym.get(s) != self.splits.by_sym.get(s) for s in mine & (set(new.by_sym) | set(self.splits.by_sym)))
        meta.update({"rows": rows, "fetched_ts": now, "for": td.isoformat()})
        self.splits = new
        await self.off(store.write_json, self.base / "splits.json", meta)
        if changed:
            self._splits_gen += 1
            self._weigh()
            self._tables_stale = True
            self.past, self._past_key = None, None
        self.bump()
        return True

    def _read_day(self, path: Path, d: dt.date) -> tuple[dict, dict]:
        """A day file on today's scale: its prices divided by each split after its session that its fetch came
        before (store.read_day: Corrupt is raised). A file from before `fetched_ts`: its time written. Its closing
        prices are the official ones once the daily bars have its session (the next morning)."""
        head, cols = store.read_day(path)
        fetched = head.get("fetched_ts")
        if fetched is None:
            try:
                fetched = Path(path).stat().st_mtime
            except OSError:
                fetched = None
        today = self.book.date if self.book is not None else sessions.current_trade_date(self.host.now())
        SP.adjust(head, cols, d, fetched, self.splits, today)
        got = self._official_of(d)
        if got is not None:
            _official(head, cols, d, *got[1:])
        return head, cols

    def _daily_time(self) -> int | None:
        try:
            return DY.path(self.base).stat().st_mtime_ns
        except OSError:
            return None

    def _official_of(self, d: dt.date) -> tuple | None:
        """(a checksum, {symbol: column}, closes): the daily bars' official closes of session `d`; None while they do
        not have it. (In the worker: a new file is read here.)"""
        m = self._daily_time()
        if self._closes_of is None or self._closes_of[0] != m:
            self._closes_of = (m, *(DY.closes(self.base) if m is not None else ({}, {})))
        _, ix, rows = self._closes_of
        row = rows.get(d.isoformat())
        return None if row is None else (row[0], ix, row[1])

    # ── today's book ─────────────────────────────────────────────────────────────────────────────
    async def _ensure_book(self, td: dt.date) -> None:
        bk = self.book
        if bk is not None and bk.date == td:
            return
        if bk is not None and bk.date < td and bk.date not in self.closed_out:
            # a missed close-out: written only when the confirmed lane covered the whole day (an unfinished one,
            # from a run that started late, would stand for the session: history fetches its regular session)
            if self.confirmed_k is not None and self.confirmed_k >= bvc.late_end_k(bk.date):
                await self.off(self._write_day, bk, list(self.symbols))
                await self.off(self.etf.write_day)
        await self.off(self.etf.ensure_book, td)
        new = B.TodayBook(td, self.tree, len(self.symbols))
        path = store.day_path(self.base, td)
        if path.exists():
            try:
                head, cols = await self.off(store.read_day, path)
                await self.off(_load_day_into, new, head, cols, dict(self.sym_index))
                self.closed_out.add(td)
            except store.Corrupt as e:
                self._err("day file", e)
        def swap():
            self.book, self.confirmed_k, self.tail = new, None, {}
            self.hour, self.day_scale = {}, {}
            self.official_for, self._official_next = None, 0.0
            self.live_cov = self.live_next_min = self.live_through = None
            self._tables_stale = True       # (a new trade date: the tables and the anchors from its day files)
        await self.off(swap)
        self.next_confirmed = 0.0
        self.bump()

    def _apply_sip(self, bars: dict, k_lo: int, k_hi: int) -> None:
        """The confirmed lane's SIP bars into today's book, the nowcast learning from them first: each bucket's
        IEX dollars (the live lane's tail) against SIP's."""
        bk = self.book
        acc: dict[int, dict[int, list]] = {}        # bucket -> group (the market, a sector) -> [estimate, SIP]
        hour: dict[int, dict[int, tuple]] = {}      # bucket -> {stock: (IEX dollars, SIP's)}
        for sym, bs in bars.items():
            i = self.sym_index.get(sym)
            if i is None:
                continue
            for b in bs:
                k = bvc.bucket_of(clock.parse_iso(b["t"]), bk.date)
                if k is None or not (k_lo <= k < k_hi):
                    continue
                d = b["v"] * b["vw"]
                # only a bucket the live lane held whole (a part of one pulled the share down), and not 09:30's: IEX
                # takes no part in the listing exchanges' auctions (the closing one's bucket is never the lane's)
                if not self._held(bk, k):
                    continue
                iex = sum(v[2] for v in (self.tail.get((i, k)) or {}).values())
                if d > 0 and k > bvc.REG_OPEN_K:
                    hour.setdefault(k, {})[i] = (iex, d)
                    if iex > 0:
                        self.iex_a[i] += iex
                        self.iex_b[i] += d
                if d > 0:
                    est = bk.gross[k][i] if bk.state[k][i] == B.EST else 0.0
                    for g in (0, self.tree.anc[i][1]):
                        a = acc.setdefault(k, {}).setdefault(g, [0.0, 0.0])
                        a[0] += est
                        a[1] += d
        # the nowcast's error as the screen shows it: a group's estimate (its members' IEX dollars over their IEX
        # shares, those without an IEX print counting 0) against the group's SIP dollars, each whole bucket the
        # live lane saw from its start
        for k, gs in acc.items():
            for g, (e, s_) in gs.items():
                if s_ > 0 and e > 0:
                    (self.nowcast_err if g == 0 else self.nowcast_err_sec).append(abs(e - s_) / s_)
        self._keep_hour(hour)
        fill_sip(bk, bars, k_lo, k_hi, self.sym_index, self.symbols, self.s5, self.u, set(self.quarantine))
        self.tail = {key: v for key, v in self.tail.items() if key[1] >= k_hi}

    def _held(self, bk: B.TodayBook, k: int) -> bool:
        """Whether the live lane held bucket k whole."""
        cov = self.live_cov
        return cov is not None and cov[0] <= bvc.bucket_start(bk.date, k) and bvc.bucket_start(bk.date, k + 1) <= cov[1]

    def _keep_hour(self, hour: dict[int, dict[int, tuple]]) -> None:
        """The last hour's confirmed buckets, each once: one read again for late prints has no IEX minutes left."""
        for k, x in hour.items():
            if k not in self.hour and any(iex > 0 for iex, _ in x.values()):
                self.hour[k] = x
        for k in sorted(self.hour)[:-HOUR_BUCKETS]:
            del self.hour[k]
        self._rescale()

    def _rescale(self) -> None:
        """How far today is from the learned IEX shares, by sector: the last hour's SIP dollars over its estimate, the
        market's drawn to 1 by one usual 5 minutes, a sector's to the market's by three. IEX's share is not the same
        every day: 4.2% on Christmas Eve 2026 against 5.6% in the sessions before, each live dollar 20% too low."""
        est: dict[int, float] = {}
        sip: dict[int, float] = {}
        usual: dict[int, float] = {}
        s_mkt = self.iex_market()
        hour = [(x, close_rise(k, self.book.auction_k)) for k, x in self.hour.items()]
        for i, s in enumerate(self.symbols):
            g, mine = self.tree.anc[i][1], [(x[i][0] / rise, x[i][1]) for x, rise in hour if i in x]
            est[g] = est.get(g, 0.0) + sum(iex for iex, _ in mine) / self.iex_share(i, s_mkt)
            sip[g] = sip.get(g, 0.0) + sum(d for _, d in mine)
            usual[g] = usual.get(g, 0.0) + ((self.info.get(s) or {}).get("adv20") or 0.0) / 78.0
        t = max(1.0, sum(usual.values()))
        f = (sum(sip.values()) + t) / (sum(est.values()) + t)
        self.day_scale = {g: (sip[g] + 3.0 * u * f) / (est[g] + 3.0 * u) if est[g] + u > 0 else f for g, u in usual.items()}

    async def _ask_hour(self, bk: B.TodayBook) -> None:
        """The live lane's first round (the tab opened, or back after a break): IEX's 5-minute bars of the last hour
        confirmed, once, so that today's own share is known from the start and not 20 minutes later."""
        lo, hi = max(bvc.REG_OPEN_K + 1, self.confirmed_k - HOUR_BUCKETS), min(self.confirmed_k, bk.auction_k)
        if lo >= hi or self.confirmed_k >= bk.auction_k or any(k in self.hour for k in range(hi - 4, hi)):
            return                                  # (not after the close: nothing regular is left to estimate)
        try:
            bars, _, failed = await A.bars(self.host.session, self.host.keys, self._asked(), timeframe="5Min", feed="iex",
                                           start=_z(bvc.bucket_start(bk.date, lo)), end=_z(bvc.bucket_start(bk.date, hi) - 1),
                                           gate=self._bars("live"), note=self.budget.note_headers)
        except (A.AuthRefused, A.RateLimited):
            raise
        except Exception as e:  # noqa: BLE001 - (without it the estimate is as good as the learned shares)
            self._err("today's IEX share", e)
            return
        if bk is not self.book:
            return

        def match():
            iex, lost, hour = {}, set(failed), {}
            for sym, bs in bars.items():
                for b in bs:
                    iex[(sym, bvc.bucket_of(clock.parse_iso(b["t"]), bk.date))] = b["v"] * b["vw"]
            for i, sym in enumerate(self.symbols):
                for k in range(lo, hi):
                    if sym not in lost and bk.state[k][i] == B.SIP and bk.gross[k][i] > 0:
                        hour.setdefault(k, {})[i] = (iex.get((sym, k), 0.0), bk.gross[k][i])
            self._keep_hour(hour)
        await self.off(match)

    @staticmethod
    def _m0(bk: B.TodayBook) -> int:
        return int(bvc.day_start(bk.date) // 60)

    def _write_day(self, bk: B.TodayBook, symbols: list[str]) -> None:
        # (a whole day: 04:00-20:00; its bars were fetched on its own trade date, before the next one's 04:00)
        nxt = bvc.day_start(bk.date + dt.timedelta(days=1)) - 1
        store.write_day(self.base, bk.date, symbols, _day_cols(bk), ext=True, fetched_ts=min(self.host.now(), nxt))
        self.closed_out.add(bk.date)
        store.prune(self.base, self.s["history_sessions"] + 6)

    # ── history (a task beside the rounds) ───────────────────────────────────────────────────────
    def _history_dates(self, today: dt.date) -> list[dt.date]:
        """The sessions history holds, newest first: `history_sessions`, and one more before them, whose close
        anchors the oldest's returns (a session's return is from the previous session's close)."""
        out, d = [], today - dt.timedelta(days=1)
        while len(out) < self.s["history_sessions"] + 1:
            if clock.is_us_trading_day(d):
                out.append(d)
            d -= dt.timedelta(days=1)
        return out

    def _history_todo(self) -> tuple[list[dt.date], int]:
        have = set(store.days_on_disk(self.base))
        want = self._history_dates(self.book.date)
        return [d for d in want if d not in have], len(want)

    def _ensure_backfill(self, now: float) -> None:
        t = self._backfill_task
        if t is not None and not t.done():
            return
        todo, n = self._history_todo()
        self.backfill.update(done=n - len(todo), of=n)
        if not todo:
            if self.backfill["state"] == "done" and now - self._pending_checked < 300.0:
                return                                  # (the later stages checked within 5 minutes)
            self._pending_checked = now
            if not self._later_pending():               # the funds' sessions, the extended hours, the priors:
                self.backfill.update(state="done", session=None)        # their own work, history complete or not
                return
        if now < self._backfill_after:
            self.backfill["state"] = "waiting"
            return
        self.backfill["state"] = "running"
        self._backfill_task = asyncio.get_running_loop().create_task(self._backfill(), name="us_market history")

    def _members_todo(self) -> list[tuple[dt.date, list[str]]]:
        """History's sessions whose day file lacks stocks of the universe (new members since it was written), each
        with the stocks it lacks (not those Alpaca refused)."""
        out = []
        want = [s for s in self.symbols if s not in self.quarantine]
        for d in self._history_dates(self.book.date):
            h = store.read_head(store.day_path(self.base, d))
            if h is None:
                continue
            have = set(h.get("symbols") or [])
            miss = [s for s in want if s not in have]
            if miss:
                out.append((d, miss))
        return out

    async def _member_session(self, d: dt.date, miss: list[str], snap) -> bool:
        """A history session's day file given the stocks it lacks: their regular session's SIP bars merged in (a
        new member had no rvol or z for a month, and its groups' history left it out)."""
        tree, symbols, sym_index, s5, u, _ = snap
        path = store.day_path(self.base, d)
        try:
            head, cols = await self.off(store.read_day, path)
        except store.Corrupt:
            return True                                     # (set aside: history fetches the session again)
        k0, k1 = bvc.REG_OPEN_K, bvc.regular_close_k(d) + 1
        bars, bad, failed = await A.bars(self.host.session, self.host.keys, miss, timeframe="5Min", feed="sip",
                                         start=_z(bvc.bucket_start(d, k0)), end=_z(bvc.bucket_start(d, k1) - 1),
                                         adjustment="split", gate=self._bars("backfill"), note=self.budget.note_headers)
        for s in bad:
            self.quarantine[s] = d.isoformat()
        if failed:
            return False
        quarantined, fetched = set(self.quarantine), self.host.now()

        def build():
            syms = list(head["symbols"]) + [s for s in miss if s not in head["symbols"]]
            ix = {s: j for j, s in enumerate(syms)}
            bk = B.TodayBook(d, tree, len(syms), sums=False)
            _load_day_into(bk, head, cols, ix)
            s5x = [s5[sym_index[s]] if s in sym_index else 0.02 / math.sqrt(78) for s in syms]
            fill_sip(bk, {s: b for s, b in bars.items() if s in set(miss)}, k0, k1, ix, syms, s5x, u, quarantined)
            by = {**(head.get("fetched_by") or {}), **{s: round(fetched, 3) for s in miss}}
            store.write_day(self.base, d, syms, _day_cols(bk), ext=bool(head.get("ext")),
                            fetched_ts=head.get("fetched_ts") or path.stat().st_mtime, fetched_by=by)
        await self.off(build)
        return True

    def _later_pending(self) -> bool:
        """History's later stages with work left: new members' sessions, the funds' sessions, the extended hours,
        the night sessions, the IEX priors."""
        dates = self._history_dates(self.book.date)
        if self._members_todo():
            return True
        if self.etf.missing(dates):
            return True
        if self.s.get("history_ext_hours", True) and self._ext_todo():
            return True
        if self.night.missing(self.host.now()):
            return True
        have = set(self._priors().get("dates") or [])
        return any(d.isoformat() not in have for d in dates[:PRIOR_SESSIONS])

    def _stop_backfill(self) -> None:
        t, self._backfill_task = self._backfill_task, None
        for t in (t, self._signed_task):
            if t is not None and not t.done():
                t.cancel()
        if self.backfill["state"] == "running":
            self.backfill["state"] = "idle"

    async def _backfill(self) -> None:
        """History, newest session first, one day file each, until it is all in. A failed session stops it for
        BACKFILL_RETRY_S; a new tree (the classification or the universe) cancels it."""
        snap = (self.tree, list(self.symbols), dict(self.sym_index), list(self.s5), list(self.u), self._tree_gen)
        try:
            while True:
                if self.book is None or self.symbols != snap[1]:
                    return
                todo, n = self._history_todo()
                self.backfill.update(done=n - len(todo), of=n)
                if not todo:
                    for d, miss in self._members_todo():                                 # (new members: a request a session)
                        self.backfill["session"] = f"new stocks {d.isoformat()}"
                        if not await self._member_session(d, miss, snap):
                            raise OSError(f"the new stocks of {d} failed")
                        self._tables_stale = True
                        self._kick()
                    for d in self.etf.missing(self._history_dates(self.book.date)):      # (1-2 requests a session)
                        self.backfill["session"] = f"funds {d.isoformat()}"
                        await self.etf.backfill_session(self._etf_bars, d)
                    for d in self.night.missing(self.host.now()):                        # (2-3 requests a night)
                        self.backfill["session"] = f"night {d.isoformat()}"
                        if not await self.night.backfill(d, snap):
                            raise OSError(f"the night session of {d} failed")
                        self._kick()
                    if self.s.get("history_ext_hours", True):
                        for d in self._ext_todo():
                            self.backfill["session"] = f"extended hours {d.isoformat()}"
                            if not await self._ext_session(d, snap):
                                raise OSError(f"the extended hours of {d} failed")
                            self._tables_stale = True
                            self._kick()
                    await self._iex_priors(snap)
                    if self.etf.tables is None or len(self.etf.tables) < len(self._history_dates(self.book.date)):
                        self._tables_stale = True
                    self.backfill.update(state="done", session=None)
                    self._kick()
                    return
                d = todo[0]
                self.backfill["session"] = d.isoformat()
                if not await self._history_session(d, snap):
                    self.backfill["state"] = "waiting"
                    self._backfill_after = self.host.now() + BACKFILL_RETRY_S
                    return
                self._tables_stale = True
                self._kick()
        except asyncio.CancelledError:
            raise
        except A.AuthRefused as e:
            self._refused(e)
        except Exception as e:  # noqa: BLE001 - the network, a 429: again later (the lanes go on meanwhile)
            if isinstance(e, A.RateLimited):
                self.budget.note_429(e.retry_after)
            self._err("history", e)
            self.backfill["state"] = "waiting"
            self._backfill_after = self.host.now() + BACKFILL_RETRY_S

    async def _history_session(self, d: dt.date, snap) -> bool:
        """One regular session (09:30 to the close, the auction included) of SIP 5-minute bars into its day file."""
        tree, symbols, sym_index, s5, u, _ = snap
        k0, k1 = bvc.REG_OPEN_K, bvc.regular_close_k(d) + 1
        asked = [s for s in symbols if s not in self.quarantine]
        bars, bad, failed = await A.bars(self.host.session, self.host.keys, asked, timeframe="5Min", feed="sip",
                                         start=_z(bvc.bucket_start(d, k0)), end=_z(bvc.bucket_start(d, k1) - 1),
                                         adjustment="split", gate=self._bars("backfill"), note=self.budget.note_headers)
        for s in bad:
            self.quarantine[s] = d.isoformat()
        if failed:
            self._err("history", RuntimeError(f"{len(failed)} symbols failed for {d}"))
            return False
        quarantined = set(self.quarantine)
        fetched = self.host.now()

        def build():
            bk = B.TodayBook(d, tree, len(symbols), sums=False)
            fill_sip(bk, bars, k0, k1, sym_index, symbols, s5, u, quarantined)
            store.write_day(self.base, d, symbols, _day_cols(bk), fetched_ts=fetched)
            store.prune(self.base, self.s["history_sessions"] + 6)
        await self.off(build)
        return True

    def _ext_todo(self) -> list[dt.date]:
        """History's newest EXT_SESSIONS sessions whose day file lacks the pre- and post-market."""
        out = []
        for d in self._history_dates(self.book.date)[:EXT_SESSIONS]:
            h = store.read_head(store.day_path(self.base, d))
            if h is not None and not h.get("ext"):
                out.append(d)
        return out

    async def _ext_session(self, d: dt.date, snap) -> bool:
        """A history session's pre-market (04:00-09:30) and post-market (from 16:05) merged into its day file."""
        tree, symbols, sym_index, s5, u, _ = snap
        path = store.day_path(self.base, d)
        try:
            head, cols = await self.off(store.read_day, path)
            fetched = head.get("fetched_ts") or path.stat().st_mtime    # (its regular session's: kept)
        except (store.Corrupt, OSError):
            return True                                     # (set aside: history fetches the session again)
        close, late = bvc.regular_close_k(d) + 1, bvc.late_end_k(d)
        asked = [s for s in symbols if s not in self.quarantine]
        got = []
        # the file's prices are on its fetches' scale (fetched_ts, fetched_by): bars fetched after a split's ex-date
        # come adjusted for it and are put back on that scale (read on today's, they were divided twice)
        now, by = self.host.now(), head.get("fetched_by") or {}
        td = sessions.current_trade_date(now)
        ratio = ({s: self.splits.factor(s, d, by.get(s, fetched), td) / self.splits.factor(s, d, now, td)
                  for s in asked if s in self.splits.by_sym} if self.splits else {})
        for k_lo, k_hi in ((0, bvc.REG_OPEN_K), (close, late)):
            bars, bad, failed = await A.bars(self.host.session, self.host.keys, asked, timeframe="5Min", feed="sip",
                                             start=_z(bvc.bucket_start(d, k_lo)), end=_z(bvc.bucket_start(d, k_hi) - 1),
                                             adjustment="split", gate=self._bars("backfill"),
                                             note=self.budget.note_headers)
            for s in bad:
                self.quarantine[s] = d.isoformat()
            if failed:
                return False
            _rebase(bars, ratio)
            got.append((bars, k_lo, k_hi))
        quarantined = set(self.quarantine)

        def build():
            bk = B.TodayBook(d, tree, len(symbols), sums=False)
            _load_day_into(bk, head, cols, sym_index)
            for bars, k_lo, k_hi in got:
                fill_sip(bk, bars, k_lo, k_hi, sym_index, symbols, s5, u, quarantined)
            store.write_day(self.base, d, symbols, _day_cols(bk), ext=True, fetched_ts=fetched, fetched_by=by or None)
        await self.off(build)
        return True

    def _priors(self) -> dict:
        """iex_priors.json, where it has the funds' shares too (one from before that is asked for again, once)."""
        pri = store.read_json(self.base / "iex_priors.json") or {}
        return pri if pri.get("funds") else {}

    async def _iex_priors(self, snap) -> None:
        """Each stock's and sector fund's IEX share before the live lane has matched anything: the newest
        PRIOR_SESSIONS sessions' IEX 5-minute bars against SIP's (the day files), bucket by bucket where both traded;
        kept in iex_priors.json (a restart keeps them) and added into the nowcast's counts."""
        tree, symbols, sym_index, s5, u, _ = snap
        pri = self._priors()
        dates = [d for d in self._history_dates(self.book.date)[:PRIOR_SESSIONS] if d.isoformat() not in (pri.get("dates") or [])]
        if not dates:
            return
        a, b = dict(pri.get("a") or {}), dict(pri.get("b") or {})
        for d in dates:
            self.backfill["session"] = f"IEX priors {d.isoformat()}"
            k0, k1 = bvc.REG_OPEN_K, bvc.regular_close_k(d)              # (IEX runs no closing auction)
            bars, bad, failed = await A.bars(self.host.session, self.host.keys,
                                             [s for s in symbols if s not in self.quarantine] + self._etf_asked(),
                                             timeframe="5Min", feed="iex", start=_z(bvc.bucket_start(d, k0)),
                                             end=_z(bvc.bucket_start(d, k1) - 1), gate=self._bars("backfill"),
                                             note=self.budget.note_headers)
            if failed:
                raise OSError(f"IEX priors for {d}: {len(failed)} symbols failed")
            def match(d=d, k0=k0, k1=k1, bars=bars):        # (in the worker: ~118,000 bars a session)
                files = [store.day_path(self.base, d), store.day_path(self.etf.base, d)]
                for head, cols in [store.read_day(p) for p in files if p == files[0] or p.exists()]:
                    for j, sym in enumerate(head["symbols"]):
                        for bar in bars.get(sym) or ():
                            k = bvc.bucket_of(clock.parse_iso(bar["t"]), d)
                            if k is None or not (k0 <= k < k1):
                                continue
                            sip = cols["gross"][k][j]
                            iex = bar["v"] * bar["vw"]
                            if sip == sip and sip > 0 and iex > 0:
                                a[sym] = a.get(sym, 0.0) + iex
                                b[sym] = b.get(sym, 0.0) + sip
            try:
                await self.off(match)
            except store.Corrupt:
                continue
            pri = {"dates": sorted(set(pri.get("dates") or []) | {d.isoformat()}), "a": a, "b": b, "funds": True}
            await self.off(store.write_json, self.base / "iex_priors.json", pri)
        await self.off(self._apply_priors, pri)

    def _apply_priors(self, pri: dict | None) -> None:
        pri = pri or {}
        a, b = pri.get("a") or {}, pri.get("b") or {}
        for syms, to_a, to_b in ((self.symbols, self.iex_a, self.iex_b),
                                 (self.etf.symbols, self.etf.iex_a, self.etf.iex_b)):
            for i, s in enumerate(syms):
                if s in a and s in b and i < len(to_a):
                    to_a[i], to_b[i] = max(to_a[i], a[s]), max(to_b[i], b[s])
        self.relearned = True               # (what was estimated before is estimated again: the next live round)
        if self.hour:
            self._rescale()                 # (against the shares as they are now)

    async def _job_tables(self) -> None:
        """The tables from the day files before today's trade date, in the worker, a day at a time (a read gets
        its turn between). A day already aggregated on the same tree, anchored on the same previous file, is reused
        (history arrives a session at a time). A
        session is anchored on the one before it only when that is the previous trading day (a gap: no anchor)."""
        self._tables_stale = False
        tree, sym_index, weights, tg = self.tree, dict(self.sym_index), list(self.weights), self._tree_gen
        sg = self._splits_gen                       # (new splits: each day aggregated again)
        today = self.book.date
        keep = self.s["history_sessions"] + 1
        cache = dict(self._agg_cache)

        def one(d, prev, prev_key):                 # a day's (key, DayAgg, closes); prev_key None: no anchor
            p = store.day_path(self.base, d)
            try:
                key = (p.stat().st_mtime_ns, prev_key, tg, sg, (self._official_of(d) or (None,))[0])
            except OSError:
                return None
            hit = cache.get(d)
            if hit is not None and hit[0] == key:
                return hit
            try:
                head, cols = self._read_day(p, d)
            except store.Corrupt:
                return None
            agg = tables.aggregate(head, cols, tree, sym_index, weights, prev if prev_key is not None else {})
            return key, agg, _closes(head, cols, d)
        aggs, out, prev, prev_d, prev_key = [], {}, {}, None, None
        for d in [x for x in await self.off(store.days_on_disk, self.base) if x < today][-keep:]:
            anchored = prev_d is not None and prev_d == sessions.trading_date_on_or_before(d - dt.timedelta(days=1))
            got = await self.off(one, d, prev, prev_key if anchored else None)
            if got is None:
                continue
            out[d] = got
            aggs.append(got[1])
            prev = {**prev, **got[2]} if anchored else dict(got[2])
            prev_d, prev_key = d, (got[0][0], got[0][-1], d)
        dkey = (self._daily_time(), tg)
        dly = (self.daily if dkey == self._daily_key else
               await self.off(DY.load, self.base, tree, sym_index, weights))
        await self.off(self.etf.build_tables, today, keep)
        if tg != self._tree_gen or self.book is None or self.book.date != today:
            self._tables_stale = True               # (the tree or the day changed meanwhile: again next round)
            return
        def install():
            self._agg_cache = out
            self.tables = tables.Tables(tree, aggs)
            self.daily, self._daily_key = dly, dkey
            if prev_d is not None and (self.anchor_date is None or prev_d >= self.anchor_date):
                # the latest sessions' closes: today's anchor. A stock none of them holds (new to the universe)
                # keeps the ranking's close only when that is the same session's; else it is unknown until its
                # history is in (a two-session move read as one day)
                same = (self.universe or {}).get("prev_close_date") == prev_d.isoformat()
                for i, s in enumerate(self.symbols):
                    c = prev.get(s)
                    if c is not None:
                        self.prev_close[i] = c
                    elif not same:
                        self.prev_close[i] = NAN
                self.anchor_date = prev_d
        await self.off(install)
        try:
            await self.off(self._export_new, list(aggs), tree)
        except OSError as e:
            self._err("export", e)
        self.bump()

    # ── the lanes ────────────────────────────────────────────────────────────────────────────────
    async def _job_confirmed(self, now: float) -> bool:
        bk = self.book
        if bk.date in self.closed_out or now < self.next_confirmed:
            return False
        late = bvc.late_end_k(bk.date)
        if now - CONFIRMED_LAG_S >= bvc.bucket_start(bk.date, late):
            k_hi = late                                      # the whole day session is past the embargo (a pinned
        else:                                                # last session on a first run: fetched at once)
            if now - CONFIRMED_LAG_S < bvc.day_start(bk.date):
                self.next_confirmed = now + 60
                return False
            newest = bvc.bucket_of(now - CONFIRMED_LAG_S, bk.date)
            k_hi = late if newest is None else min(late, newest)   # buckets fully ended 16 min 20 s ago
        k_lo = 0 if self.confirmed_k is None else max(0, self.confirmed_k - 2)   # (re-reads the 2 before: late prints)
        if k_hi <= k_lo:
            self.next_confirmed = now + 30
            return False
        self.detail = "today's catch-up" if self.confirmed_k is None else "confirmed lane"
        bars, bad, failed = await A.bars(self.host.session, self.host.keys, self._asked() + self._etf_asked(),
                                         timeframe="5Min", feed="sip", start=_z(bvc.bucket_start(bk.date, k_lo)),
                                         end=_z(bvc.bucket_start(bk.date, k_hi) - 1), adjustment="split",
                                         gate=self._bars("catchup" if self.confirmed_k is None else "confirmed"),
                                         note=self.budget.note_headers)
        if bk is not self.book:
            return True                                      # (the book changed meanwhile)
        for s in bad:
            self.quarantine[s] = bk.date.isoformat()
        if failed:
            for s in failed:
                i = self.sym_index.get(s)
                if i is not None:
                    for k in range(k_lo, k_hi):
                        bk.unknown(i, k)
            self._err("confirmed lane", RuntimeError(f"{len(failed)} symbols failed"))
        else:
            def apply():                                     # (in the worker, the edge with the data)
                self._apply_sip(bars, k_lo, k_hi)
                self.etf.apply_sip(bars, k_lo, k_hi, lambda k: self._held(bk, k))
                self.confirmed_k = k_hi
            await self.off(apply)
        # the next: when the next bucket has ended 16 min 20 s ago
        self.next_confirmed = bvc.bucket_start(bk.date, k_hi + 1) + CONFIRMED_LAG_S
        self.budget.note_ok()
        self.bump()
        return True

    def _live_at(self, now: float) -> float | None:
        """When the live lane's next round is due: in the regular session, from its first whole minute on, until its
        last one is held (a tab opened at 16:10 asks for what SIP has not got yet). None: nothing left to estimate.
        Before the open and after the close there is nothing to estimate from: IEX has 0.15% and 0.01% of the dollars
        then, about 5% in the session (19 sessions; EXT's 1H read 0.42 to 0.77 of what had traded)."""
        bk = self.book
        if bk is None or self.confirmed_k is None or self.confirmed_k >= bk.auction_k:
            return None
        first, end = bvc.bucket_start(bk.date, bvc.REG_OPEN_K), bvc.bucket_start(bk.date, bk.auction_k)
        if now > end + 180 and self.live_through == end and self.data_edge("live") == end:
            return None
        return max(self.next_live, first + 65)

    def iex_market(self) -> float:
        """The market's IEX share: its matched dollars shrunk toward the prior."""
        kappa_m = 1e9
        return (sum(self.iex_a) + kappa_m * IEX_PRIOR) / (sum(self.iex_b) + kappa_m)

    def iex_share(self, i: int, s_mkt: float | None = None) -> float:
        """A stock's IEX share: its matched dollars shrunk toward the market's (itself toward the prior),
        clamped to [0.3%, 20%]. `s_mkt`: the market's, worked out once for a round (summed for each stock, a live
        round took 77 ms at 1,500 stocks)."""
        s_mkt = self.iex_market() if s_mkt is None else s_mkt
        kappa = max(1.0, ((self.info.get(self.symbols[i]) or {}).get("adv20") or 0.0) / 390.0 * 30.0)
        s = (self.iex_a[i] + kappa * s_mkt) / (self.iex_b[i] + kappa)
        return min(0.20, max(0.003, s))

    async def _job_live(self, now: float) -> bool:
        at = self._live_at(now)
        if at is None or now < at:
            return False                                         # (today's catch-up first: it sets the SIP edge)
        bk = self.book
        first, end = (int(bvc.bucket_start(bk.date, k) // 60) for k in (bvc.REG_OPEN_K, bk.auction_k))
        last_min = min(int(now // 60), end) - 1                 # the session's last complete minute
        # From the minute before the first one this lane does not hold yet (asked again: a late print), or from the
        # SIP edge when that is newer (the lane's first round, the viewer back after it lapsed): the buckets between
        # the edge and now are estimated whole. Asked from the last minute alone, each activation left the 16-21
        # minutes between the edge and now at $0, and a round run late lost the minutes it skipped. Not before
        # the open.
        edge = int(bvc.bucket_start(bk.date, self.confirmed_k) // 60)
        frm = edge if (self.live_next_min is None or self.live_next_min < edge) else self.live_next_min - 1
        frm = max(first, min(frm, last_min - 1))
        self.detail = "live lane"
        if self.live_next_min is None or self.live_next_min < edge:
            await self._ask_hour(bk)
            if bk is not self.book:
                return True
        bars, bad, failed = await A.bars(self.host.session, self.host.keys, self._asked() + self._etf_asked(),
                                         timeframe="1Min", feed="iex", start=_z(frm * 60),
                                         gate=self._bars("live"), note=self.budget.note_headers)
        if bk is not self.book:
            return True
        await self.off(self._apply_live, bk, bars, frm, last_min, failed)
        self.next_live = (int(now // 60) + 1) * 60 + 5         # the next minute's bars, at :05 (after the close too)
        self.bump()
        return True

    def _apply_live(self, bk: B.TodayBook, bars: dict, frm: int, last_min: int, failed: list) -> None:
        """The live lane's IEX minutes into today's book (in the worker): each bucket's IEX dollars over the stock's
        learned share, the bucket in progress with its sigma scaled to its minutes; the lane's stretch moved on."""
        m0 = self._m0(bk)
        self.etf.apply_live(bars, m0, last_min)
        touched = set()
        for sym, bs in bars.items():
            i = self.sym_index.get(sym)
            if i is None:
                continue
            for b in bs:
                m = int(clock.parse_iso(b["t"]) // 60)
                k = (m - m0) // 5
                if bvc.REG_OPEN_K <= k < bk.auction_k:          # (the closing cross: IEX takes no part in it)
                    self.tail.setdefault((i, k), {})[m] = [b["o"], b["c"], b["v"] * b["vw"]]
                    touched.add((i, k))
        s_mkt = self.iex_market()
        k_now, part = (last_min - m0) // 5, ((last_min - m0) % 5 + 1) / 5.0     # the bucket in progress: its minutes
        redo, self.relearned = self.relearned, False
        for i, k in (self.tail if redo else touched):
            mins = sorted((self.tail.get((i, k)) or {}).items())
            if not mins:
                continue
            o, c = mins[0][1][0], mins[-1][1][1]
            iex = sum(v[2] for _, v in mins)
            est = iex / self.iex_share(i, s_mkt) * self.day_scale.get(self.tree.anc[i][1], 1.0) / close_rise(k, bk.auction_k)
            bk.apply(i, k, o, c, est, "live", _sigma5_of(self.s5, self.u, i, k, c, bk.date, part if k == k_now else 1.0))
        if failed:              # (asked again from the same minute next round: none of it is held whole)
            self._err("live lane", RuntimeError(f"{len(failed)} symbols failed: asked again"))
        else:
            start, end = frm * 60.0, (last_min + 1) * 60.0
            cov = self.live_cov
            self.live_cov = (start, end) if (cov is None or start > cov[1]) else (cov[0], end)
            self.live_next_min = last_min + 1
            self.live_through = end

    async def _job_official(self, now: float) -> bool:
        """The book's own session at its official closes the same evening (the daily bars proper come the next
        trading morning: days later over a weekend or a holiday): that day's bars, asked for once (2 requests)
        when its closing auction is in and no longer asked again; before the close-out, whose file then has them."""
        bk = self.book
        if self.official_for == bk.date or now < self._official_next or not (
                bk.date in self.closed_out or (self.confirmed_k or 0) >= bk.auction_k + 3):
            return False
        self.detail = "official closes"
        day = bvc.day_start(bk.date) - 4 * 3600                 # 00:00 New York
        self._official_next = now + self.RETRY_FIRST_S
        try:
            bars, _, failed = await DY.fetch(self.host.session, self.host.keys, self._asked(), day,
                                             min(now - CONFIRMED_LAG_S, day + 86400 - 1),
                                             gate=self._bars("reference"), note=self.budget.note_headers)
        except (A.AuthRefused, A.RateLimited):
            raise
        except Exception as e:  # noqa: BLE001
            self._err("official closes", e)
            return True
        if self.book is None or self.book.o is not bk.o:        # (another day, or other stocks: asked again)
            return True
        dates, cols = DY.matrix(bars, self.symbols)
        got = cols["close"][dates.index(bk.date.isoformat())] if bk.date.isoformat() in dates else None
        if got is None or failed:                               # (not out yet, or a part of them: asked again)
            self._official_next = now + self.RETRY_S
        else:
            self.official_for = bk.date
        if got is not None:
            await self.off(_official, {"symbols": self.symbols, "buckets": bk.K}, {"close": bk.o}, bk.date,
                           self.sym_index, got)
            self.bump()
        return True

    async def _job_closeout(self, now: float) -> bool:
        bk = self.book
        if bk.date in self.closed_out:
            return False
        end = bvc.bucket_start(bk.date, bvc.late_end_k(bk.date)) + 20 * 60
        if now < end or self.confirmed_k is None or self.confirmed_k < bvc.late_end_k(bk.date):
            return False                                    # (the confirmed lane has the whole day first)
        await self.off(self._write_day, bk, list(self.symbols))
        await self.off(self.etf.write_day)
        self._tables_stale = True
        self.bump()
        return True

    # ── a year of daily bars (1M) ────────────────────────────────────────────────────────────────
    def _resplit(self, meta: dict, td: dt.date) -> list[str]:
        """The stocks with a split since the daily bars' year was fetched (its rows before the ex-date on the old
        scale), not fetched again since: each one's year is asked again (a request for a few stocks)."""
        done = meta.get("resplit") or {}
        out = []
        for s in self.splits.symbols_after(meta.get("fetched_ts"), td):
            if s in self.sym_index and s not in self.quarantine:
                last = max(ex for ex, _ in self.splits.by_sym[s] if ex <= td).isoformat()
                if done.get(s) != last:
                    out.append(s)
        return out

    async def _job_daily(self, now: float) -> bool:
        """The daily bars: whole weekly (or for a new universe: splits re-adjusted, new stocks' year), topped up
        with each completed session (2 requests). After history; outside the budget's lanes' way (reference)."""
        import hashlib
        meta = store.read_json(self.base / "daily.json") or {}
        td = sessions.current_trade_date(now)
        want = sessions.trading_date_on_or_before(td - dt.timedelta(days=1)).isoformat()
        sig = hashlib.sha1(",".join(self.symbols).encode()).hexdigest()[:16]
        whole = (not meta.get("fetched_ts") or now - meta["fetched_ts"] > WEEK or meta.get("symbols") != sig
                 or not DY.path(self.base).exists())
        resplit = [] if whole else self._resplit(meta, td)       # (a split since the year was fetched: its stocks')
        if not whole and not resplit and (meta.get("last") or "") >= want:
            return False
        if now - meta.get("tried_ts", -1e18) < self.RETRY_FIRST_S:
            return False
        self.detail = "daily bars (1M)" + (": a year" if whole else ": a split stock's year" if resplit else ": the new sessions")
        end = bvc.day_start(td) - 4 * 3600 - 1                 # 23:59:59 New York before the current trade date
        if whole or resplit:
            start = now - DY.YEAR_DAYS * 86400
            if resplit and meta.get("last"):
                end = bvc.day_start(dt.date.fromisoformat(meta["last"]) + dt.timedelta(days=1)) - 4 * 3600 - 1
        else:
            nxt = dt.date.fromisoformat(meta["last"]) + dt.timedelta(days=1)
            start = bvc.day_start(nxt) - 4 * 3600
        symbols = list(self.symbols) if not resplit else list(resplit)
        meta.update(tried_ts=now, tried_for=want)
        try:
            bars, bad, failed = await DY.fetch(self.host.session, self.host.keys, [s for s in symbols if s not in self.quarantine],
                                               start, end, gate=self._bars("reference"), note=self.budget.note_headers)
        except (A.AuthRefused, A.RateLimited):
            raise
        except Exception as e:  # noqa: BLE001
            self._err("daily bars", e)
            await self.off(store.write_json, self.base / "daily.json", meta)
            return True
        if failed:
            self._err("daily bars", RuntimeError(f"{len(failed)} symbols failed"))
            await self.off(store.write_json, self.base / "daily.json", meta)
            return True
        keep_from = (td - dt.timedelta(days=DY.YEAR_DAYS)).isoformat()

        every = list(self.symbols)

        def build():
            dates, cols = DY.matrix(bars, every if resplit else symbols)
            old = None
            if not whole:
                try:
                    old = store.read_day(DY.path(self.base))
                except store.Corrupt:
                    old = None
            dates, cols = DY.merge(old, dates, cols, every if resplit else symbols, keep_from,
                                   only=set(resplit) if resplit else None)
            store.write_table(DY.path(self.base), every, cols, dates=dates)
            return dates
        dates = await self.off(build)
        if resplit:
            done = meta.setdefault("resplit", {})
            for s in resplit:
                done[s] = max(ex for ex, _ in self.splits.by_sym[s] if ex <= td).isoformat()
        else:
            meta.update(last=dates[-1] if dates else None, symbols=sig, sessions=len(dates))
        if whole:
            meta["fetched_ts"] = now
            meta["resplit"] = {}
        await self.off(store.write_json, self.base / "daily.json", meta)
        self._tables_stale = True
        self.bump()
        return True

    # ── approximate labels and cap weights (Finnhub) ─────────────────────────────────────────────
    def notices(self) -> list[str]:
        """The sources in use: without GICS from Wikipedia, its notice is not given (nothing came from it)."""
        fb = self.fallback()
        return ([n for n in NOTICES if not (fb and n == tx.NOTICE_GICS)]
                + ([LB.NOTICE] if (self.finnhub or {}).get("profiles") else [])
                + ([SX.NOTICE] if fb and (self.ssga or {}).get("members") else []))

    def _labelled(self, overrides: dict) -> dict[str, str]:
        """Symbol -> code for every stock the taxonomy (or the user) labels, in the universe or not (peers often
        are S&P members outside the 1,500). Without GICS: the user's own only."""
        out = {s: v.get("code") for s, v in ((self.taxonomy or {}).get("stocks") or {}).items() if v.get("code")}
        out.update({s: c for s, c in overrides.items() if c})
        return out

    def _approx(self, symbols: list[str], overrides: dict) -> dict[str, dict]:
        fh = self.finnhub or {}
        cl = self.s["classification"]
        out = {}
        if fh.get("profiles") and ({"peers", "finnhub_label"} & set(cl)):
            scores = {int(k): v for k, v in (fh.get("loo") or {}).items()} if "peers" in cl else {}
            peers = fh.get("peers") or {} if "peers" in cl else {}
            prof = fh.get("profiles") or {} if "finnhub_label" in cl else {}
            out = LB.approx_labels(symbols, self._labelled(overrides), peers, prof, scores)
        if self._sec_enabled():                     # rung 5: SEC's SIC code, a sector only, for what is left
            from . import sec
            labelled = self._labelled(overrides)
            for s in symbols:
                if s not in out and not labelled.get(s):
                    code = sec.sector_of_sic(((self.sec or {}).get("sic") or {}).get(s))
                    if code:
                        out[s] = {"code": code, "source": "sec_sic"}
        return out

    def _approx_gross(self, rd, source: str | None = None) -> float:
        """A read's dollars in stocks whose group is approximate (`source`: placed by that one)."""
        return sum(row[0]["gross"] for s, row in zip(self.symbols, rd.stocks) if (c := self.cls.get(s) or {}).get("approx")
                   and (source is None or c.get("class_source") == source))

    def _labels_need(self, now: float) -> tuple[list[str], list[str]]:
        """(symbols whose profile is missing or a month old, symbols whose peers are), for the universe and the
        gate's sample."""
        fh = self.finnhub or {}
        pts, qts = fh.get("profiles_ts") or {}, fh.get("peers_ts") or {}
        overrides = tx.read_overrides(Path(self.host.data_dir) / "us" / "overrides.csv")
        labelled = self._labelled(overrides)
        need_p = [s for s in self.symbols if now - pts.get(s, -1e18) > MONTH]          # (missing or a month old)
        if self.fallback():                         # (without GICS no peers' vote: the profiles, biggest first)
            need_p.sort(key=lambda s: -((self.info.get(s) or {}).get("adv20") or 0.0))
            return need_p, []
        outsiders = [s for s in self.symbols if not labelled.get(s)]
        sample = LB.loo_sample([s for s in self.symbols if labelled.get(s)],
                               {s: (self.info.get(s) or {}).get("adv20") or 0.0 for s in self.symbols})
        need_q = [s for s in outsiders + sample if now - qts.get(s, -1e18) > MONTH]
        return need_p, list(dict.fromkeys(need_q))

    def _sec_enabled(self) -> bool:
        return bool((self.s.get("sec_user_agent") or "").strip()) and "sec_sic" in self.s["classification"]

    def _ensure_sec(self, now: float) -> None:
        """The SEC rung's task: SIC codes for the stocks no other rung places (a month's cache)."""
        t = self._sec_task
        if not self._sec_enabled() or (t is not None and not t.done()) or now < self._sec_after:
            return
        ts = (self.sec or {}).get("ts") or {}
        need = [s for s in self.symbols if not (self.cls.get(s) or {}).get("code") and now - ts.get(s, -1e18) > MONTH]
        if need:
            self._sec_task = asyncio.get_running_loop().create_task(self._sec_job(need), name="us_market sec")

    async def _sec_job(self, need: list[str]) -> None:
        from . import sec
        ua = self.s["sec_user_agent"].strip()
        data = {k: dict(v) if isinstance(v, dict) else v for k, v in (self.sec or {}).items()}
        data.setdefault("sic", {})
        data.setdefault("ts", {})
        try:
            if not data.get("ciks") or self.host.now() - (data.get("ciks_ts") or 0) > MONTH:
                data["ciks"] = sec.ciks_of(await LB.retrying(lambda: sec.get_json(self.host.session, sec.TICKERS, ua)))
                data["ciks_ts"] = self.host.now()
            for n, s in enumerate(need):
                cik = data["ciks"].get(s)
                if cik is not None:
                    url = sec.SUBMISSIONS.format(cik=cik)
                    j = await LB.retrying(lambda: sec.get_json(self.host.session, url, ua))
                    data["sic"][s] = (j or {}).get("sic") or None
                data["ts"][s] = self.host.now()
                if (n + 1) % 50 == 0:
                    await self.off(store.write_json, self.base / "sec.json", data)
                await asyncio.sleep(sec.PACE_S)
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001 - SEC refusing or the network: again an hour later
            self._err("SEC industry codes", e)
            self._sec_after = self.host.now() + LABELS_RETRY_S
        await self.off(store.write_json, self.base / "sec.json", data)
        self.sec = data
        self._regroup = True
        self._kick()

    def _ensure_labels(self, now: float) -> None:
        self._ensure_sec(now)
        t = self._labels_task
        if t is not None and not t.done():
            return
        if not self.host.keys.has("FINNHUB_KEY") or not ({"peers", "finnhub_label"} & set(self.s["classification"])):
            self.labels["state"] = "off"
            return
        if now < self._labels_after:
            return
        need_p, need_q = self._labels_need(now)
        if not need_p and not need_q:
            self.labels.update(state="done", done=0, of=0)
            return
        self.labels.update(state="running", done=0, of=len(need_p) + len(need_q))
        self._labels_task = asyncio.get_running_loop().create_task(self._labels_job(need_p, need_q),
                                                                   name="us_market labels")

    async def _fh_get(self, path: str, params: dict):
        """One Finnhub call through its budget; a timeout or a 5xx asked again (LB.retrying)."""
        return await LB.retrying(lambda: LB.get(self.host.session, self.host.keys, path, params),
                                 lambda: self.fh_budget.acquire("reference"))

    async def _labels_job(self, need_p: list[str], need_q: list[str]) -> None:
        """Finnhub's profiles and peers for what is missing (saved every 50 calls: a restart goes on from there),
        then the gate's scores; the tree is then built again with the labels and the cap weights."""
        fh = {k: dict(v) if isinstance(v, dict) else v for k, v in (self.finnhub or {}).items()}
        for k in ("profiles", "profiles_ts", "peers", "peers_ts"):
            fh.setdefault(k, {})
        n = 0
        try:
            for s in need_p:
                fh["profiles"][s] = LB.profile_of(await self._fh_get("/stock/profile2", {"symbol": s}))
                fh["profiles_ts"][s] = self.host.now()
                n += 1
                self.labels["done"] = n
                if n % 50 == 0:
                    await self.off(store.write_json, self.base / "finnhub.json", fh)
                if n % 500 == 0 and self.fallback():    # (without GICS the sectors fill in as the profiles come)
                    self.finnhub = {**(self.finnhub or {}), "profiles": dict(fh["profiles"]),
                                    "profiles_ts": dict(fh["profiles_ts"])}
                    self._regroup = True
            for s in need_q:
                j = await self._fh_get("/stock/peers", {"symbol": s, "grouping": "subIndustry"})
                fh["peers"][s] = [x for x in (j or []) if isinstance(x, str)][:30]
                fh["peers_ts"][s] = self.host.now()
                n += 1
                self.labels["done"] = n
                if n % 50 == 0:
                    await self.off(store.write_json, self.base / "finnhub.json", fh)
        except asyncio.CancelledError:
            raise
        except LB.Refused as e:
            self._err("labels (Finnhub)", e)
            self.labels["state"] = "refused"
            self._labels_after = self.host.now() + 24 * 3600.0
        except Exception as e:  # noqa: BLE001 - the network: again in an hour; a 429: in 2 minutes (kept what came)
            limited = isinstance(e, LB.Limited)
            if limited:
                self.fh_budget.note_429(None)
            self._err("labels (Finnhub)", e)
            self.labels["state"] = "waiting"
            self._labels_after = self.host.now() + (LABELS_LIMITED_S if limited else LABELS_RETRY_S)
        overrides = tx.read_overrides(Path(self.host.data_dir) / "us" / "overrides.csv")

        def gate():                         # (in the worker: the leave-one-out votes)
            if self.fallback():
                return {}                           # (nothing labelled to score)
            labelled = self._labelled(overrides)
            sample = LB.loo_sample([s for s in self.symbols if labelled.get(s)],
                                   {s: (self.info.get(s) or {}).get("adv20") or 0.0 for s in self.symbols})
            return {str(k): v for k, v in LB.loo_scores(sample, fh["peers"], labelled).items()}
        fh["loo"] = await self.off(gate)
        fh["scored_ts"] = self.host.now()
        await self.off(store.write_json, self.base / "finnhub.json", fh)
        self.finnhub = fh
        if self.labels["state"] == "running":
            self.labels["state"] = "done"
        self._regroup = True                                # (re-grouped with the labels and the cap weights)
        self._kick()

    # ── webhooks (Phase 3: opt-in on the map's [webhooks] targets) ────────────────────────────────
    HOOK_ROTATION_S = 15 * 60
    HOOK_SUMMARY_AT = (16, 25)                  # New York: the session's summary (the auction confirmed)

    US_EVENTS = ("us_rotation_change", "us_extreme_flow", "us_session_summary")

    def attach_webhooks(self, wh) -> None:
        """The map's Webhooks: a target that names a US event starts the view (its confirmed lane) with the map, so
        its events come in a run nobody opens the tab or the API in."""
        self.webhooks = wh
        if wh is not None and any(wh.wants(e) for e in self.US_EVENTS) and self.s["activate"] != "off":
            self.activate()

    async def _webhook_events(self, now: float) -> int:
        """us_rotation_change (the strongest flow-confirmed sector arrow of weight 1 or more changes; at most every
        15 minutes), us_extreme_flow (|flow z| >= 3 and rvol >= 2 at sector or industry level; once a group a day),
        us_session_summary (16:25 New York on a trading day): confirmed data only, to the targets that name them."""
        wh = self.webhooks
        if wh is None or not self.ready():
            return 0
        want = [e for e in ("us_rotation_change", "us_extreme_flow", "us_session_summary") if wh.wants(e)]
        if not want:
            return 0
        st, sent = self._hook_state, 0
        td = sessions.current_trade_date(now)
        if st["day"] != td:
            st.update(day=td, extreme=set(), summary=None)
        try:
            snap = await self.off(self.snapshot, "today", "sector", T.MARKET, "reg", "confirmed")
        except NotReady:
            return 0
        if snap["window"]["pinned"] and "us_session_summary" not in want:
            return 0
        if "us_rotation_change" in want:
            best = next((e for e in snap["edges"] if e["flow_confirmed"] and e["weight"] >= 1.0), None)
            pair = (best["from"], best["to"]) if best else None
            if pair and st["rotation"] is not None and pair != st["rotation"]:
                names = {g["id"]: g["name"] for g in snap["groups"]}
                n = wh.send_event("us_rotation_change", {
                    "generated_at": snap["generated_at"], "window": snap["window"],
                    "from": {"id": pair[0], "name": names.get(pair[0])}, "to": {"id": pair[1], "name": names.get(pair[1])},
                    "edge": best, "previous": {"from": st["rotation"][0], "to": st["rotation"][1]},
                    "notices": snap["notices"]},
                    key="sectors", min_interval=self.HOOK_ROTATION_S, data_schema=CONTRACT_ID, now=now)
                sent += n
                if n:                   # (inside its 15 minutes it is kept: sent once they are up if it lasts)
                    st["rotation"] = pair
            elif pair and st["rotation"] is None:
                st["rotation"] = pair
        if "us_extreme_flow" in want and not snap["window"]["pinned"]:
            rows = list(snap["groups"])
            try:
                rows += (await self.off(self.snapshot, "today", "industry", T.MARKET, "reg", "confirmed"))["groups"]
            except NotReady:
                pass
            for r in rows:
                fz, rv = r.get("flow_z"), r.get("rvol")
                if fz is not None and rv is not None and abs(fz) >= 3.0 and rv >= 2.0 and r["id"] not in st["extreme"]:
                    st["extreme"].add(r["id"])
                    sent += wh.send_event("us_extreme_flow", {
                        "generated_at": snap["generated_at"], "window": snap["window"],
                        "group": {k: r.get(k) for k in ("id", "name", "level", "gross_usd", "net_usd", "phi", "flow_z",
                                                         "rvol", "ret_pct", "z")}, "notices": snap["notices"]},
                        key=r["id"], min_interval=0.0, data_schema=CONTRACT_ID, now=now)
        if "us_session_summary" in want and st["summary"] != td and clock.is_us_trading_day(td):
            ny = clock.at(now, clock.NY)
            if ny.date() == td and (ny.hour, ny.minute) >= self.HOOK_SUMMARY_AT:
                st["summary"] = td
                g = sorted(snap["groups"], key=lambda r: -(r.get("flow_z") or 0.0))
                sent += wh.send_event("us_session_summary", {
                    "generated_at": snap["generated_at"], "window": snap["window"], "market": snap["market"],
                    "inflow": [{k: r.get(k) for k in ("id", "name", "net_usd", "flow_z", "ret_pct")} for r in g[:3]],
                    "outflow": [{k: r.get(k) for k in ("id", "name", "net_usd", "flow_z", "ret_pct")} for r in g[::-1][:3]],
                    "edges": snap["edges"][:3], "notices": snap["notices"]},
                    key=td.isoformat(), min_interval=0.0, data_schema=CONTRACT_ID, now=now)
        return sent

    # ── history, exports ─────────────────────────────────────────────────────────────────────────
    def _day_rows(self, a, tree) -> list[dict]:
        """A session's group summary (its regular session): the export's rows."""
        out = []
        for g in range(len(tree)):
            gr, ne, r = tables.Tables.day_reg(a, g)
            out.append({"date": a.date.isoformat(), "id": tree.ids[g], "name": tree.name[g], "level": tree.level[g],
                        "parent": None if tree.parent[g] is None else tree.ids[tree.parent[g]],
                        "members": len(tree.members[g]), "gross_usd": round(gr, 2), "net_usd": round(ne, 2),
                        "phi": round(ne / gr, 6) if gr > 0 else None,
                        "ret_pct": round(r * 100.0, 4) if r == r else None})
        return out

    def _export_new(self, aggs: list, tree) -> None:
        """data/cache/us/exports/groups_daily.csv: each session's group summary appended once (its manifest:
        moneyflow.us.export/1, the sessions in it, the size of their nets), after the daily bars were asked for it:
        with its official closes. Group-level derived figures only."""
        import csv
        d = self.base / "exports"
        d.mkdir(parents=True, exist_ok=True)
        man = store.read_json(d / "manifest.json") or {"schema": EXPORT_SCHEMA, "file": "groups_daily.csv",
                                                       "columns": list(EXPORT_COLUMNS), "net_size": bvc.NET_SIZE,
                                                       "sessions": []}
        self._export_size(d, man)
        have = set(man.get("sessions") or [])
        meta = store.read_json(self.base / "daily.json") or {}
        asked = max(meta.get("last") or "", meta.get("tried_for") or "")
        new = [a for a in aggs if a.date.isoformat() not in have and a.date.isoformat() <= asked and a.stock_prev and
               any(v == v for v in a.stock_prev.values())]
        if not new:
            return
        f = d / "groups_daily.csv"
        head = not f.exists()
        with open(f, "a", newline="", encoding="utf-8") as fh:
            w = csv.DictWriter(fh, fieldnames=list(EXPORT_COLUMNS))
            if head:
                w.writeheader()
            for a in sorted(new, key=lambda a: a.date):
                for row in self._day_rows(a, tree):
                    w.writerow({k: store.csv_cell(v) for k, v in row.items()})
                have.add(a.date.isoformat())
        man["sessions"] = sorted(have)
        store.write_json(d / "manifest.json", man)

    @staticmethod
    def _export_size(d: Path, man: dict) -> None:
        """The export's nets at today's size (bvc.NET_SIZE; a manifest that names none: 1): a file of another size is
        written again, once. The manifest names the new size before that file is swapped in: a run stopped between
        the two swaps it in the next time, and never converts it twice."""
        import csv
        f, new = d / "groups_daily.csv", d / "groups_daily.csv.new"
        size = man.get("net_size", 1.0)
        if size != bvc.NET_SIZE:
            if f.exists():
                with open(f, newline="", encoding="utf-8") as src, open(new, "w", newline="", encoding="utf-8") as out:
                    rows, w = csv.reader(src), csv.writer(out)
                    head = next(rows, [])
                    w.writerow(head)
                    at = [(head.index(k), digits) for k, digits in (("net_usd", 2), ("phi", 6)) if k in head]
                    for row in rows:
                        for i, digits in at:
                            try:
                                row[i] = round(float(row[i]) * bvc.NET_SIZE / size, digits)
                            except (IndexError, ValueError):
                                continue                 # (no figure there: as it is)
                        w.writerow(row)
            man["net_size"] = bvc.NET_SIZE
            store.write_json(d / "manifest.json", man)
        if new.exists():
            store.swap_in(new, f)

    def export(self, date: str) -> list[dict]:
        """A session's group summary (one the history holds, or the book's own once its day is closed out: it is history
        from the next trading day on only): the export's rows."""
        for a in (self.tables.days if self.tables is not None else []):
            if a.date.isoformat() == date:
                return self._day_rows(a, self.tree)
        bk = self.book
        if bk is None or bk.date.isoformat() != date or bk.date not in self.closed_out:
            raise KeyError(date)
        try:
            head, cols = self._read_day(store.day_path(self.base, bk.date), bk.date)
        except (store.Corrupt, OSError):
            raise KeyError(date) from None
        want = sessions.trading_date_on_or_before(bk.date - dt.timedelta(days=1))
        prev = dict(zip(self.symbols, self.prev_close)) if self.anchor_date == want else {}
        return self._day_rows(tables.aggregate(head, cols, self.tree, self.sym_index, self.weights, prev), self.tree)

    def history(self, gid: str, res: str = "1d", lane: str | None = None) -> dict:
        """A derived series of a group: res=1d its sessions (history's and today's, the index chained from 100),
        res=5m today's buckets (the index against the previous close = 100). [t, index, gross, net, confirmed]."""
        lane = lane or self.s["api_default_lane"]
        g = self.tree.index.get(gid)
        if g is None:
            raise KeyError(gid)
        now = self.host.now()
        pts = []
        if res == "1d":
            level = 100.0
            for a in (self.tables.days if self.tables is not None else []):
                gr, ne, r = tables.Tables.day_reg(a, g)
                if r == r:
                    level *= 1.0 + r
                pts.append([a.date.isoformat(), round(level, 4) if r == r else None, round(gr, 2), round(ne, 2), True])
            w = sessions.today_window(now, "reg")
            if self.book is not None and w.trade_date == self.book.date and not (self.tables and any(
                    a.date == w.trade_date for a in self.tables.days)):
                r = self._reader(w, lane).group(g)
                x = r["ret_pct"]
                pts.append([w.trade_date.isoformat(), round(level * (1.0 + x / 100.0), 4) if x is not None else None,
                            round(r["gross_usd"], 2), round(r["net_usd"], 2), r["est_usd"] == 0])
        else:
            w = sessions.today_window(now, "reg")
            bk, prev, _ = self._ctx(w)
            steps = rotation.book_steps(bk, self.tree, self.weights, prev, [g], g, bvc.REG_OPEN_K, w.k1, 1)[g]
            level = 100.0
            sip_to = bvc.DAY_BUCKETS if bk.date in self.closed_out else (self.confirmed_k or 0)
            tbl = self._ctx(w)[2]
            days = list(tbl.days) if tbl is not None else []
            for k in range(bvc.REG_OPEN_K, w.k1):
                s = bk.window(k, k + 1, g)
                gross, net, est = reads.lane_sums(s, lane)
                if (k - bvc.REG_OPEN_K) in steps:
                    level *= 1.0 + steps[k - bvc.REG_OPEN_K]
                band = sorted(d.idx[g][k] * 100.0 for d in days
                              if k <= d.close_k and d.stock_prev and d.idx[g][k] == d.idx[g][k])
                lo = band[int(0.1 * (len(band) - 1))] if len(band) >= 8 else None
                hi = band[int(0.9 * (len(band) - 1) + 0.5)] if len(band) >= 8 else None
                pts.append([_iso(bvc.bucket_start(bk.date, k)), round(level, 4), round(gross, 2), round(net, 2),
                            est == 0.0 and k < sip_to, None if lo is None else round(lo, 4), None if hi is None else round(hi, 4)])
        cols = ["t", "index", "gross_usd", "net_usd", "confirmed"] + (["band_lo", "band_hi"] if res == "5m" else [])
        whole = {"session_points": bk.auction_k - bvc.REG_OPEN_K + 1} if res == "5m" else {}
        return {"schema": CONTRACT_ID, "gen": self.gen, "id": gid, "name": self.tree.name[g], "res": res, "lane": lane,
                "columns": cols, **whole, "points": pts, "notices": self.notices()}

    def search(self, q: str, limit: int = 20) -> dict:
        """Stocks by symbol (exact, then prefix) and name, groups by name: each with its path (to drill to it)."""
        ql = (q or "").strip().lower()
        if not ql:
            raise KeyError("q")
        t, out = self.tree, []

        def path_of(g):
            ids, a = [], g
            while a is not None:
                ids.append(t.ids[a])
                a = t.parent[a]
            return ids[::-1]
        ranked = []
        for i, s in enumerate(self.symbols):
            name = ((self.info.get(s) or {}).get("name") or "").lower()
            sl = s.lower()
            rank = 0 if sl == ql else 1 if sl.startswith(ql) else 3 if ql in name else None
            if rank is not None:
                ranked.append((rank, s, ("stock", i)))
        for g in range(1, len(t)):
            nm = (t.name[g] or "").lower()
            if ql in nm and not t.ids[g].endswith("x"):
                ranked.append((2 if nm.startswith(ql) else 4, nm, ("group", g)))
        for _, _, (kind, x) in sorted(ranked)[:limit]:
            if kind == "stock":
                s = self.symbols[x]
                out.append({"kind": "stock", "id": f"us:stk:{s}", "symbol": s,
                            "name": (self.info.get(s) or {}).get("name", s),
                            "path": [t.ids[a] for a in t.anc[x]], "approx": bool((self.cls.get(s) or {}).get("approx"))})
            else:
                out.append({"kind": "group", "id": t.ids[x], "name": t.name[x], "level": t.level[x], "path": path_of(x)})
        return {"schema": CONTRACT_ID, "q": q, "results": out, "notices": self.notices()}

    def night_state(self) -> dict:
        """The night session's lane: `verified` once this plan's data has shown a night's prints (the lane's own read
        of the last night, or the probe's check); never marked live, as its prices are confirmed ones only."""
        cap = store.read_json(self.base / "capabilities.json") or {}
        night = (cap.get("checks") or {}).get("night") or cap.get("night") or {}     # (the probe's checks.night)
        first = clock.US_23X5_FIRST_TRADE_DATE.isoformat() if clock.US_23X5_FIRST_TRADE_DATE else None
        verified = self.night.seen or bool(night.get("checked") and night.get("ok"))
        bk = self.night.book
        return {"state": "off" if self.night.off() else ("verified" if verified else "unverified"),
                "first_trade_date": first, "checked": self.night.seen or night.get("checked"),
                "trade_date": bk.date.isoformat() if bk is not None else None,
                "confirmed_through": _iso(self.night.edge()),
                "nights": len(self.night.tables) if self.night.tables is not None else 0}

    # ── the pinned last session ──────────────────────────────────────────────────────────────────
    def _past_date(self, now: float) -> dt.date | None:
        """The trade date the regular session's windows show when it is not the book's: before today's open, the
        last session's (pinned)."""
        if self.book is None:
            return None
        td = sessions.today_window(now, "reg").trade_date
        return td if td != self.book.date else None

    async def _job_past(self, now: float) -> bool:
        """The pinned last session's book from its day file (history fetches it first: newest first)."""
        td = self._past_date(now)
        if td is None:
            if self.past is not None:
                self.past, self._past_key = None, None
            return False
        path = store.day_path(self.base, td)
        try:
            m = path.stat().st_mtime_ns
        except OSError:
            return False
        key = (td, m, self._tree_gen, self._splits_gen, self._daily_time())
        if self.past is not None and self._past_key == key:
            return False
        tree, sym_index, n = self.tree, dict(self.sym_index), len(self.symbols)

        def load():
            head, cols = self._read_day(path, td)
            bk = B.TodayBook(td, tree, n)
            _load_day_into(bk, head, cols, sym_index)
            return bk
        try:
            bk = await self.off(load)
        except store.Corrupt as e:
            self._err("day file", e)
            return False
        if key[2] != self._tree_gen:
            return True
        self.past, self._past_key = bk, key
        self.bump()
        return True

    async def _job_night(self, now: float) -> bool:
        """The night session's step (night.py); what goes wrong in it is said, and never holds up the day's jobs."""
        try:
            return await self.night.job(now)
        except (A.AuthRefused, A.RateLimited):
            raise
        except Exception as e:  # noqa: BLE001
            self._err("night session", e)
            self.night.next_at = now + 300.0
            return False

    # ── reads ────────────────────────────────────────────────────────────────────────────────────
    def ready(self) -> bool:
        return self.tree is not None and self.book is not None

    def knows(self, gid: str) -> bool | None:
        """Is `gid` a group of the current tree (None before there is one)?"""
        t = self.tree
        return None if t is None else gid in t.index

    def _window(self, tf: str, session: str, now: float, lane: str = "live", edge: float | None = None) -> sessions.Window:
        if tf in sessions.SPAN_DAYS:
            w = sessions.span_window(now, tf)
        elif session == "night":                        # (the night shown, as far as it is confirmed: no lane to cut at)
            if self.night.book is None or self.night.off():
                raise NotReady(self.night.why())
            return sessions.night_window(self.night.book.date, self.night.through, tf)
        else:
            w = sessions.today_window(now, session) if tf == "today" else sessions.hour_window(now, session)
        return self._cut(w, lane, edge)

    def data_edge(self, lane: str, session: str = "reg") -> float | None:
        """Where today's data reach on a lane: the confirmed lane's SIP edge (whole buckets), or the live lane's last
        minute when its estimate runs on from that edge, or from the open, without a break (outside the regular
        session, so for EXT, or before the lane's first round, there is none: the SIP edge then too). None before
        today's catch-up."""
        bk = self.book
        if bk is None or self.confirmed_k is None:
            return None
        edge = bvc.bucket_start(bk.date, self.confirmed_k)
        cov = self.live_cov
        if (lane == "live" and session != "ext" and cov is not None and edge < cov[1]
                and cov[0] <= max(edge, bvc.bucket_start(bk.date, bvc.REG_OPEN_K))):
            return cov[1]
        return edge

    def _cut(self, w: sessions.Window, lane: str, edge: float | None = None) -> sessions.Window:
        """Today's live window cut where its lane's data reach (data_edge), so that its baselines cover the buckets
        its figures do: cut at the window's end instead, the confirmed lane's 1H read about 0.67x usual on an
        as-usual day and TODAY 0 at 09:50, and EXT about 0.8x before 08:00 on either lane. The bucket in progress
        counts as far as the live lane's minutes cover it (`frac`). A pinned window of today whose last buckets are
        not confirmed yet (the auction's) is not final until they are. `edge`: where the data reach, when it is not the
        lane's (the sector funds on the stream)."""
        import dataclasses
        bk = self.book
        if bk is None or w.trade_date != bk.date:
            return w
        t = self.data_edge(lane, w.session) if edge is None else edge
        if t is None:
            return w
        if w.session == "all" and self.confirmed_k < bvc.REG_OPEN_K and t > bvc.bucket_start(bk.date, bvc.REG_OPEN_K):
            w = dataclasses.replace(w, gap=(self.confirmed_k, bvc.REG_OPEN_K))     # (the pre-market's last minutes, until ~09:50)
        if w.pinned:
            if bk.date in self.closed_out or self.confirmed_k >= w.k1:
                return w
            w = dataclasses.replace(w, pinned=False, label=w.label.replace(" · final", " · confirming"))
        ak = bk.auction_k
        t_auction = bvc.bucket_start(bk.date, ak)
        if (lane == "live" and w.session in ("reg", "all") and w.k0 <= ak < w.k1 and self.confirmed_k <= ak
                and t >= t_auction):
            # the closing auction's bucket: IEX takes no part in the cross, so it is not estimated; the window stops
            # before it until SIP has it (~16:21), its baselines with it (estimated from IEX's post-market prints,
            # TODAY read the auction at a few percent of its size)
            t = t_auction
            w = dataclasses.replace(w, auction_pending=True)
        kf = (t - bvc.day_start(bk.date)) / bvc.BUCKET_S
        k_end = int(kf)
        frac = kf - k_end
        if k_end >= w.k1:
            return w
        k1, frac = (k_end + 1, frac) if frac > 1e-6 else (k_end, 1.0)
        k0 = w.k0
        if w.tf == "1h":                                  # (the last hour of the data: 12 buckets to where they reach)
            k0 = max(bvc.REG_OPEN_K if w.session == "reg" else 0, k1 - 12)
        k1 = max(k1, k0)
        return dataclasses.replace(w, k0=k0, k1=k1, frac=frac, start=bvc.bucket_start(bk.date, k0) if not w.dates else w.start,
                                   end=min(w.end, t))

    def _ctx(self, w: sessions.Window):
        """(book, previous closes, tables) for a window: today's book, or the pinned last session's, whose anchor is
        the session before it and whose baselines leave it out; the night session's own."""
        if w.session == "night":
            return self.night.ctx()
        bk = self.book
        if bk is not None and w.trade_date == bk.date:
            if self.state == "warming":                 # (today's catch-up under way: a part of the day, not it)
                raise NotReady(self.detail or "starting")
            want = sessions.trading_date_on_or_before(w.trade_date - dt.timedelta(days=1))
            prev = self.prev_close if self.anchor_date == want else [NAN] * len(self.symbols)
            return bk, prev, self.tables
        p = self.past
        if p is None or p.date != w.trade_date:
            raise NotReady(f"loading the last session ({w.trade_date.isoformat()})")
        days = self.tables.days if self.tables is not None else []
        agg = next((a for a in days if a.date == w.trade_date), None)
        prev = [agg.stock_prev.get(s, NAN) for s in self.symbols] if agg is not None else [NAN] * len(self.symbols)
        return p, prev, tables.Tables(self.tree, [a for a in days if a.date < w.trade_date])

    def _keep(self, w: sessions.Window):
        if w.session == "reg":
            return None
        on = sessions.in_set_by_k(w.session, w.trade_date)
        if w.gap:
            on = tuple(x and not w.gap[0] <= k < w.gap[1] for k, x in enumerate(on))
        return on.__getitem__

    def _rows_for(self, level: str, parent: str) -> list[int]:
        t = self.tree
        p = t.index.get(parent)
        if p is None:
            raise KeyError(parent)
        if level == "stock":
            return list(t.members[p])
        out = []
        for g in range(len(t)):
            if t.level[g] != level:
                continue
            a = g
            while a is not None and a != p:
                a = t.parent[a]
            if a == p:
                out.append(g)
        return out

    def _next(self, parent: str) -> tuple[str, str]:
        """What a click on a group opens (level=next): the group, or its deepest only child, and the level below that
        (its stocks where no group is)."""
        t, g = self.tree, self.tree.index[parent]
        while len(t.children[g]) == 1:
            g = t.children[g][0]
        return t.ids[g], t.level[t.children[g][0]] if t.children[g] else "stock"

    def _group(self, g: int, w, lane: str, market_gross: float, ctx) -> dict:
        bk, prev, tbl = ctx
        r = reads.group_read(bk, g, w.k0, w.k1, prev, self.weights, self.symbols, market_gross,
                             keep=self._keep(w), lane=lane, stocks=self._stocks(w, lane, ctx))
        base = {}
        if tbl is not None and len(tbl) and w.session == "reg":
            ret = r["ret_pct"] / 100.0 if r["ret_pct"] is not None else None
            base = tbl.read(g, w.k0, w.k1, r["gross_usd"], r["net_usd"], ret, w.frac, bvc.regular_close_k(w.trade_date))
        elif tbl is not None and len(tbl):
            ranges = self._ranges(w)                # (the bucket in progress is the set's only when it ends it: in
            f = w.frac if ranges and ranges[-1][1] == w.k1 else 1.0     # the regular session, EXT's 09:25 is whole)
            close = None if w.session == "night" else bvc.regular_close_k(w.trade_date)
            base = tbl.read_set(g, ranges, r["gross_usd"], r["net_usd"], f, close)
        return self._finish(r, g, w, base)

    def _ranges(self, w) -> list[tuple[int, int]]:
        """A window's buckets as runs [k0, k1) of its session set (EXT: the pre-market and the post-market)."""
        keep = self._keep(w)
        out, start = [], None
        for k in range(w.k0, w.k1):
            on = keep is None or keep(k)
            if on and start is None:
                start = k
            elif not on and start is not None:
                out.append((start, k))
                start = None
        if start is not None:
            out.append((start, w.k1))
        return out

    def _finish(self, r: dict, g: int, w, base: dict) -> dict:
        r.update({k: base.get(k) for k in BASE_KEYS})
        r["baseline_sessions"] = base.get("baseline_sessions", 0) if base else 0
        r["delta_share"] = (r["share"] - r["share_usual"]) if (r.get("share") is not None and r.get("share_usual") is not None) else None
        fz = r.get("flow_z")
        r["direction"] = None if fz is None else ("inflow" if fz >= 0.5 else "outflow" if fz <= -0.5 else "neutral")
        r["approx_members"] = sum(1 for i in self.tree.members[g] if (self.cls.get(self.symbols[i]) or {}).get("approx"))
        r["breadth_daily"] = self.daily.breadth_of(g) if self.daily is not None else None
        if self.cap_real:
            tot = sum(self.weights[i] for i in self.tree.members[g])
            real = sum(self.weights[i] for i in self.tree.members[g] if self.cap_real[i])
            r["cap_coverage"] = (real / tot) if tot > 0 else None
            r["weights"] = "cap" if (tot > 0 and real / tot >= LB.CAP_COVERAGE) else "cap and dollars traded"
        else:
            r["weights"], r["cap_coverage"] = "dollars traded", None
        r["status"] = ("final" if w.pinned else "live_estimate" if r["est_usd"] > 0 else "confirmed")
        return r

    def _stocks(self, w, lane: str, ctx) -> list[tuple]:
        """Every stock's figures over a TODAY / 1H window (reads.stock_rows), once for all the reads of the same data."""
        frames = self._frames
        key = (self.gen, "stocks", ctx[0].gen, w.session, w.trade_date, w.k0, w.k1, lane)
        got = frames.get(key)
        if got is None:
            got = frames[key] = reads.stock_rows(ctx[0], w.k0, w.k1, ctx[1], self._keep(w), lane)
        return got

    def _stock_row(self, i: int, w, lane: str, ctx) -> dict:
        tbl = ctx[2]
        sw, ret, unknown = self._stocks(w, lane, ctx)[i]
        base = (tbl.stock_read(self.symbols[i], w.k0, w.k1, sw["gross"], ret, w.frac, bvc.regular_close_k(w.trade_date))
                if (tbl is not None and len(tbl) and w.session == "reg") else {})
        return self._stock_dict(i, sw["gross"], sw["net"], sw["est"], ret, base, unknown)

    def _stock_dict(self, i: int, g: float, n: float, e: float, ret, base: dict, unknown: bool) -> dict:
        sym = self.symbols[i]
        c = self.cls.get(sym) or {}
        return {"id": f"us:stk:{sym}", "symbol": sym, "name": (self.info.get(sym) or {}).get("name", sym),
                "gross_usd": g, "net_usd": n, "phi": B.phi(n, g), "est_usd": e,
                "est_share": (max(0.0, e) / g) if g > 0 else 0.0,
                "ret_pct": None if ret is None else ret * 100.0, "rvol": base.get("rvol"), "z": base.get("z"),
                "flow_z": base.get("flow_z"), "path": [self.tree.ids[a] for a in self.tree.anc[i][1:]],
                "class_source": c.get("class_source"), "approx": bool(c.get("approx")), "unknown_buckets": unknown}

    # ── 1W / 1M: whole regular sessions ──────────────────────────────────────────────────────────
    def _span(self, w, lane: str):
        """Each stock's totals over a 1W / 1M window: ([({gross, net, est}, return)] by stock, the history days,
        today's book or None). The past sessions come from history (their regular sessions), today's from the book
        while it is one of them; the return runs from the close before the first session to the last price."""
        if self.state == "warming":                     # (history's tables and today's catch-up still loading)
            raise NotReady(self.detail or "starting")
        key = (self.gen, "span", w.tf, w.dates, w.k1, w.frac, lane)
        hit = self._frames.get(key)
        if hit is not None:
            return hit
        days = {a.date: a for a in (self.tables.days if self.tables is not None else [])}
        bk = self.book
        use_book = bk is not None and w.dates[-1] == bk.date
        hist = list(w.dates[:-1]) if use_book else list(w.dates)
        have = sum(1 for d in hist if d in days)
        if have < len(hist):
            raise NotReady(f"history: {have} of the window's {len(hist)} past sessions in")
        aggs = [days[d] for d in hist]
        first = aggs[0] if aggs else None
        today_prev = self._ctx(sessions.today_window(self.host.now(), "reg"))[1] if (use_book and first is None) else None
        today = bk.stock_sums(bvc.REG_OPEN_K, w.k1) if use_book else None
        rows = []
        for i, s in enumerate(self.symbols):
            gross = net = est = 0.0
            for a in aggs:
                cg = a.stock_cum.get(s)
                if cg is not None:
                    gross += cg[min(a.close_k + 1, len(cg) - 1)] - cg[bvc.REG_OPEN_K]
                    net += a.stock_net.get(s, 0.0)
            p_end = NAN
            if use_book:
                g_, n_, e_ = reads.lane_sums(today[i], lane)
                gross, net, est = gross + g_, net + n_, est + e_
                p_end = bk.price_at(i, w.k1 - 1, bvc.REG_OPEN_K)
            if p_end != p_end:
                for a in reversed(aggs):
                    px = a.stock_px.get(s)
                    if px is not None and px[a.close_k] == px[a.close_k]:
                        p_end = px[a.close_k]
                        break
            p0 = first.stock_prev.get(s, NAN) if first is not None else (today_prev[i] if today_prev else NAN)
            if p_end != p_end:
                p_end = p0
            ret = (p_end / p0 - 1.0) if (p0 == p0 and p0 > 0 and p_end == p_end) else None
            rows.append(({"gross": gross, "net": net, "est": est}, ret))
        sp = (rows, aggs, use_book)
        self._frames[key] = sp
        return sp

    def _span_group(self, g: int, w, lane: str, mg: float, sp) -> dict:
        r = reads.span_group(self.tree, g, sp[0], self.weights, self.symbols, mg)
        base = {}
        if self.tables is not None and len(self.tables):
            ret = r["ret_pct"] / 100.0 if r["ret_pct"] is not None else None
            base = self.tables.span_read(g, w.dates[0], len(w.dates), w.k1, r["gross_usd"], r["net_usd"], ret,
                                         daily=self.daily if w.tf == "1m" else None, frac=w.frac,
                                         close=bvc.regular_close_k(w.trade_date))
        r = self._finish(r, g, w, base)
        r["rvol_basis"] = base.get("rvol_basis")
        r["sessions"] = len(w.dates)
        return r

    def _span_stock(self, i: int, w, lane: str, sp) -> dict:
        sw, ret = sp[0][i]
        base = (self.tables.stock_span_read(self.symbols[i], w.dates[0], len(w.dates), w.k1, sw["gross"], sw["net"],
                                            ret, w.frac, bvc.regular_close_k(w.trade_date)) if (self.tables is not None and len(self.tables)) else {})
        return self._stock_dict(i, sw["gross"], sw["net"], sw["est"], ret, base, False)

    def _reader(self, w, lane: str):
        """A window's reads: group(g), stock(i), every stock's sums and return (stocks), the market's dollars (mg), the
        tables of its baselines, the Unclassified group's dollars (ug), and for rotation rel(g, parent, excess) and
        steps(groups, parent).
        TODAY and 1H read a trade date's book; 1W and 1M add whole sessions."""
        from types import SimpleNamespace
        un = self.tree.index.get(T.UNCLASSIFIED)
        if w.dates:
            sp = self._span(w, lane)
            mg = sum(sw["gross"] for sw, _ in sp[0])
            dly = self.daily if w.tf == "1m" else None
            return SimpleNamespace(
                group=lambda g: self._span_group(g, w, lane, mg, sp), stock=lambda i: self._span_stock(i, w, lane, sp),
                stocks=sp[0], mg=mg, tables=self.tables,
                ug=sum(sp[0][i][0]["gross"] for i in self.tree.members[un]) if un is not None else 0.0,
                rel=lambda g, par, x: (self.tables.rel_span(g, par, len(w.dates), x, dly)
                                       if self.tables is not None else None),
                steps=lambda gs, par: self._span_steps(w, sp, gs, par))
        ctx = self._ctx(w)
        mg = self._market_gross(w, lane, ctx)
        tbl = ctx[2] if w.session == "reg" else None
        return SimpleNamespace(
            group=lambda g: self._group(g, w, lane, mg, ctx), stock=lambda i: self._stock_row(i, w, lane, ctx),
            stocks=self._stocks(w, lane, ctx), mg=mg, tables=ctx[2],
            ug=reads.lane_sums(ctx[0].window(w.k0, w.k1, un, self._keep(w)), lane)[0] if un is not None else 0.0,
            rel=lambda g, par, x: (tbl.rel_read(g, par, w.k0, w.k1, x, bvc.regular_close_k(w.trade_date))
                                   if (tbl is not None and len(tbl)) else None),
            steps=lambda gs, par: rotation.excess(
                rotation.book_steps(ctx[0], self.tree, self.weights, ctx[1], gs, par, w.k0, w.k1, 1,
                                    reg=w.session == "reg"), gs, par))

    def _span_steps(self, w, sp, groups: list[int], par: int) -> dict:
        """1W: 30-minute steps of the window's sessions; 1M: whole sessions (today's part from its book)."""
        step = 6 if w.tf == "1w" else 0
        dates = set(w.dates)
        series = {g: (self.tables.span_steps(g, dates, step) if self.tables is not None else {}) for g in groups + [par]}
        if sp[2]:
            bk = self.book
            prev = self._ctx(sessions.today_window(self.host.now(), "reg"))[1]
            today = rotation.book_steps(bk, self.tree, self.weights, prev, groups, par, bvc.REG_OPEN_K, w.k1, step)
            for g, ss in today.items():
                series.setdefault(g, {}).update({(bk.date, j): v for j, v in ss.items()})
        return rotation.excess(series, groups, par)

    def _market_gross(self, w, lane: str, ctx) -> float:
        return reads.lane_sums(ctx[0].window(w.k0, w.k1, 0, self._keep(w)), lane)[0]

    def version(self, p: dict) -> tuple:
        """What a read of `p` follows: the data's generation and its window, which the clock moves without new data
        (the last session let go at 09:30, a weekend's 1W, the auction's bucket in): the ETag and the pushes."""
        try:
            w = self._window(p.get("tf") or "today", p.get("session") or "reg", self.host.now(),
                             p.get("lane") or self.s["api_default_lane"])
            return (self.gen, w.trade_date, w.k0, w.k1, round(w.frac, 3), w.pinned, tuple(w.dates), w.auction_pending)
        except Exception:  # noqa: BLE001 - a read with no window (or the book moving under it): its generation
            return (self.gen,)

    def _window_out(self, w, now: float) -> dict:
        nxt = clock.next_us_regular_open(now) if w.pinned else None
        out = {"basis": "us_trade_date", "trade_date": w.trade_date.isoformat(), "start": _iso(w.start),
               "end": _iso(w.end), "pinned": w.pinned, "label": w.label, "next_regular_open": _iso(nxt),
               "sessions": len(w.dates) or 1, "auction_pending": w.auction_pending}
        if w.session == "night":
            out["next_night_open"] = _iso(sessions.next_night_start(now)) if w.pinned else None
        return out

    def _warmup(self, tbl) -> dict:
        b = self.backfill
        return {"baseline_sessions": len(tbl) if tbl is not None else 0, "history": {"done": b["done"], "of": b["of"],
                "state": b["state"]}, "rvol_at": tables.MIN_RVOL_DAYS, "z_at": tables.MIN_Z_DAYS}

    def snapshot(self, tf: str = "today", level: str = "sector", parent: str = T.MARKET, session: str = "reg",
                 lane: str | None = None, sort: str | None = None, limit: int | None = None,
                 edges: str | None = None) -> dict:
        lane = lane or self.s["api_default_lane"]
        basis = edges or self.s["edges_basis"]
        now = self.host.now()
        w = self._window(tf, session, now, lane)
        if level == "next":
            parent, level = self._next(parent)
        key = (self.gen, "snapshot", tf, level, parent, session, lane, sort, limit, basis,
               (w.trade_date, w.k0, w.k1, round(w.frac, 3), w.pinned, w.dates))
        frames = self._frames
        if key in frames:
            frames.move_to_end(key)
            return frames[key]
        if parent not in self.tree.index:
            raise KeyError(parent)
        rd = self._reader(w, lane)
        grp, stk, mg, tbl, ug = rd.group, rd.stock, rd.mg, rd.tables, rd.ug
        mkt = grp(0)
        p = self.tree.index[parent]
        pg = mkt if p == 0 else grp(p)                                      # the group drilled into (its own read)
        path, a = [], p                                                     # ...and its ancestors (the breadcrumb)
        while a is not None:
            up = self.tree.parent[a]                # (an only child: the tab passes it going up or down)
            path.append({"id": self.tree.ids[a], "name": self.tree.name[a],
                         "single": up is not None and len(self.tree.children[up]) == 1})
            a = self.tree.parent[a]
        edge_list, no_edge = [], {}
        if level != "stock" and not self._rows_for(level, parent):
            level = "stock"                         # (no groups at that level below it: its stocks)
        if level == "stock":
            rows = [stk(i) for i in self._rows_for("stock", parent)]
        else:
            gs = self._rows_for(level, parent)
            rows = [grp(g) for g in gs]
            pr = pg.get("ret_pct")
            for g, r in zip(gs, rows):                                       # rotation: against the parent
                x = (r["ret_pct"] - pr) / 100.0 if (r.get("ret_pct") is not None and pr is not None) else None
                r["rel_z"] = rd.rel(g, p, x)
            if basis != "none" and rows:
                part = [self.tree.index[i] for i in rotation.eligible(rows, basis)[0]]
                steps = rd.steps(part, p) if part else {}
                edge_list, no_edge = rotation.edges(rows, basis, {self.tree.ids[g]: s for g, s in steps.items()},
                                                    "the market" if p == 0 else self.tree.name[p])
                if w.session != "reg" and basis != "flow":      # (EXT, ALL, NIGHT: no price z at all, warmed up or not)
                    no_edge = {g: ({"code": "session", "text": rotation.EXCLUDED_TEXT["session"]}
                                   if r["code"] == "no_value" else r) for g, r in no_edge.items()}
        key_fn = {"net": lambda r: -abs(r.get("net_usd") or 0), "flow_z": lambda r: -abs(r.get("flow_z") or 0),
                  "rvol": lambda r: -(r.get("rvol") or 0), "z": lambda r: -abs(r.get("z") or 0)}.get(sort or "",
                                                                                                    lambda r: -(r.get("gross_usd") or 0))
        rows.sort(key=key_fn)
        total = len(rows)
        if limit:
            rows = rows[:limit]
        out = {"schema": CONTRACT_ID, "gen": self.gen, "generated_at": _iso(now), "tf": tf, "level": level,
               "parent": parent, "session": session, "lane": lane, "window": self._window_out(w, now),
               "freshness": self.freshness(w), "warmup": self._warmup(tbl),
               "taxonomy": {**self._taxonomy_out(),
                            "unclassified_share": (0.0 if T.UNCLASSIFIED not in self.tree.index
                                                   else (ug / mg) if mg else None),
                            "approx_share": (self._approx_gross(rd) / mg) if mg else None,
                            **({"ssga_share": (self._approx_gross(rd, "ssga") / mg) if mg else None}
                               if self.fallback() else {})},
               "market": {k: mkt.get(k) for k in ("gross_usd", "net_usd", "phi", "flow_z", "rvol", "ret_pct", "z",
                                                   "breadth", "est_share", "members", "traded", "baseline_sessions")},
               "parent_group": {k: pg.get(k) for k in ("id", "name", "level", "gross_usd", "net_usd", "phi", "flow_z",
                                                       "rvol", "ret_pct", "z", "breadth", "est_share", "members",
                                                       "traded", "share", "baseline_sessions", "breadth_daily")},
               "path": path[::-1],
               **({"etf_activity": ea} if level == "sector" and p == 0 and (ea := self._funds(tf, w, lane, now)) else {}),
               "edges": edge_list, "no_edge": no_edge, "edges_basis": basis,
               ("stocks" if level == "stock" else "groups"): rows, "rows_total": total, "truncated": len(rows) < total,
               "method": {"flow": f"BVC on 5-min buckets: net = {bvc.NET_SIZE:g}·$·(2Φ(r/σ5)−1), a weak estimate "
                                  "of the signed trades' net, at its size; closing-auction bucket net = 0",
                          "live": "IEX 1-min bars ÷ each stock's learned IEX share; the newest 16-21 min only"},
               "notices": self.notices()}
        frames[key] = out
        while len(frames) > 64:
            frames.popitem(last=False)
        return out

    def group(self, gid: str, tf: str = "today", session: str = "reg", lane: str | None = None) -> dict:
        lane = lane or self.s["api_default_lane"]
        now = self.host.now()
        w = self._window(tf, session, now, lane)
        g = self.tree.index.get(gid)
        if g is None:
            raise KeyError(gid)
        grp = self._reader(w, lane).group
        r = grp(g)
        r["children"] = [grp(c) for c in self.tree.children[g]]
        return {"schema": CONTRACT_ID, "gen": self.gen, "generated_at": _iso(now), "tf": tf, "session": session,
                "lane": lane, "window": self._window_out(w, now), "group": r, "notices": self.notices()}

    def stock(self, sym: str, tf: str = "today", session: str = "reg", lane: str | None = None) -> dict:
        lane = lane or self.s["api_default_lane"]
        i = self.sym_index.get(sym.upper())
        if i is None:
            raise KeyError(sym)
        now = self.host.now()
        w = self._window(tf, session, now, lane)
        return {"schema": CONTRACT_ID, "gen": self.gen, "generated_at": _iso(now), "tf": tf, "session": session,
                "lane": lane, "window": self._window_out(w, now), "stock": self._reader(w, lane).stock(i),
                "notices": self.notices()}

    def movers(self, tf: str = "today", by: str | None = None, level: str = "stock", n: int = 10, session: str = "reg",
               lane: str | None = None) -> dict:
        """The extremes of a level on both sides, by flow z, net dollars, rvol or z (of those that traded). Not said:
        by flow z, and by net where there is none (a stock's over TODAY and 1H)."""
        by = by or ("net" if level == "stock" and tf in ("today", "1h") else "flow_z")
        snap = self.snapshot(tf, level, T.MARKET, session, lane)
        key = MOVER_KEYS[by]
        have = sorted((r for r in (snap.get("stocks") or snap.get("groups") or [])
                       if r.get(key) is not None and r.get("gross_usd")), key=lambda r: r[key])
        return {"schema": CONTRACT_ID, "gen": snap["gen"], "generated_at": snap["generated_at"], "tf": tf,
                "level": level, "by": by, "session": session, "lane": snap["lane"], "window": snap["window"],
                "top": have[::-1][:n], "bottom": have[:n], "notices": self.notices()}

    def taxonomy_view(self, depth: int = 4) -> dict:
        t = self.tree
        lv = ("market",) + T.LEVELS[:max(0, min(4, depth))]
        groups = [{"id": t.ids[g], "name": t.name[g], "level": t.level[g],
                   "parent": None if t.parent[g] is None else t.ids[t.parent[g]], "members": len(t.members[g])}
                  for g in range(len(t)) if t.level[g] in lv]
        return {"schema": CONTRACT_ID, "taxonomy": self._taxonomy_out(), "groups": groups, "notices": self.notices()}

    def freshness(self, w=None) -> dict:
        """How far the data reach (`w`: the window read: the night session's have their own edge; it and the extended
        hours have no estimate)."""
        bk = self.book
        ck = None if (bk is None or self.confirmed_k is None) else _iso(bvc.bucket_start(bk.date, self.confirmed_k))
        err, sec, live = self.nowcast_err, self.nowcast_err_sec, self.live_through
        if w is not None and w.session in ("night", "ext"):
            err, sec, live = (), (), None
        if w is not None and w.session == "night":
            ck = _iso(self.night.edge())
        return {"status": self.state, "confirmed_through": ck, "live_through": _iso(live),
                "lanes": {"live": "on" if self.hot() else "off", "confirmed": "on" if self.active else "off",
                          "night": "on" if (self.night.book is not None and not self.night.off()) else "off"},
                "night_open": self.night.open(),
                "nowcast_median_err_pct": (statistics.median(err) * 100.0) if err else None,
                "nowcast_sector_median_err_pct": (statistics.median(sec) * 100.0) if sec else None,
                "nowcast_buckets": len(err)}

    def _signed_state(self) -> dict:
        """How far the funds' own trades are in: today, and how many of history's newest sessions."""
        if not self.etf.by_trades or self.book is None:
            return {"on": self.etf.by_trades, "through": None, "sessions": 0, "of": signed.SESSIONS}
        d = self.etf.day(self.book.date)
        return {"on": True, "through": _iso(bvc.bucket_start(d.date, d.k)) if d.k > signed.OPEN else None, "of": signed.SESSIONS,
                "sessions": sum(self.etf.day(x).whole for x in self._history_dates(d.date)[:signed.SESSIONS])}

    def status(self) -> dict:
        return {"schema": CONTRACT_ID, "state": self.state, "detail": self.detail, "active": self.active,
                "night": self.night_state(),
                "labels": {**self.labels, "gate": (self.finnhub or {}).get("loo"),
                           "approx_stocks": sum(1 for c in self.cls.values() if c.get("approx"))},
                "enabled": True, "universe": {"stocks": len(self.symbols), "as_of": (self.universe or {}).get("as_of"),
                                              "candidates": (self.universe or {}).get("candidates")},
                "taxonomy": {**self._taxonomy_out(), "quality": (self.taxonomy or {}).get("quality"),
                             "contact": bool(str(self.s.get("contact") or "").strip()),
                             "review": bool((self.taxonomy or {}).get("review")),
                             "review_reason": (self.taxonomy or {}).get("review_reason")},
                "history_sessions": len(self.tables or []), "backfill": dict(self.backfill),
                "warmup": self._warmup(self.tables), "freshness": self.freshness() if self.book else None,
                "fund_stream": {"funds": len(self.tap.symbols), "trades": self.tap.trades,
                                "why": self.tap.why or ("" if self.tap.symbols else "waiting for the map's stream"
                                                        if self._lent else "nobody watches the live estimate now")},
                "fund_trades": self._signed_state(),
                "budget": self.budget.status(), "quarantined": sorted(self.quarantine), "errors": list(self.errors),
                "requests": self.counters["requests"]}
