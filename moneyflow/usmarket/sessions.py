"""The US view's windows (pure), on the shared session calendar (moneyflow.clock: no second calendar).

TODAY follows the trade date, by session set:
  reg  the latest regular session, 09:30 to the close, the closing-auction bucket included (16:00-16:05)
  ext  the current trade date's pre-market (04:00-09:30) and post-market (from 16:05 to the late session's end)
  all  04:00 to the late session's end
Outside its hours a set is pinned to its last trade date's whole session ("LAST SESSION · Tue 8 Dec · final"):
the latest full US session stays on screen until the next one starts. 1H: the last 12 buckets (an hour) to now;
under reg with the session shut, pinned to the session's last hour (15:05-16:05)."""
from __future__ import annotations

import datetime as dt
from dataclasses import dataclass

from .. import clock
from . import bvc

SESSIONS = ("reg", "ext", "all")


@dataclass(frozen=True)
class Window:
    tf: str
    session: str
    trade_date: dt.date
    k0: int                     # first bucket (inclusive)
    k1: int                     # end bucket (exclusive)
    pinned: bool                # the session is shut: its last trade date's, final
    start: float
    end: float
    label: str

    def buckets(self) -> list[int]:
        return list(range(self.k0, self.k1))


def trading_date_on_or_before(d: dt.date) -> dt.date:
    while not clock.is_us_trading_day(d):
        d -= dt.timedelta(days=1)
    return d


def current_trade_date(now: float) -> dt.date:
    """The trade date the day session now belongs to, or the last one (a weekend, a holiday, the night: the
    previous trading day's figures stay on screen)."""
    d = clock.at(now, clock.NY)
    day = d.date()
    if clock.is_us_trading_day(day) and d.hour >= 4:
        return day
    return trading_date_on_or_before(day - dt.timedelta(days=1))


def in_set(session: str, td: dt.date, k: int) -> bool:
    """Does bucket k belong to the session set on trade date td?"""
    close = bvc.regular_close_k(td)
    if session == "reg":
        return bvc.REG_OPEN_K <= k <= close
    if session == "ext":
        return k < bvc.REG_OPEN_K or close < k < bvc.late_end_k(td)
    return 0 <= k < bvc.late_end_k(td)


AUCTION_CONFIRMED_K = 4         # buckets after the close the reg window stays live: the auction's full-market bar
                                # arrives ~16:21 (the confirmed lane is 16-21 minutes late)


def _label(start: float, name: str, pinned: bool, since: str) -> str:
    day = clock.at(start, clock.NY).strftime("%a %d %b").replace(" 0", " ")
    return f"LAST SESSION · {day} · {name} · final" if pinned else f"{day} · {name} · since {since} New York"


def today_window(now: float, session: str = "reg") -> Window:
    d = clock.at(now, clock.NY)
    day = d.date()
    traded_today = clock.is_us_trading_day(day) and d.hour >= 4
    td = day if traded_today else trading_date_on_or_before(day - dt.timedelta(days=1))
    k_now = bvc.bucket_of(now, td) if traded_today else None        # the bucket in progress (04:00-20:00)
    if session == "reg":
        if k_now is not None and k_now < bvc.REG_OPEN_K:            # before today's open: the last session, final
            td, k_now = trading_date_on_or_before(td - dt.timedelta(days=1)), None
        close = bvc.regular_close_k(td)
        k0, k1 = bvc.REG_OPEN_K, close + 1
        live = k_now is not None and k_now <= close + AUCTION_CONFIRMED_K
        name, since = "regular", "09:30"
    else:
        k0, k1 = 0, bvc.late_end_k(td)
        live = k_now is not None and k_now < k1
        name, since = ("pre- and post-market" if session == "ext" else "04:00-20:00"), "04:00"
    end_k = min(k1, k_now + 1) if live else k1
    start, end = bvc.bucket_start(td, k0), (min(now, bvc.bucket_start(td, end_k)) if live else bvc.bucket_start(td, end_k))
    return Window("today", session, td, k0, end_k, not live, start, end, _label(start, name, not live, since))


def hour_window(now: float, session: str = "reg") -> Window:
    """The last hour (12 buckets) to now; under reg with the session shut: its last hour, pinned (before today's
    open: the last session's, as TODAY shows it)."""
    td = current_trade_date(now)
    k_now = bvc.bucket_of(now, td) if clock.at(now, clock.NY).date() == td else None
    if session == "reg" and k_now is not None and k_now < bvc.REG_OPEN_K:
        td, k_now = trading_date_on_or_before(td - dt.timedelta(days=1)), None
    close = bvc.regular_close_k(td)
    if session == "reg" and (k_now is None or not (bvc.REG_OPEN_K <= k_now <= close)):
        k1 = close + 1
        k0 = k1 - 12
        start, end = bvc.bucket_start(td, k0), bvc.bucket_start(td, k1)
        day = clock.at(start, clock.NY).strftime("%a %d %b").replace(" 0", " ")
        return Window("1h", session, td, k0, k1, True, start, end, f"LAST SESSION'S LAST HOUR · {day} · final")
    k1 = (k_now + 1) if k_now is not None else bvc.late_end_k(td)
    k0 = max(0, k1 - 12)
    start, end = bvc.bucket_start(td, k0), min(now, bvc.bucket_start(td, k1))
    return Window("1h", session, td, k0, k1, k_now is None, start, end, "the last hour")
