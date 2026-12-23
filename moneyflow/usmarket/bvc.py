"""Buckets and buying pressure (pure): the US view's 5-minute bucket clock, its gap and closing-auction rules, the
typical 5-minute move, and the bulk-volume classification (BVC) of each bucket's dollars into net buying pressure.

- A trade date's day session runs 04:00-20:00 New York: 192 five-minute buckets, each named by its start (k = 0 at
  04:00). The regular session is 09:30-16:00 (buckets 66..143), ending at 13:00 on an early-close day, whose late
  session ends at 17:00.
- A bucket's return is against the last close in the same session segment within the previous 30 minutes; the
  first bucket of a segment, or one after 30 minutes or more without a print, measures its own open to its close:
  an overnight gap is never booked as flow.
- net = NET_SIZE x $ x erf(clip(r / sigma5, +-8) / sqrt 2) = NET_SIZE x $ x (2 Phi(r / sigma5) - 1): an unchanged
  price gives 0. For each $1 of net the classification alone gives, the trades themselves (each signed against the
  quote it met) net about 20 cents on average over 5 minutes to an hour, less over a session: NET_SIZE, the size
  nearest to them over each of these (python -m moneyflow.usmarket tape measures it). The closing-auction bucket
  ([16:00, 16:05), or [13:00, 13:05) on an early close) has net 0: its dollars count as traded (reported as auction
  dollars), not as pressure.
- The bucket in progress scales sigma5 by sqrt(elapsed / 300 s).
Net buying pressure is an estimate: every trade has a buyer and a seller."""
from __future__ import annotations

import datetime as dt
import math

from .. import clock

BUCKET_S = 300
DAY_BUCKETS = 192                       # 04:00-20:00
REG_OPEN_K = 66                         # 09:30
SEGMENT_GAP_S = 30 * 60                 # a return across 30 minutes without a print: measured within the bucket
CLIP = 8.0
NET_SIZE = 0.2                          # (above; the day files and the export say which size theirs were measured with)
SQRT2 = math.sqrt(2.0)
PRE, REG, POST = "pre", "regular", "post"


def day_start(trade_date: dt.date) -> float:
    """Epoch of 04:00 New York on `trade_date` (bucket 0)."""
    return dt.datetime(trade_date.year, trade_date.month, trade_date.day, 4, 0, tzinfo=clock.NY).timestamp()


def bucket_of(ts: float, trade_date: dt.date) -> int | None:
    """The day-session bucket a moment falls in (None outside 04:00-20:00 of that trade date)."""
    k = int((ts - day_start(trade_date)) // BUCKET_S)
    return k if 0 <= k < DAY_BUCKETS else None


def bucket_start(trade_date: dt.date, k: int) -> float:
    return day_start(trade_date) + k * BUCKET_S


def regular_close_k(trade_date: dt.date) -> int:
    """The first bucket after the regular session: 16:00 (144), or 13:00 (108) on an early-close day."""
    return 108 if trade_date in clock.nyse_early_closes(trade_date.year) else 144


def late_end_k(trade_date: dt.date) -> int:
    """The end of the late (post-market) session: 20:00 (192), or 17:00 (156) on an early-close day."""
    return 156 if trade_date in clock.nyse_early_closes(trade_date.year) else DAY_BUCKETS


def segment(trade_date: dt.date, k: int) -> str | None:
    """pre | regular | post for a bucket of a trading day (None past the late session's end)."""
    if k < REG_OPEN_K:
        return PRE
    if k < regular_close_k(trade_date):
        return REG
    return POST if k < late_end_k(trade_date) else None


def is_auction(trade_date: dt.date, k: int) -> bool:
    """The closing-auction bucket: the first after the regular close (its print lands at 16:00:00)."""
    return k == regular_close_k(trade_date)


def bucket_return(o: float, c: float, prev_c: float | None, prev_k: int | None, k: int,
                  same_segment: bool) -> float:
    """ln(C / C_prev) against the last close of the same segment within 30 minutes; else ln(C / O)."""
    if c <= 0 or o <= 0:
        return 0.0
    if prev_c is not None and prev_c > 0 and prev_k is not None and same_segment and (k - prev_k) * BUCKET_S <= SEGMENT_GAP_S:
        return math.log(c / prev_c)
    return math.log(c / o)


def net_flow(dollars: float, r: float, sigma5: float, auction: bool = False) -> float:
    """NET_SIZE x the bucket's dollars x (2 Phi(r / sigma5) - 1). 0 for the closing auction, no dollars or no sigma."""
    if auction or dollars <= 0 or not sigma5 or sigma5 <= 0 or r != r:
        return 0.0
    x = max(-CLIP, min(CLIP, r / sigma5))
    return NET_SIZE * dollars * math.erf(x / SQRT2)


def sigma5(s_stock: float, u_slot: float, price: float, partial: float = 1.0) -> float:
    """A stock's typical 5-minute log move in a slot: its own level x the market's time-of-day profile, floored at
    half a tick (one cent; 0.01 cent below $1), and scaled by sqrt(elapsed share) for the bucket in progress."""
    tick = 0.01 if price >= 1.0 else 0.0001
    floor = 0.5 * tick / price if price > 0 else 0.0
    return max(s_stock * u_slot, floor) * math.sqrt(max(0.0, min(1.0, partial)))


# A generic U-shaped time-of-day profile for the regular session (78 buckets), RMS 1, standing in until the
# market's own (the cross-section of 20 sessions) exists: the open's first half hour and the last half hour
# move most. Pre- and post-market: flat 1 (their own profiles come with their history).
def generic_u(n: int = 78) -> list[float]:
    raw = [1.0 + 1.6 * math.exp(-i / 4.0) + 0.6 * math.exp(-(n - 1 - i) / 3.0) for i in range(n)]
    rms = math.sqrt(sum(v * v for v in raw) / n)
    return [v / rms for v in raw]


def smooth_normalise(profile: list[float]) -> list[float]:
    """Smooth a time-of-day profile over 3 buckets and scale it to RMS 1 (the market's own u_seg)."""
    n = len(profile)
    if n == 0:
        return []
    sm = [(profile[max(0, i - 1)] + profile[i] + profile[min(n - 1, i + 1)]) / 3.0 for i in range(n)]
    rms = math.sqrt(sum(v * v for v in sm) / n) or 1.0
    return [v / rms for v in sm]
