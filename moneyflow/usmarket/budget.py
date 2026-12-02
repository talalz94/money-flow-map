"""The US view's own Alpaca request budget (this module only: the map's requests are never counted or held).

- A token bucket: `per_min` a minute (default 40 of the key's 200), a burst of 10.
- A 429 pauses this module alone: its Retry-After, or 60 s doubling to 15 minutes; the rate is then halved and
  2 a minute are added back every 5 minutes.
- X-RateLimit-Remaining under 50 (the header is there on the Basic plan's answers): wait for X-RateLimit-Reset.
- Nothing until the map's history is in (the host says when): its start-up downloads come first.
- The lanes in order of priority (live, confirmed, catch-up, back-fill, reference): a request waits while one of a
  lane before it is waiting, so history running beside the lanes never holds them up.
- Per-lane counters over the last 60 s and 60 min (status)."""
from __future__ import annotations

import asyncio
import time
from collections import deque

LANES = ("live", "confirmed", "catchup", "backfill", "reference")
PRIORITY = {lane: p for p, lane in enumerate(LANES)}


class Budget:
    def __init__(self, per_min: float = 40.0, burst: int = 10, now=time.monotonic, wall=time.time, sleep=None):
        self.per_min = float(per_min)
        self.rate = self.per_min                    # current (after a 429: halved, then restored)
        self.burst = burst
        self.tokens = float(burst)
        self.now, self.wall = now, wall
        self.sleep = sleep or asyncio.sleep
        self.t_last = now()
        self.paused_until = 0.0                     # monotonic
        self.backoff = 0.0
        self.restore_at = 0.0
        self.hist = {lane: deque() for lane in LANES}
        self.waiting = [0] * len(LANES)             # requests waiting, by lane priority
        self.ready = lambda: True                   # the host: the map's history is in

    def _refill(self) -> None:
        t = self.now()
        self.tokens = min(self.burst, self.tokens + (t - self.t_last) * self.rate / 60.0)
        self.t_last = t
        if self.rate < self.per_min and self.restore_at and t >= self.restore_at:
            self.rate = min(self.per_min, self.rate + 2.0)
            self.restore_at = t + 300.0

    def wait_s(self) -> float:
        """How long the next request has to wait (0: now)."""
        self._refill()
        t = self.now()
        if t < self.paused_until:
            return self.paused_until - t
        if self.tokens >= 1.0:
            return 0.0
        return (1.0 - self.tokens) * 60.0 / max(self.rate, 0.1)

    async def acquire(self, lane: str = "confirmed") -> None:
        p = PRIORITY.get(lane, PRIORITY["catchup"])
        self.waiting[p] += 1
        try:
            while True:
                if not self.ready():
                    await self.sleep(2.0)
                    continue
                w = self.wait_s()
                if w <= 0 and not any(self.waiting[:p]):
                    self.tokens -= 1.0
                    self._count(lane)
                    return
                await self.sleep(min(w, 5.0) if w > 0 else 0.05)    # (a lane before it takes the token first)
        finally:
            self.waiting[p] -= 1

    def _count(self, lane: str) -> None:
        t = self.now()
        h = self.hist.setdefault(lane, deque())
        h.append(t)
        while h and t - h[0] > 3600:
            h.popleft()

    def note_headers(self, rl: dict) -> None:
        """An answer's X-RateLimit-* headers: under 50 left, wait for the reset (epoch seconds)."""
        try:
            left = int(rl.get("x-ratelimit-remaining"))
            reset = float(rl.get("x-ratelimit-reset"))
        except (TypeError, ValueError):
            return
        if left < 50:
            self.paused_until = max(self.paused_until, self.now() + max(0.0, min(60.0, reset - self.wall())))

    def note_429(self, retry_after: float | None = None) -> None:
        self.backoff = min(900.0, self.backoff * 2 if self.backoff else 60.0)
        self.paused_until = self.now() + (retry_after if retry_after else self.backoff)
        self.rate = max(1.0, self.rate / 2.0)
        self.restore_at = self.paused_until + 300.0

    def note_ok(self) -> None:
        self.backoff = 0.0

    def counters(self) -> dict:
        t = self.now()
        return {lane: {"last_60s": sum(1 for x in h if t - x <= 60), "last_60min": len(h)} for lane, h in self.hist.items()}

    def status(self) -> dict:
        self._refill()
        return {"per_min": self.per_min, "rate_now": round(self.rate, 1), "tokens": round(self.tokens, 2),
                "paused_s": round(max(0.0, self.paused_until - self.now()), 1), "lanes": self.counters()}
