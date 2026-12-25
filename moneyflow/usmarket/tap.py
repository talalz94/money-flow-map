"""The sector funds' single trades from the map's own Alpaca stream (IEX), while someone watches the live estimate: the minutes the
minute lane does not have yet, so that the funds' figures follow within seconds.

Never a stream of its own: the map's lends the channels its own symbols leave free (connectors/alpaca.py, FreeChannels).
Without them (none left, the map off, the view on its own, a break) the funds move with the minute lane, as before. Every
minute heard here is replaced by Alpaca's own minute bar once the lane has it, and that by SIP 16-21 minutes later.

A minute is built as Alpaca builds its bars: an odd lot (condition I) counts by its dollars and sets no price. Against its IEX
minute bars of two sessions (12,162 of the 18 funds'): every open the same, the close in 99.9%, the volume in 99.8%."""
from __future__ import annotations

from .. import clock

IEX = "V"                                       # its code on a trade


class Tap:
    """The guest of the map's stream. Written on the event loop (each minute's tuple replaced whole), read in the view's worker."""

    def __init__(self, symbols: list[str]):
        self.index = {s: i for i, s in enumerate(symbols)}
        self.symbols: list[str] = []            # heard now ([]: the stream is off)
        self.since: int | None = None           # the first whole minute heard without a break
        self.minutes: dict[tuple[int, int], tuple] = {}     # (fund, minute) -> (open, close, dollars)
        self.trades = 0
        self.why = ""                           # why it is off

    # ── what the stream says (connectors/alpaca.py) ───────────────────────────────────────────────
    def opened(self, now: float, symbols: list[str]) -> None:
        self.symbols, self.why = list(symbols), ""
        self.since, self.minutes = int(now // 60) + 1, {}       # (this minute was not heard from its start)

    def closed(self, why: str) -> None:
        self.symbols, self.since, self.minutes, self.why = [], None, {}, why

    def trade(self, m: dict) -> None:
        i = self.index.get(m["S"])
        if i is None or self.since is None or m.get("x", IEX) != IEX:       # (a paid feed's other venues: not IEX's part)
            return
        minute, p = int(clock.parse_iso(m["t"]) // 60), float(m["p"])
        if minute < self.since:
            return
        o, c, usd = self.minutes.get((i, minute), (None, None, 0.0))
        if "I" not in (m.get("c") or ()):
            o, c = p if o is None else o, p
        self.minutes[(i, minute)] = (o, c, usd + p * float(m.get("s") or 0))
        self.trades += 1

    # ── what the view asks ────────────────────────────────────────────────────────────────────────
    def runs_on(self, minute: int) -> bool:
        """Whether it has every minute from `minute` on (the first one the minute lane does not hold)."""
        return self.since is not None and self.since <= minute

    def newer(self, minute: int) -> dict[tuple[int, int], tuple]:
        """The minutes from `minute` on that have a price; the ones before are the lane's now (let go)."""
        got = dict(self.minutes)
        for key in got:
            if key[1] < minute:
                self.minutes.pop(key, None)
        return {key: x for key, x in got.items() if key[1] >= minute and x[1] is not None}
