"""What the US view needs from its host, and the adapter over the map's engine (the only module that touches it):
the HTTP session, the keys, the clock, the data folder, whether the map's history is in, the map's Alpaca flags
(read-only: the US view never sets them) and the free channels of the map's Alpaca stream (the sector funds: tap.py)."""
from __future__ import annotations

from .. import clock

READY_AFTER_S = 20.0                    # no request until 20 s after the map's history is in


class EngineHost:
    def __init__(self, engine):
        self.engine = engine

    @property
    def session(self):
        return self.engine.ctx.session

    @property
    def keys(self):
        return self.engine.keys

    @property
    def data_dir(self):
        return self.engine.data_dir

    def now(self) -> float:
        return self.engine.clock.now()

    def map_ready(self) -> bool:
        """The map's start-up downloads are done (and 20 s have passed) and no back-fill is running."""
        st = self.engine.seed_state or {}
        if st.get("state") != "done":
            return False
        fin = st.get("finished")
        if fin:
            try:
                if self.now() - clock.parse_iso(fin) < READY_AFTER_S:
                    return False
            except (TypeError, ValueError):
                pass
        return (self.engine.backfill_state or {}).get("state") in (None, "idle", "done")

    def alpaca_flags(self) -> dict:
        st = (self.engine.connectors or {}).get("alpaca")
        return {"auth_failed": bool(getattr(st, "auth_failed", False)),
                "rest_refused": bool(getattr(st, "rest_refused", False))}

    def lend_stream(self, symbols: list[str], guest) -> bool:
        """The channels the map's stream has free, for the trades of `symbols` (none: given back). False: no stream."""
        free = getattr((self.engine.connectors or {}).get("alpaca"), "free", None)
        if free is None:
            return False
        free.lend(symbols, guest)
        return True
