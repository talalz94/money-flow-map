"""The US stock-market money-flow view: where dollars traded in US stocks and which way they leaned, from
the market down to sectors, industry groups, industries, sub-industries and single stocks (its own tab and
API). A module of its own beside the map: its own Alpaca REST lanes, request budget and cache folder; the
map's REST helpers, Hub, tick and saves are not touched, and of its stream only the channels its own symbols leave
free are used (the sector funds' trades, while someone watches: tap.py). Off unless `[us_market] enabled`.

Phase 0: the shared session calendar (moneyflow.clock: the US sessions, the night from 23/5's launch, the
20:00 trade date) and a read-only probe of what the keys' plan gives (python -m moneyflow.usmarket probe)."""
from __future__ import annotations

CONTRACT_ID = "moneyflow.us/1"


def enabled(cfg: dict) -> bool:
    """The kill switch: `[us_market] enabled` (off by default)."""
    u = cfg.get("us_market")
    return isinstance(u, dict) and u.get("enabled") is True     # (only a real true: a string "false" is not on)


def create(engine):
    """The service, with its connector, for the map's engine (no I/O: nothing runs before first use)."""
    from .connector import UsMarketConnector
    from .host import EngineHost
    from .service import UsMarketService
    svc = UsMarketService(EngineHost(engine), engine.cfg)
    svc.connector = UsMarketConnector(engine.ctx, svc)
    return svc
