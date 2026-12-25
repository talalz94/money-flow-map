"""The US view on its own (Phase 4 option, off unless started): python -m moneyflow.usmarket serve [--port 8766].

Its own process: its own HTTP session, the same keys and data folder, no map (it never waits for the map's history
or reads the map's Alpaca flags: the map's own process keeps those). Only one of the two should run the view at a
time, as each asks Alpaca for its own: the key's 200 requests a minute are shared. The map's request guard (the
Host allow-list, the token, CORS) in front of the same API and a page of the view alone (/us.html)."""
from __future__ import annotations

import asyncio
import time
from pathlib import Path

from aiohttp import web

STATIC = Path(__file__).resolve().parents[1] / "static"


class StandaloneHost:
    """What the service needs, without a map: the session, keys, the clock, the data folder."""

    def __init__(self, session, keys, data_dir: Path):
        self.session, self.keys, self.data_dir = session, keys, Path(data_dir)

    def now(self) -> float:
        return time.time()

    def map_ready(self) -> bool:
        return True                             # (no map whose start-up downloads come first)

    def alpaca_flags(self) -> dict:
        return {}

    def lend_stream(self, symbols: list[str], guest) -> bool:
        return False                            # (no map, no stream: the key's one is the map's)


class _Kick:
    """The connector's kick() for the round loop below: a new use or a finished history session wakes it."""

    def __init__(self):
        self.event = asyncio.Event()

    def kick(self) -> None:
        self.event.set()


async def rounds(service, stop: asyncio.Event) -> None:
    """The service's rounds, as the map's connector runs them: one, then its interval (a kick ends the wait)."""
    k = service.connector
    while not stop.is_set():
        try:
            worked = await service.round()
        except Exception as e:  # noqa: BLE001 - a round's failure: logged by the service, the next one goes on
            service._err("round", e)
            worked = False
        delay = 0.0 if worked else service.next_interval()
        if delay > 0:
            k.event.clear()
            try:
                await asyncio.wait_for(k.event.wait(), timeout=delay)
            except asyncio.TimeoutError:
                pass


def make_app(service, cfg: dict) -> web.Application:
    """The guard, the US API and the view's own page."""
    from ..idle import IdleGuard
    from ..server import make_guard
    from . import api
    scfg = cfg.get("server", {})
    idle = IdleGuard(0)                         # (no auto-stop: this server runs until it is stopped)
    guard, cors = make_guard(scfg, idle)
    app = web.Application(middlewares=[guard])
    api.add_routes(app, service, idle, cors)

    async def page(request):
        qs = request.query_string                   # (?token= kept: the page reads it from its own address)
        raise web.HTTPFound("/us.html" + (f"?{qs}" if qs else ""))      # (a #/us/... stays: the browser keeps it)

    async def us_page(request):
        return web.FileResponse(STATIC / "us.html")
    app.router.add_get("/", page)
    app.router.add_get("/us.html", us_page)
    app.router.add_static("/static/", STATIC)
    return app


async def serve(cfg: dict, keys, data_dir: Path, host: str = "127.0.0.1", port: int = 8766) -> None:
    import aiohttp
    from .service import UsMarketService
    conn = aiohttp.TCPConnector(resolver=aiohttp.ThreadedResolver())
    async with aiohttp.ClientSession(connector=conn) as session:
        service = UsMarketService(StandaloneHost(session, keys, data_dir), cfg)
        service.connector = _Kick()
        stop = asyncio.Event()
        task = asyncio.get_running_loop().create_task(rounds(service, stop))
        runner = web.AppRunner(make_app(service, cfg))
        await runner.setup()
        await web.TCPSite(runner, host, port).start()
        print(f"US stocks view on http://{host}:{port}/  (Ctrl+C to stop)", flush=True)
        try:
            await asyncio.Event().wait()
        finally:
            stop.set()
            task.cancel()
            await service.stop()
            await runner.cleanup()
