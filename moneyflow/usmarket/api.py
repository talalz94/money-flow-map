"""The US view's API under /api/v1/us: GET only, so the map's guard gives it the token, the Host allow-list, CORS
and the idle touch. Derived figures only (no raw bars or trades), `moneyflow.us/1`; changes within v1 are
additive. Any request but the index and the schema is a use (it turns the module on for the run).

  /api/v1/us                       index and capabilities
  /api/v1/us/status                lanes, freshness, budget, warm-up, quarantined symbols, errors
  /api/v1/us/taxonomy?depth=       the tree
  /api/v1/us/snapshot?tf=&level=&parent=&session=&lane=&sort=&limit=
  /api/v1/us/groups/{id}?tf=&session=&lane=
  /api/v1/us/groups/{id}/stocks?tf=&session=&lane=&sort=&limit=
  /api/v1/us/stocks/{symbol}?tf=&session=&lane=
  /api/v1/us/movers?tf=&by=&level=&n=&session=&lane=   the extremes of a level on both sides
  /api/v1/us/schema                the JSON Schema
  /api/v1/us/sse?topic=snapshot&tf=&level=&parent=&session=&lane=   Server-Sent Events, on change, at most every 5 s

Errors: {"error": {"code", "message", "retry_after_s"}}; 400 lists the allowed values; 404 an unknown id; 503
`us_market_unavailable` with the module's state. Answers carry an ETag (If-None-Match: 304)."""
from __future__ import annotations

import asyncio
import hashlib
from pathlib import Path

from aiohttp import web

from .. import jsonutil
from . import CONTRACT_ID
from .service import NotReady
from .tree import MARKET

SCHEMA_FILE = Path(__file__).resolve().parents[1] / "schema" / "us.schema.json"
ALLOWED = {"tf": ("today", "1h", "1w", "1m"), "session": ("reg", "ext", "all"), "lane": ("live", "confirmed"),
           "level": ("sector", "industry_group", "industry", "sub_industry", "stock"),
           "sort": ("gross", "net", "flow_z", "rvol", "z"), "by": ("flow_z", "net", "rvol", "z"),
           "edges": ("relative", "absolute", "flow", "none")}
SPANS = ("1w", "1m")                    # whole regular sessions: session=reg only
SSE_MIN_S, KEEPALIVE_S = 5.0, 15.0


class BadParam(Exception):
    pass


def _body(obj) -> str:
    return jsonutil.dumps(obj)


def _err(code: str, message: str, status: int, retry_after: float | None = None) -> web.Response:
    return web.Response(text=_body({"error": {"code": code, "message": message, "retry_after_s": retry_after}}),
                        content_type="application/json", status=status)


def _params(request) -> dict:
    q = request.query
    out = {}
    for name, allowed in ALLOWED.items():
        v = q.get(name)
        if v is None:
            continue
        if v not in allowed:
            raise BadParam(f"{name} must be one of {', '.join(allowed)}")
        out[name] = v
    if "limit" in q:
        try:
            out["limit"] = max(1, min(500, int(q["limit"])))
        except ValueError:
            raise BadParam("limit must be a number (1..500)") from None
    if "n" in q:
        try:
            out["n"] = max(1, min(100, int(q["n"])))
        except ValueError:
            raise BadParam("n must be a number (1..100)") from None
    if out.get("tf") in SPANS and out.get("session", "reg") != "reg":
        raise BadParam("tf=1w and tf=1m read whole regular sessions: session must be reg")
    return out


def add_routes(app: web.Application, service, idle, cors: str = "*") -> None:
    stopping = asyncio.Event()

    async def _stop(_app):
        stopping.set()
    app.on_shutdown.append(_stop)

    def unavailable() -> web.Response | None:
        if service.state == "failed":
            return _err("us_market_unavailable", f"failed: {service.detail}", 503)
        if not service.ready():
            return _err("us_market_unavailable", f"warming up: {service.detail}", 503, retry_after=10)
        return None

    def answer(request, obj) -> web.Response:
        tag = '"' + hashlib.sha1(f"{service.gen}|{request.path_qs}".encode()).hexdigest()[:16] + '"'
        if request.headers.get("If-None-Match") == tag:
            return web.Response(status=304, headers={"ETag": tag})
        return web.Response(text=_body(obj), content_type="application/json", headers={"ETag": tag})

    async def index(request):
        return web.Response(text=_body({
            "schema": CONTRACT_ID, "state": service.state, "active": service.active,
            "capabilities": {"tf": list(ALLOWED["tf"]), "sessions": list(ALLOWED["session"]), "lanes": list(ALLOWED["lane"]),
                             "levels": list(ALLOWED["level"]), "default_lane": service.s["api_default_lane"],
                             "night": "off"},
            "endpoints": {"/api/v1/us/status": "lanes, freshness, budget, warm-up", "/api/v1/us/taxonomy?depth=": "the tree",
                          "/api/v1/us/snapshot?tf=&level=&parent=&session=&lane=&sort=&limit=": "groups (or stocks) of a level",
                          "/api/v1/us/groups/{id}": "one group and its children", "/api/v1/us/groups/{id}/stocks": "its stocks",
                          "/api/v1/us/stocks/{symbol}": "one stock", "/api/v1/us/schema": "the JSON Schema",
                          "/api/v1/us/movers?tf=&by=&level=&n=": "the extremes of a level on both sides",
                          "/api/v1/us/sse?topic=snapshot&...": "the snapshot as Server-Sent Events, on change"}}),
            content_type="application/json")

    async def status(request):
        service.activate()
        return web.Response(text=_body(service.status()), content_type="application/json")

    async def taxonomy(request):
        service.activate()
        if (r := unavailable()) is not None:
            return r
        try:
            depth = int(request.query.get("depth", "4"))
        except ValueError:
            return _err("bad_param", "depth must be 1..4", 400)
        return answer(request, service.taxonomy_view(depth))

    async def snapshot(request):
        try:
            p = _params(request)
        except BadParam as e:
            return _err("bad_param", str(e), 400)
        service.activate(p.get("lane"))
        if (r := unavailable()) is not None:
            return r
        try:
            return answer(request, service.snapshot(p.get("tf", "today"), p.get("level", "sector"),
                                                    request.query.get("parent", MARKET), p.get("session", "reg"),
                                                    p.get("lane"), p.get("sort"), p.get("limit"), p.get("edges")))
        except KeyError as e:
            return _err("not_found", f"unknown id {e.args[0]!r}", 404)
        except NotReady as e:
            return _err("us_market_unavailable", f"warming up: {e}", 503, retry_after=10)

    async def group(request):
        try:
            p = _params(request)
        except BadParam as e:
            return _err("bad_param", str(e), 400)
        service.activate(p.get("lane"))
        if (r := unavailable()) is not None:
            return r
        try:
            return answer(request, service.group(request.match_info["id"], p.get("tf", "today"),
                                                 p.get("session", "reg"), p.get("lane")))
        except KeyError as e:
            return _err("not_found", f"unknown id {e.args[0]!r}", 404)
        except NotReady as e:
            return _err("us_market_unavailable", f"warming up: {e}", 503, retry_after=10)

    async def group_stocks(request):
        try:
            p = _params(request)
        except BadParam as e:
            return _err("bad_param", str(e), 400)
        service.activate(p.get("lane"))
        if (r := unavailable()) is not None:
            return r
        try:
            return answer(request, service.snapshot(p.get("tf", "today"), "stock", request.match_info["id"],
                                                    p.get("session", "reg"), p.get("lane"), p.get("sort"),
                                                    p.get("limit", 100)))
        except KeyError as e:
            return _err("not_found", f"unknown id {e.args[0]!r}", 404)
        except NotReady as e:
            return _err("us_market_unavailable", f"warming up: {e}", 503, retry_after=10)

    async def stock(request):
        try:
            p = _params(request)
        except BadParam as e:
            return _err("bad_param", str(e), 400)
        service.activate(p.get("lane"))
        if (r := unavailable()) is not None:
            return r
        try:
            return answer(request, service.stock(request.match_info["symbol"], p.get("tf", "today"),
                                                 p.get("session", "reg"), p.get("lane")))
        except KeyError as e:
            return _err("not_found", f"unknown symbol {e.args[0]!r}", 404)
        except NotReady as e:
            return _err("us_market_unavailable", f"warming up: {e}", 503, retry_after=10)

    async def movers(request):
        try:
            p = _params(request)
        except BadParam as e:
            return _err("bad_param", str(e), 400)
        service.activate(p.get("lane"))
        if (r := unavailable()) is not None:
            return r
        try:
            return answer(request, service.movers(p.get("tf", "today"), p.get("by", "flow_z"), p.get("level", "stock"),
                                                  p.get("n", 10), p.get("session", "reg"), p.get("lane")))
        except NotReady as e:
            return _err("us_market_unavailable", f"warming up: {e}", 503, retry_after=10)

    async def schema(request):
        return web.Response(text=SCHEMA_FILE.read_text(encoding="utf-8"), content_type="application/json")

    async def sse(request):
        try:
            p = _params(request)
        except BadParam as e:
            return _err("bad_param", str(e), 400)
        if request.query.get("topic", "snapshot") != "snapshot":
            return _err("bad_param", "topic must be snapshot", 400)
        service.activate(p.get("lane"))
        resp = web.StreamResponse(headers={"Content-Type": "text/event-stream", "Cache-Control": "no-store",
                                           "X-Accel-Buffering": "no"})
        if cors:
            resp.headers["Access-Control-Allow-Origin"] = cors
        await resp.prepare(request)
        idle.stream_opened()
        sent_gen, last_send, last_beat = None, 0.0, 0.0
        loop = asyncio.get_running_loop()
        try:
            while not stopping.is_set():
                t = loop.time()
                if p.get("lane") == "live":
                    service.activate("live")             # (an open live stream keeps the live lane on)
                data = None
                if service.ready() and service.gen != sent_gen and t - last_send >= SSE_MIN_S:
                    try:
                        data = service.snapshot(p.get("tf", "today"), p.get("level", "sector"),
                                                request.query.get("parent", MARKET), p.get("session", "reg"),
                                                p.get("lane"), edges=p.get("edges"))
                    except NotReady:
                        data = None                  # (the last session is loading: sent once it is in)
                if data is not None:
                    await resp.write(f"event: snapshot\ndata: {_body(data)}\n\n".encode())
                    sent_gen, last_send, last_beat = service.gen, t, t
                elif t - last_beat >= KEEPALIVE_S:
                    await resp.write(b": keep-alive\n\n")
                    last_beat = t
                try:
                    await asyncio.wait_for(stopping.wait(), timeout=1.0)
                except asyncio.TimeoutError:
                    pass
        except (ConnectionResetError, RuntimeError, KeyError):
            pass
        finally:
            idle.stream_closed()
        return resp

    r = app.router
    r.add_get("/api/v1/us", index)
    r.add_get("/api/v1/us/", index)
    r.add_get("/api/v1/us/status", status)
    r.add_get("/api/v1/us/taxonomy", taxonomy)
    r.add_get("/api/v1/us/snapshot", snapshot)
    r.add_get("/api/v1/us/groups/{id}", group)
    r.add_get("/api/v1/us/groups/{id}/stocks", group_stocks)
    r.add_get("/api/v1/us/stocks/{symbol}", stock)
    r.add_get("/api/v1/us/movers", movers)
    r.add_get("/api/v1/us/schema", schema)
    r.add_get("/api/v1/us/sse", sse)
