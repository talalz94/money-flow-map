"""The US view's API under /api/v1/us: GET only (and a WebSocket), so the map's guard gives it the token, the Host
allow-list, CORS and the idle touch. Derived figures only (no raw bars or trades), `moneyflow.us/1`; changes within
v1 are additive. Any request but the index and the schema is a use (it turns the module on for the run).

  /api/v1/us                       index and capabilities
  /api/v1/us/status                lanes, freshness, budget, warm-up, labels, quarantined symbols, errors
  /api/v1/us/taxonomy?depth=       the tree
  /api/v1/us/snapshot?tf=&level=&parent=&session=&lane=&sort=&limit=&edges=&fields=&format=
                                   (level=next: what a click on the parent opens: its groups, past any only child,
                                   or its stocks; the answer's parent and level say which)
  /api/v1/us/groups/{id}?tf=&session=&lane=&fields=
  /api/v1/us/groups/{id}/stocks?tf=&session=&lane=&sort=&limit=&fields=&format=
  /api/v1/us/stocks/{symbol}?tf=&session=&lane=
  /api/v1/us/movers?tf=&by=&level=&n=&session=&lane=&fields=&format=   the extremes of a level on both sides
                                   (session=reg|ext|all|night; night: 21:00-04:00, confirmed prices on either lane)
  /api/v1/us/history/{id}?res=1d|5m                                     a derived series of a group
  /api/v1/us/search?q=&limit=                                            stocks and groups by name or symbol
  /api/v1/us/export/{date}?format=json|csv|jsonl                         a session's group summary
  /api/v1/us/schema                the JSON Schema
  /api/v1/us/sse?topic=snapshot|group|movers|status&...   Server-Sent Events (event = the topic), on change, >= 5 s apart
                                   (&funds=1 on a live snapshot of the market: "funds" events between two snapshots,
                                   its etf_activity as the funds trade, >= 2 s apart, while the map's stream has them)
  /api/v1/us/ws                    WebSocket: {"op": "subscribe", "id", "topic", ...the same parameters; topic=group:
                                   "group": its id} and {"op": "unsubscribe", "id"}; "hello" first, then
                                   {"type": topic, "sub", "gen", "data"} when its data change (5 s apart at most)

fields: core (the main figures of each row), full (default) or a list of keys. format=csv: the rows as CSV.
Errors: {"error": {"code", "message", "retry_after_s"}}; 400 lists the allowed values; 404 an unknown id; 503
`us_market_unavailable` with the module's state. Answers carry an ETag (If-None-Match: 304)."""
from __future__ import annotations

import asyncio
import csv
import hashlib
import io
import logging
from pathlib import Path

from aiohttp import WSCloseCode, WSMsgType, web

from .. import jsonutil
from . import CONTRACT_ID, sessions, store
from .service import CORE_FIELDS, EXPORT_COLUMNS, NotReady
from .tree import MARKET

_log = logging.getLogger("moneyflow.usmarket")

SCHEMA_FILE = Path(__file__).resolve().parents[1] / "schema" / "us.schema.json"
ALLOWED = {"tf": ("today", "1h", "1w", "1m"), "session": sessions.SESSIONS, "lane": ("live", "confirmed"),
           "level": ("sector", "industry_group", "industry", "sub_industry", "stock", "next"),
           "sort": ("gross", "net", "flow_z", "rvol", "z"), "by": ("flow_z", "net", "rvol", "z"),
           "edges": ("relative", "absolute", "flow", "none"), "format": ("json", "csv", "jsonl"),
           "res": ("1d", "5m"), "topic": ("snapshot", "group", "movers", "status")}
SPANS = ("1w", "1m")                    # whole regular sessions: session=reg only
SSE_MIN_S, FUNDS_MIN_S, KEEPALIVE_S = 5.0, 2.0, 15.0
WS_MAX_SOCKETS, WS_MAX_SUBS, WS_MAX_IN, WS_SEND_S = 32, 8, 64 * 1024, 5.0
ROWS = ("groups", "stocks", "top", "bottom", "children")


class BadParam(Exception):
    pass


def _body(obj) -> str:
    return jsonutil.dumps(obj)


def _err(code: str, message: str, status: int, retry_after: float | None = None) -> web.Response:
    return web.Response(text=_body({"error": {"code": code, "message": message, "retry_after_s": retry_after}}),
                        content_type="application/json", status=status)


def params_from(q) -> dict:
    """The checked parameters of a query (a mapping): BadParam lists the allowed values."""
    out = {}
    for name, allowed in ALLOWED.items():
        v = q.get(name)
        if v is None:
            continue
        if v not in allowed:
            raise BadParam(f"{name} must be one of {', '.join(allowed)}")
        out[name] = v
    for name, lo, hi in (("limit", 1, 500), ("n", 1, 100), ("depth", 1, 4)):
        if name in q:
            try:
                out[name] = max(lo, min(hi, int(q[name])))
            except (TypeError, ValueError):
                raise BadParam(f"{name} must be a number ({lo}..{hi})") from None
    if "fields" in q:
        f = str(q["fields"]).strip()
        out["fields"] = f if f in ("core", "full") else [x.strip() for x in f.split(",") if x.strip()][:40]
    if out.get("tf") in SPANS and out.get("session", "reg") != "reg":
        raise BadParam("tf=1w and tf=1m read whole regular sessions: session must be reg")
    return out


def trim(obj: dict, fields) -> dict:
    """The payload with its rows cut to `fields` (core, full or a list; ids always kept)."""
    if not fields or fields == "full":
        return obj
    # (what the schema requires of a row stays: a row cut to its id failed the schema it was served with)
    keep = (set(CORE_FIELDS) if fields == "core" else set(fields)) | {"id", "symbol", "name", "level", "gross_usd", "net_usd"}

    def cut(r):
        return {k: v for k, v in r.items() if k in keep} if isinstance(r, dict) else r
    out = dict(obj)
    for k in ROWS:
        if isinstance(out.get(k), list):
            out[k] = [cut(r) for r in out[k]]
    for k in ("group", "stock", "market", "parent_group"):
        if isinstance(out.get(k), dict):
            inner = cut(out[k])
            if k == "group" and isinstance(out[k].get("children"), list):
                inner["children"] = [cut(r) for r in out[k]["children"]]
            out[k] = inner
    return out


def to_csv(rows: list[dict], columns=None) -> str:
    """Rows as CSV: their scalar fields (or `columns`), in the order they first appear."""
    if columns is None:
        columns = []
        for r in rows:
            for k, v in r.items():
                if k not in columns and not isinstance(v, (dict, list)):
                    columns.append(k)
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=list(columns), extrasaction="ignore", lineterminator="\n")
    w.writeheader()
    for r in rows:
        w.writerow({k: store.csv_cell(r.get(k)) for k in columns})
    return buf.getvalue()


def build(service, topic: str, p: dict, q) -> dict:
    """A topic's payload (REST, SSE and the WebSocket share it)."""
    tf, session, lane = p.get("tf", "today"), p.get("session", "reg"), p.get("lane")
    if topic == "snapshot":
        return service.snapshot(tf, p.get("level", "sector"), q.get("parent", MARKET), session, lane, p.get("sort"),
                                p.get("limit"), p.get("edges"))
    if topic == "group":
        gid = q.get("id")
        if not gid:
            raise BadParam("topic=group needs an id")
        return service.group(gid, tf, session, lane)
    if topic == "movers":
        if p.get("level") == "next":
            raise BadParam("level=next is the snapshot's (what a click on its parent opens)")
        return service.movers(tf, p.get("by"), p.get("level", "stock"), p.get("n", 10), session, lane)
    if topic == "status":
        return service.status()
    raise BadParam(f"topic must be one of {', '.join(ALLOWED['topic'])}")


def add_routes(app: web.Application, service, idle, cors: str = "*") -> None:
    stopping = asyncio.Event()
    sockets = {"n": 0}
    open_socks: set = set()

    async def _stop(_app):
        stopping.set()
        for s in list(open_socks):          # (left open, each US WebSocket held the stop ~45 s: the runner's wait)
            try:
                await s.close(code=WSCloseCode.GOING_AWAY, message=b"the service is stopping")
            except Exception:  # noqa: BLE001 - closing anyway
                pass
    app.on_shutdown.append(_stop)

    def unavailable() -> web.Response | None:
        if service.state == "failed":
            return _err("us_market_unavailable", f"failed: {service.detail}", 503)
        if not service.ready():
            return _err("us_market_unavailable", f"warming up: {service.detail}", 503, retry_after=10)
        return None

    def render(inm, path_qs: str, make, p: dict, rows_key: tuple[str, ...] | None):
        """(status, text, content type, ETag): the read and its body, built in the view's worker. The ETag follows
        the data's generation and the window (service.version, taken before the read: a tag never names a newer
        state than its body), so a window the clock moved is sent again."""
        tag = '"' + hashlib.sha1(f"{service.version(p)}|{path_qs}".encode()).hexdigest()[:16] + '"'
        if inm == tag:
            return 304, None, None, tag
        obj = trim(make(p), p.get("fields"))
        if p.get("format") == "csv" and rows_key:
            return 200, to_csv(next((obj[k] for k in rows_key if k in obj), None) or []), "text/csv", tag
        return 200, _body(obj), "application/json", tag

    async def serve(request, make, rows_key=None, use=True):
        try:
            p = params_from(request.query)
        except BadParam as e:
            return _err("bad_param", str(e), 400)
        if use:
            service.activate(p.get("lane"))
        if (r := unavailable()) is not None:
            return r
        try:                                # (the read and its JSON in the view's worker: off the map's event loop)
            st, text, ctype, tag = await service.off(render, request.headers.get("If-None-Match"), request.path_qs,
                                                     make, p, rows_key)
            if st == 304:
                return web.Response(status=304, headers={"ETag": tag})
            return web.Response(text=text, content_type=ctype, headers={"ETag": tag})
        except BadParam as e:
            return _err("bad_param", str(e), 400)
        except KeyError as e:
            return _err("not_found", f"unknown id {e.args[0]!r}", 404)
        except NotReady as e:
            return _err("us_market_unavailable", f"warming up: {e}", 503, retry_after=10)
        except RuntimeError:                # (the worker let go: the service is stopping)
            return _err("us_market_unavailable", "the service is stopping", 503, retry_after=10)
        except Exception as e:  # noqa: BLE001 - a read that failed: the contract's error object (and the log)
            _log.warning("US view: %s failed", request.path, exc_info=True)
            return _err("us_market_unavailable", f"the read failed ({type(e).__name__}): asked again", 503, retry_after=5)

    async def index(request):
        return web.Response(text=_body({
            "schema": CONTRACT_ID, "state": service.state, "active": service.active,
            "capabilities": {"tf": list(ALLOWED["tf"]), "sessions": list(ALLOWED["session"]), "lanes": list(ALLOWED["lane"]),
                             "levels": list(ALLOWED["level"]), "default_lane": service.s["api_default_lane"],
                             "topics": list(ALLOWED["topic"]), "edges": list(ALLOWED["edges"]),
                             "night": service.night_state()["state"]},
            "endpoints": {"/api/v1/us/status": "lanes, freshness, budget, warm-up", "/api/v1/us/taxonomy?depth=": "the tree",
                          "/api/v1/us/snapshot?tf=&level=&parent=&session=&lane=&sort=&limit=&edges=&fields=&format=":
                              "groups (or stocks) of a level, rotation arrows",
                          "/api/v1/us/groups/{id}": "one group and its children", "/api/v1/us/groups/{id}/stocks": "its stocks",
                          "/api/v1/us/stocks/{symbol}": "one stock", "/api/v1/us/schema": "the JSON Schema",
                          "/api/v1/us/movers?tf=&by=&level=&n=": "the extremes of a level on both sides",
                          "/api/v1/us/history/{id}?res=1d|5m": "a derived series of a group",
                          "/api/v1/us/search?q=": "stocks and groups by name or symbol",
                          "/api/v1/us/export/{date}?format=csv|jsonl": "a session's group summary",
                          "/api/v1/us/sse?topic=...": "Server-Sent Events, on change",
                          "/api/v1/us/ws": "WebSocket: subscribe to topics"}}),
            content_type="application/json")

    async def status(request):
        service.activate()
        return web.Response(text=_body(service.status()), content_type="application/json")

    async def taxonomy(request):
        return await serve(request, lambda p: service.taxonomy_view(p.get("depth", 4)))

    async def snapshot(request):
        # (a level with no groups below its parent answers with its stocks)
        return await serve(request, lambda p: build(service, "snapshot", p, request.query), rows_key=("groups", "stocks"))

    async def group(request):
        return await serve(request, lambda p: build(service, "group", p, {"id": request.match_info["id"]}))

    async def group_stocks(request):
        return await serve(request, lambda p: service.snapshot(p.get("tf", "today"), "stock", request.match_info["id"],
                                                               p.get("session", "reg"), p.get("lane"), p.get("sort"),
                                                               p.get("limit", 100)), rows_key=("stocks",))

    async def stock(request):
        return await serve(request, lambda p: service.stock(request.match_info["symbol"], p.get("tf", "today"),
                                                            p.get("session", "reg"), p.get("lane")))

    async def movers(request):
        resp = await serve(request, lambda p: build(service, "movers", p, request.query))
        if request.query.get("format") == "csv" and resp.status == 200 and resp.content_type == "application/json":
            obj = jsonutil.loads(resp.text)
            rows = [{"side": "top", **r} for r in obj.get("top") or []] + [{"side": "bottom", **r} for r in obj.get("bottom") or []]
            return web.Response(text=to_csv(rows), content_type="text/csv", headers={"ETag": resp.headers.get("ETag", "")})
        return resp

    async def search(request):
        q = request.query.get("q", "")
        if not q.strip():
            return _err("bad_param", "q: a symbol or a name to look for", 400)
        return await serve(request, lambda p: service.search(q, p.get("limit", 20)))

    async def history(request):
        return await serve(request, lambda p: service.history(request.match_info["id"], p.get("res", "1d"), p.get("lane")))

    async def export(request):
        date = request.match_info["date"]
        try:
            p = params_from(request.query)
        except BadParam as e:
            return _err("bad_param", str(e), 400)
        service.activate()
        if (r := unavailable()) is not None:
            return r
        try:
            rows = await service.off(service.export, date)
        except KeyError:
            return _err("not_found", f"no session {date!r} in history (it holds the last sessions; today's once its day is over)", 404)
        fmt = p.get("format", "json")
        if fmt == "csv":
            return web.Response(text=to_csv(rows, EXPORT_COLUMNS), content_type="text/csv")
        if fmt == "jsonl":
            return web.Response(text="".join(_body(r) + "\n" for r in rows), content_type="application/x-ndjson")
        return web.Response(text=_body({"schema": CONTRACT_ID, "export": "moneyflow.us.export/1", "date": date,
                                        "rows": rows, "notices": service.notices()}), content_type="application/json")

    async def schema(request):
        return web.Response(text=SCHEMA_FILE.read_text(encoding="utf-8"), content_type="application/json")

    async def sse(request):
        try:
            p = params_from(request.query)
            topic = p.get("topic", "snapshot")
            if topic == "group" and not request.query.get("id"):
                raise BadParam("topic=group needs an id")
        except BadParam as e:
            return _err("bad_param", str(e), 400)
        gid = request.query.get("parent") if topic == "snapshot" else request.query.get("id") if topic == "group" else None
        if gid and service.knows(gid) is False:
            # (a 200 stream that ended without a word: the browser asked again every few seconds, forever)
            return _err("not_found", f"unknown id {gid!r}", 404)
        service.activate(p.get("lane"))
        resp = web.StreamResponse(headers={"Content-Type": "text/event-stream", "Cache-Control": "no-store",
                                           "X-Accel-Buffering": "no"})
        if cors:
            resp.headers["Access-Control-Allow-Origin"] = cors
        await resp.prepare(request)
        idle.stream_opened()
        sent_ver, last_send, last_beat, sent_why = None, 0.0, 0.0, None
        # the sector funds' rows between two snapshots, for a page that shows them (the market's, TODAY and 1H)
        funds = (request.query.get("funds") == "1" and topic == "snapshot" and p.get("tf", "today") not in SPANS
                 and p.get("level", "sector") in ("sector", "next") and (gid or MARKET) == MARKET)
        sent_funds, last_funds = None, 0.0
        loop = asyncio.get_running_loop()
        try:
            while not stopping.is_set():
                t = loop.time()
                if p.get("lane") == "live":
                    service.activate("live")             # (an open live stream keeps the live lane on)
                data, why, ver = None, None, None
                if t - last_send >= SSE_MIN_S and (ver := service.version(p)) != sent_ver:
                    if not service.ready():
                        why = f"warming up: {service.detail}"
                    else:
                        try:
                            data = await service.off(lambda: _body(trim(build(service, topic, p, request.query),
                                                                          p.get("fields"))))
                        except NotReady as e:
                            why = f"warming up: {e}"     # (its data follow once they are in)
                        except KeyError as e:            # (its group gone, a regrouping: said, then the end)
                            body = _body({"code": "not_found", "message": f"unknown id {e.args[0]!r}"})
                            await resp.write(f"event: not_found\ndata: {body}\n\n".encode())
                            break
                        except (BadParam, RuntimeError):
                            raise
                        except Exception as e:  # noqa: BLE001 - a read that failed: said, and asked again
                            _log.warning("US view stream: the read failed", exc_info=True)
                            why, last_send = f"the read failed ({type(e).__name__}): asked again", t
                if data is not None:
                    await resp.write(f"event: {topic}\ndata: {data}\n\n".encode())
                    sent_ver, last_send, last_beat, sent_why = ver, t, t, None
                elif why is not None and why != sent_why:
                    body = _body({"code": "us_market_unavailable", "message": why})
                    await resp.write(f"event: unavailable\ndata: {body}\n\n".encode())
                    sent_why, last_beat = why, t
                elif t - last_beat >= KEEPALIVE_S:
                    await resp.write(b": keep-alive\n\n")
                    last_beat = t
                if (funds and sent_ver is not None and data is None and t - last_funds >= FUNDS_MIN_S and service.ready()
                        and (fv := service.funds_version(p)) != sent_funds):       # (None after some: the minute's again)
                    sent_funds, last_funds, rows = fv, t, None
                    try:
                        rows = await service.off(service.funds, p.get("tf", "today"), p.get("session", "reg"))
                    except (NotReady, KeyError):
                        pass
                    except RuntimeError:
                        raise
                    except Exception:  # noqa: BLE001 - the next snapshot has them
                        _log.warning("US view stream: the funds' read failed", exc_info=True)
                    if rows is not None:
                        await resp.write(f"event: funds\ndata: {_body(rows)}\n\n".encode())
                        last_beat = t
                try:
                    await asyncio.wait_for(stopping.wait(), timeout=1.0)
                except asyncio.TimeoutError:
                    pass
        except (ConnectionResetError, RuntimeError, KeyError, BadParam):
            pass
        finally:
            idle.stream_closed()
        return resp

    async def ws(request):
        if sockets["n"] >= WS_MAX_SOCKETS:
            return _err("too_many_streams", f"at most {WS_MAX_SOCKETS} US WebSockets at once", 503, retry_after=30)
        sock = web.WebSocketResponse(heartbeat=30.0, max_msg_size=WS_MAX_IN)
        await sock.prepare(request)
        sockets["n"] += 1
        open_socks.add(sock)
        idle.stream_opened()
        service.activate()
        subs: dict[str, dict] = {}
        loop = asyncio.get_running_loop()

        async def send(obj) -> None:
            await asyncio.wait_for(sock.send_str(_body(obj)), timeout=WS_SEND_S)

        async def pump():
            try:
                await _pump()
            except (asyncio.TimeoutError, ConnectionResetError, RuntimeError):
                # a send stalled (the client not reading) or the worker let go: closed, so a client reconnects (the
                # pushes had ended with the socket left open, on heartbeats, as a viewer)
                await sock.close(code=WSCloseCode.TRY_AGAIN_LATER, message=b"a send stalled: reconnect")

        async def _pump():
            while not sock.closed and not stopping.is_set():
                if any(s["p"].get("lane") == "live" for s in subs.values()):
                    service.activate("live")
                for sid, s in list(subs.items()):
                    if loop.time() - s["last"] < SSE_MIN_S:
                        continue
                    ver = service.version(s["p"])       # (the data's generation and the window: the clock moves it)
                    if ver == s["ver"]:
                        continue
                    why = None
                    try:
                        if not service.ready():
                            raise NotReady(service.detail)
                        data = await service.off(trim, await service.off(build, service, s["topic"], s["p"], s["q"]),
                                                 s["p"].get("fields"))
                    except NotReady as e:
                        why = f"warming up: {e}"
                    except (KeyError, BadParam) as e:
                        subs.pop(sid, None)
                        await send({"type": "error", "sub": sid, "error": {"code": "not_found" if isinstance(e, KeyError)
                                                                           else "bad_param", "message": str(e)}})
                        continue
                    except RuntimeError:
                        raise
                    except Exception as e:  # noqa: BLE001 - a read that failed: said, and asked again SSE_MIN_S later
                        _log.warning("US view socket: the read failed", exc_info=True)
                        why, s["last"] = f"the read failed ({type(e).__name__}): asked again", loop.time()
                    if why is not None:
                        if why != s.get("why"):             # (once a reason: its data follow once they are in)
                            s["why"] = why
                            await send({"type": "unavailable", "sub": sid,
                                        "error": {"code": "us_market_unavailable", "message": why}})
                        continue
                    await send({"type": s["topic"], "sub": sid, "gen": ver[0], "data": data})
                    s["gen"], s["ver"], s["last"], s["why"] = ver[0], ver, loop.time(), None
                try:
                    await asyncio.wait_for(stopping.wait(), timeout=1.0)
                except asyncio.TimeoutError:
                    pass

        task = None
        try:
            await send({"type": "hello", "schema": CONTRACT_ID, "topics": list(ALLOWED["topic"]),
                        "max_subscriptions": WS_MAX_SUBS, "min_interval_s": SSE_MIN_S,
                        "capabilities": {k: list(v) for k, v in ALLOWED.items() if k in ("tf", "session", "lane", "level")}})
            task = loop.create_task(pump())
            async for msg in sock:
                if msg.type != WSMsgType.TEXT:
                    continue
                try:
                    m = jsonutil.loads(msg.data)
                    if not isinstance(m, dict):
                        raise ValueError("an object")
                except ValueError:
                    await send({"type": "error", "error": {"code": "bad_message", "message": "send a JSON object"}})
                    continue
                op, sid = m.get("op"), str(m.get("id") or "")
                if op == "unsubscribe":
                    subs.pop(sid, None)
                    await send({"type": "unsubscribed", "sub": sid})
                elif op == "subscribe":
                    if not sid:
                        await send({"type": "error", "error": {"code": "bad_param", "message": "a subscription needs an id"}})
                    elif sid not in subs and len(subs) >= WS_MAX_SUBS:
                        await send({"type": "error", "sub": sid, "error": {"code": "too_many_subscriptions",
                                                                          "message": f"at most {WS_MAX_SUBS} a socket"}})
                    else:
                        try:
                            q = {k: (",".join(str(x) for x in v) if isinstance(v, list) else str(v))
                                 for k, v in m.items() if k not in ("op",) and v is not None}   # (fields: a list)
                            p = params_from(q)
                            topic = p.get("topic", "snapshot")
                            if topic == "group":
                                if not q.get("group"):
                                    raise BadParam("topic=group needs group (the group's id)")
                                q = {**q, "id": q["group"]}
                            subs[sid] = {"topic": topic, "p": p, "q": q, "gen": None, "ver": None, "last": 0.0}
                            service.activate(p.get("lane"))
                            await send({"type": "subscribed", "sub": sid, "topic": topic})
                        except BadParam as e:
                            await send({"type": "error", "sub": sid, "error": {"code": "bad_param", "message": str(e)}})
                else:
                    await send({"type": "error", "error": {"code": "bad_message", "message": "op must be subscribe or unsubscribe"}})
        except (ConnectionResetError, asyncio.TimeoutError, RuntimeError):
            pass
        finally:
            if task is not None:
                task.cancel()
            sockets["n"] -= 1
            open_socks.discard(sock)
            idle.stream_closed()
        return sock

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
    r.add_get("/api/v1/us/history/{id}", history)
    r.add_get("/api/v1/us/search", search)
    r.add_get("/api/v1/us/export/{date}", export)
    r.add_get("/api/v1/us/schema", schema)
    r.add_get("/api/v1/us/sse", sse)
    r.add_get("/api/v1/us/ws", ws)

    async def no_such(request):                     # (aiohttp's text/plain 404 did not follow the contract)
        return _err("not_found", f"no endpoint {request.path!r}: see /api/v1/us", 404)
    r.add_route("*", "/api/v1/us/{tail:.*}", no_such)
