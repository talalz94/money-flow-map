"""A tiny client for the moneyflow API (standard library only), for scripts and other apps.

    from moneyflow.client import MoneyFlowClient
    c = MoneyFlowClient()                     # http://127.0.0.1:8765
    snap = c.snapshot("today")                # dict, see docs / /api/schema
    for e in snap["edges"][:3]:
        print(e["from"], "->", e["to"], e["weight"])
    print(c.risk("1h")["score"])

Streaming (needs aiohttp):  async for msg in c.stream("today"): ...

The US stocks view (when it is on: [us_market] enabled), through `c.us`:
    snap = c.us.snapshot(tf="today", level="sector")        # groups, rotation arrows (`edges`)
    c.us.movers(tf="1w", by="flow_z", level="industry", n=5)
    c.us.history("us:sec:45", res="1d"); c.us.export("2026-12-01", fmt="csv")
    changed, snap = c.us.poll("snapshot", tf="today")        # ETag: (False, the last answer) while unchanged
    async for m in c.us.stream("snapshot", tf="today", level="sector"): ...   # the WebSocket (aiohttp)
"""
from __future__ import annotations

import json
import urllib.error
import urllib.parse
import urllib.request


class MoneyFlowClient:
    def __init__(self, base_url: str = "http://127.0.0.1:8765", token: str | None = None, timeout: float = 10):
        self.base = base_url.rstrip("/")
        self.token = token
        self.timeout = timeout

    def _get(self, path: str, **params):
        return json.loads(self._get_text(path, **params))

    def _get_text(self, path: str, headers: dict | None = None, **params) -> str:
        q = {k: v for k, v in params.items() if v is not None}
        url = f"{self.base}{path}" + (f"?{urllib.parse.urlencode(q)}" if q else "")
        h = {**({"X-Moneyflow-Token": self.token} if self.token else {}), **(headers or {})}
        req = urllib.request.Request(url, headers=h)
        with urllib.request.urlopen(req, timeout=self.timeout) as r:
            return r.read().decode("utf-8")

    @property
    def us(self) -> "UsClient":
        """The US stocks view's API (/api/v1/us)."""
        if getattr(self, "_us", None) is None:
            self._us = UsClient(self)
        return self._us

    def snapshot(self, tf: str = "today") -> dict:
        return self._get("/api/snapshot", tf=tf)

    def nodes(self, tf: str = "today") -> list:
        return self._get("/api/nodes", tf=tf)

    def node(self, node_id: str, tf: str = "today") -> dict:
        return self._get(f"/api/nodes/{node_id}", tf=tf)

    def edges(self, tf: str = "today") -> list:
        return self._get("/api/edges", tf=tf)

    def risk(self, tf: str = "today") -> dict:
        return self._get("/api/risk", tf=tf)

    def narrative(self, tf: str = "today") -> list:
        return self._get("/api/narrative", tf=tf)

    def news(self, limit: int = 20) -> list:
        return self._get("/api/news", limit=limit)

    def fed(self) -> dict:
        return self._get("/api/fed")

    def sources(self) -> list:
        return self._get("/api/sources")

    def health(self) -> dict:
        return self._get("/api/health")

    async def stream(self, tf: str = "today", reconnect: bool = True, max_backoff: float = 30.0):
        """Yield snapshots pushed over the WebSocket (requires aiohttp). If the service restarts or
        the connection drops, it reconnects by itself (1 s doubling to `max_backoff`) unless
        `reconnect=False`, in which case the generator simply ends."""
        import asyncio

        import aiohttp
        url = self.base.replace("http", "ws", 1) + "/ws?" + urllib.parse.urlencode({"tf": tf, **({"token": self.token} if self.token else {})})
        delay = 1.0
        while True:
            try:
                async with aiohttp.ClientSession() as s:
                    async with s.ws_connect(url, heartbeat=30) as ws:
                        delay = 1.0
                        async for msg in ws:
                            if msg.type == aiohttp.WSMsgType.TEXT:
                                yield json.loads(msg.data)["data"]
            except (aiohttp.ClientError, OSError, asyncio.TimeoutError):
                pass
            if not reconnect:
                return
            await asyncio.sleep(delay)
            delay = min(max_backoff, delay * 2)


class UsClient:
    """The US stocks view's API: every read a dict as the API answers it (moneyflow.us/1); `poll` asks with the
    last ETag (a 304 is no change); `stream` subscribes over the WebSocket and reconnects by itself."""
    BASE = "/api/v1/us"

    def __init__(self, client: MoneyFlowClient):
        self.c = client
        self._tags: dict[str, tuple[str, dict]] = {}

    def _get(self, path: str, **params):
        return self.c._get(self.BASE + path, **params)

    def index(self) -> dict:
        return self._get("")

    def status(self) -> dict:
        return self._get("/status")

    def taxonomy(self, depth: int = 4) -> dict:
        return self._get("/taxonomy", depth=depth)

    def snapshot(self, tf: str = "today", level: str = "sector", parent: str | None = None, session: str | None = None,
                 lane: str | None = None, sort: str | None = None, limit: int | None = None, edges: str | None = None,
                 fields: str | None = None) -> dict:
        return self._get("/snapshot", tf=tf, level=level, parent=parent, session=session, lane=lane, sort=sort,
                         limit=limit, edges=edges, fields=fields)

    def group(self, gid: str, tf: str = "today", session: str | None = None, lane: str | None = None) -> dict:
        return self._get(f"/groups/{urllib.parse.quote(gid, safe=':')}", tf=tf, session=session, lane=lane)

    def stocks(self, gid: str, tf: str = "today", sort: str | None = None, limit: int | None = None,
               lane: str | None = None) -> dict:
        return self._get(f"/groups/{urllib.parse.quote(gid, safe=':')}/stocks", tf=tf, sort=sort, limit=limit, lane=lane)

    def stock(self, symbol: str, tf: str = "today", lane: str | None = None) -> dict:
        return self._get(f"/stocks/{urllib.parse.quote(symbol)}", tf=tf, lane=lane)

    def movers(self, tf: str = "today", by: str | None = None, level: str = "stock", n: int = 10,
               lane: str | None = None) -> dict:
        return self._get("/movers", tf=tf, by=by, level=level, n=n, lane=lane)

    def history(self, gid: str, res: str = "1d", lane: str | None = None) -> dict:
        return self._get(f"/history/{urllib.parse.quote(gid, safe=':')}", res=res, lane=lane)

    def export(self, date: str, fmt: str = "json"):
        """A session's group summary: a dict (json), or the text (csv, jsonl)."""
        if fmt == "json":
            return self._get(f"/export/{date}")
        return self.c._get_text(f"{self.BASE}/export/{date}", format=fmt)

    def poll(self, topic: str = "snapshot", **params) -> tuple[bool, dict]:
        """(changed, the answer): with the last ETag of the same request, a 304 is (False, the last answer)."""
        path = {"snapshot": "/snapshot", "status": "/status", "movers": "/movers"}[topic]
        key = path + "?" + urllib.parse.urlencode(sorted((k, v) for k, v in params.items() if v is not None))
        last = self._tags.get(key)
        q = {k: v for k, v in params.items() if v is not None}
        url = f"{self.c.base}{self.BASE}{path}" + (f"?{urllib.parse.urlencode(q)}" if q else "")
        h = {**({"X-Moneyflow-Token": self.c.token} if self.c.token else {}), **({"If-None-Match": last[0]} if last else {})}
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=h), timeout=self.c.timeout) as r:
                data = json.loads(r.read().decode("utf-8"))
                if r.headers.get("ETag"):
                    self._tags[key] = (r.headers["ETag"], data)
                return True, data
        except urllib.error.HTTPError as e:
            if e.code == 304 and last:
                return False, last[1]
            raise

    async def stream(self, topic: str = "snapshot", reconnect: bool = True, max_backoff: float = 30.0, **params):
        """Yield a topic's payloads pushed over the US WebSocket (requires aiohttp): subscribed on connect, again
        after each reconnect (1 s doubling to `max_backoff`) unless `reconnect=False`."""
        import asyncio

        import aiohttp
        url = self.c.base.replace("http", "ws", 1) + self.BASE + "/ws" + (
            "?" + urllib.parse.urlencode({"token": self.c.token}) if self.c.token else "")
        sub = {"op": "subscribe", "id": "s1", "topic": topic, **{k: v for k, v in params.items() if v is not None}}
        delay = 1.0
        while True:
            try:
                async with aiohttp.ClientSession() as s:
                    async with s.ws_connect(url, heartbeat=30) as ws:
                        delay = 1.0
                        await ws.send_str(json.dumps(sub))
                        async for msg in ws:
                            if msg.type != aiohttp.WSMsgType.TEXT:
                                continue
                            m = json.loads(msg.data)
                            if m.get("type") == topic and m.get("sub") == "s1":
                                yield m["data"]
                            elif m.get("type") == "error" and m.get("sub") == "s1":
                                raise ValueError(m["error"]["message"])
            except (aiohttp.ClientError, OSError, asyncio.TimeoutError):
                pass
            if not reconnect:
                return
            await asyncio.sleep(delay)
            delay = min(max_backoff, delay * 2)


def is_running(base_url: str = "http://127.0.0.1:8765") -> bool:
    try:
        MoneyFlowClient(base_url, timeout=2).health()
        return True
    except (urllib.error.URLError, OSError, ValueError):
        return False
