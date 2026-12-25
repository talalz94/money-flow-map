// The US stocks view (loaded on its first visit): net buying pressure (est.) by sector, industry and stock.
// The money flow map's circular view (flowdraw.js): the level's groups on a ring, sized by dollars traded and coloured
// by flow z (how unusual the window's buying or selling pressure is), the rotation arrows between them, drill-down by
// click, a table, the window and lane chips. It reads /api/v1/us/snapshot every 30 s (ETag), the
// map's stream and animation paused meanwhile (app.js: MF.map.stop). Figures are estimates, not cash in or out.
(function () {
  "use strict";
  const U = window.MF.util, esc = U.esc;
  // (a figure that rounds to zero has no sign and no colour, on either page: never a red −0.0σ)
  const nil = (v, unit) => v != null && Math.abs(v) < unit / 2;
  const fmtUsd = (v) => nil(v, 1e3) ? "$0K" : Math.abs(v) >= 999.995e9 ? U.fmtUsd(v / 1e3).replace("B", "T") : U.fmtUsd(v), fmtZ = (v) => nil(v, 0.1) ? "0.0σ" : U.fmtZ(v);
  const fmtPct = (v, d = 2) => nil(v, 10 ** -d) ? (0).toFixed(d) + "%" : U.fmtPct(v, d);
  const cls = (v, unit) => U.cls(nil(v, unit) ? 0 : v);
  const known = (b) => !!b && (b.adv + b.dec + b.unch) > 0;        // (breadth with no return known: a dash, not 0 / 0)
  const tok = new URLSearchParams(location.search).get("token");
  const q = (o) => Object.entries(o).filter(([, v]) => v != null).map(([k, v]) => `${k}=${encodeURIComponent(v)}`).join("&")
    + (tok ? "&token=" + encodeURIComponent(tok) : "");
  const LEVEL_OF = (id) => id === "us:mkt" ? "market" : id.startsWith("us:sec:") ? "sector" : id.startsWith("us:igp:") ? "industry_group"
    : id.startsWith("us:ind:") ? "industry" : id.startsWith("us:sub:") ? "sub_industry" : "stock";
  const S = { tf: U.store.get("us.tf", "today"), session: U.store.get("us.session", "reg"), lane: U.store.get("us.lane", "live"),
    parent: "us:mkt", crumbs: [{ id: "us:mkt", name: "US market" }], data: null, want: null, rects: [], visible: false,
    sort: "gross", open: {} };
  const root = document.getElementById("usView");

  root.innerHTML = `
  <div class="titlebar">
    <div><h1>US STOCKS</h1><div class="subtitle">NET BUYING PRESSURE (EST.) · SECTORS → INDUSTRIES → STOCKS</div></div>
    <div class="us-searchwrap"><input id="usSearch" type="search" placeholder="Search a stock or an industry  ( / )" autocomplete="off" aria-label="Search"><div id="usResults" class="us-results" role="listbox" hidden></div></div>
    <div class="controls">
      <div class="views" role="tablist" aria-label="View"><button data-view="map" role="tab">MONEY FLOW MAP</button><button data-view="us" role="tab" aria-selected="true">US STOCKS</button></div>
      <div class="tfs" id="usTf" role="tablist" aria-label="Window"><button data-v="1h" role="tab">1H</button><button data-v="today" role="tab">TODAY</button><button data-v="1w" role="tab" title="The regular sessions of the last 7 days">1W</button><button data-v="1m" role="tab" title="The regular sessions of the last 30 days">1M</button></div>
      <div class="tfs" id="usSess" role="tablist" aria-label="Session"><button data-v="reg" role="tab" title="Regular session 09:30-16:05 (the closing auction included)">REG</button><button data-v="ext" role="tab" title="Pre-market and post-market">EXT</button><button data-v="all" role="tab" title="04:00-20:00">ALL</button><button data-v="night" role="tab" disabled title="The night session, 21:00-04:00 New York: confirmed prices, 16-21 minutes late (no live estimate). Thin: most stocks do not trade in it">NIGHT</button></div>
      <div class="tfs" id="usLane" role="tablist" aria-label="Data"><button data-v="live" role="tab" title="The regular session's newest 16-21 minutes estimated from IEX, shaded">LIVE est.</button><button data-v="confirmed" role="tab" title="SIP (every venue) only: 16-21 minutes late">CONFIRMED</button></div>
      <button class="ghost" id="usMotion" title="The arrows' moving particles (both views)">MOTION ON</button>
      <button class="ghost" id="usTheme" title="Light or dark (both views)">THEME</button>
    </div>
  </div>
  <div class="us-fresh" id="usFresh" aria-live="polite"></div>
  <div class="us-crumbs" id="usCrumbs"></div>
  <div class="us-body">
    <div class="us-mapwrap" id="usMapWrap"><canvas id="usMap" aria-label="US stocks flow map: circle size = dollars traded, colour = flow z"></canvas><div id="usTip" class="tip" hidden></div><div class="us-state" id="usState" hidden></div></div>
    <div class="us-side panel"><div id="usMarket"></div><div id="usSpark" class="us-spark"></div></div>
  </div>
  <div class="us-sheet" id="usSheet" hidden><div class="us-sheet-body" id="usSheetBody"></div><div class="us-sheet-bar"><button class="ghost" id="usSheetDrill" hidden>OPEN</button><button class="ghost" id="usSheetClose">CLOSE</button></div></div>
  <div class="panel us-tablewrap"><table class="us-table" id="usTable"></table></div>
  <div class="panel us-tablewrap" id="usEtf" hidden></div>
  <div class="us-notices muted" id="usNotices"></div>`;
  const $ = (id) => document.getElementById(id);
  const canvas = $("usMap"), ctx = canvas.getContext("2d"), tip = $("usTip");

  // ── chips ──────────────────────────────────────────────────────────────────────────────
  function chip(groupId, key) {
    const g = $(groupId);
    const mark = () => g.querySelectorAll("button").forEach((b) => b.setAttribute("aria-selected", String(b.dataset.v === S[key])));
    g.addEventListener("click", (e) => { const b = e.target.closest("button"); if (!b) return; S[key] = b.dataset.v; U.store.set("us." + key, S[key]); mark(); refresh(); });
    mark();
  }
  chip("usTf", "tf"); chip("usSess", "session"); chip("usLane", "lane");
  // MOTION: the arrows' particles, as on the map (the same setting; off when the OS asks for reduced motion)
  S.motion = U.store.get("motion", !(window.matchMedia && window.matchMedia("(prefers-reduced-motion: reduce)").matches));
  function markMotion() { $("usMotion").textContent = S.motion ? "MOTION ON" : "MOTION OFF"; }
  $("usMotion").addEventListener("click", () => { S.motion = !S.motion; U.store.set("motion", S.motion); markMotion(); if (S.motion) animate(); else blit(); });
  markMotion();
  // 1W and 1M add whole regular sessions: EXT, ALL and NIGHT are off for them (the request asks session=reg); NIGHT
  // is also off until this plan's data has shown a night's prints (S.night: why not, or "" once it has)
  const SPAN = { "1w": true, "1m": true };
  S.night = "The night session (21:00-04:00 New York): off until this plan's data has shown its trades";
  const sessOf = () => (SPAN[S.tf] || (S.session === "night" && S.night) ? "reg" : S.session);
  document.querySelectorAll("#usSess button").forEach((b) => { b.dataset.title = b.title || ""; });
  function syncSess() {
    document.querySelectorAll("#usSess button").forEach((b) => {
      const span = !!SPAN[S.tf] && b.dataset.v !== "reg", none = b.dataset.v === "night" && S.night;
      b.disabled = span || !!none;
      const now = b.dataset.v === "night" && !!S.nightNow;                 // (a night session trades now: its dot)
      b.classList.toggle("now", now);
      b.title = none || (span ? "1W and 1M read whole regular sessions" : (now ? "Trading now. " : "") + b.dataset.title);
      b.setAttribute("aria-selected", String(b.dataset.v === sessOf()));
    });
  }
  syncSess();
  function setNight(why) {                                 // the NIGHT chip: on ("") or why it is off
    if (S.night === why) return;
    const was = sessOf(); S.night = why; syncSess();
    if (S.want && sessOf() !== was) refresh();              // (NIGHT was the session last used)
  }
  root.querySelectorAll("[data-view]").forEach((b) => b.addEventListener("click", () => { location.hash = b.dataset.view === "us" ? "#/us" : "#/map"; }));

  // ── data: a Server-Sent Events stream of the snapshot (sent when it changes, at most every 5 s). An open stream
  // counts as a viewer (the service's auto-stop), as the map's WebSocket does; it closes with the view. ─────
  let es = null, statusTimer = null, waitTimer = null;
  function open() {
    close();
    if (!S.visible) return;
    S.want = true;
    stale(true);                                    // (until this window's data come: never the last one's as its)
    waitTimer = setTimeout(() => { if (!S.data && $("usState").hidden) showState("Loading…"); }, 1500);   // (a busy PC: no word, no ring)
    // level=next: what a click on the parent opens, past any only child, in one read
    const my = es = new EventSource(`/api/v1/us/sse?${q({ topic: "snapshot", tf: S.tf, level: "next", parent: S.parent, session: sessOf(), lane: S.lane, funds: S.lane === "live" ? 1 : null })}`);
    es.addEventListener("snapshot", (ev) => { if (my === es) try { onData(JSON.parse(ev.data)); } catch (e) { console.error(e); } });
    es.addEventListener("funds", (ev) => { if (my === es && S.data) try { fundsTable(S.data.etf_activity = JSON.parse(ev.data)); } catch (e) { console.error(e); } });
    es.addEventListener("unavailable", (ev) => { try { showState(esc(JSON.parse(ev.data).message)); } catch (e) { console.error(e); } });
    es.addEventListener("not_found", () => gone());     // (the group vanished mid-stream: a regrouping)
    es.onopen = () => conn(true, "US view: live");
    // a lost stream (the service stopped, the network): said in the footer and the figures dimmed, whatever was on
    // screen (only an empty view checked before: the last figures stayed bright under the map's "live stream")
    es.onerror = () => {
      if (es && es.readyState === EventSource.CLOSED) return closedStream();   // (answered, not lost: a 404, a 401)
      conn(false, "US view: stream lost, retrying"); stale(true); checkStatus(true);
    };
    checkStatus();
  }
  function conn(ok, text) { try { window.MF.util.setConn(ok, text); } catch { /* the map's page only */ } }
  function close() { if (es) { es.close(); es = null; } clearTimeout(statusTimer); clearTimeout(waitTimer); }
  // a stream the server refused (no reconnecting): why, from the same read over REST
  async function closedStream() {
    try {
      const r = await fetch(`/api/v1/us/snapshot?${q({ tf: S.tf, level: "next", parent: S.parent, session: sessOf(), lane: S.lane, fields: "core" })}`, { cache: "no-store" });
      if (r.status === 404) return gone();
      if (r.status === 401) return showState("This server needs a token: open it as …/?token=YOUR_TOKEN");
    } catch { /* the service is down: the footer says so */ }
    checkStatus(true);
  }
  function gone() {                                        // a deep link, or a group a regrouping removed
    close(); stale(true);
    showState(`<div>This group is not in the current classification (it may have been regrouped).<br><a href="#/us">Back to the US market</a></div>`);
  }
  fetch(`/api/v1/us?${q({})}`, { cache: "no-store" }).then((r) => r.json()).then((ix) => {
    const n = ((ix.capabilities || {}).night) || "unverified";
    if (n === "verified") setNight("");
    else if (n === "off") setNight("The night session: switched off (in the settings)");
  }).catch(() => {});
  async function checkStatus(lost = false) {
    clearTimeout(statusTimer);
    if (!S.visible || (!lost && S.data && S.shown === S.parent)) return;
    try {
      const r = await fetch(`/api/v1/us/status?${q({})}`, { cache: "no-store" });
      if (r.status === 401) return showState("This server needs a token: open it as …/?token=YOUR_TOKEN");
      const st = await r.json();
      if (st.state === "failed") showState(`US view: ${esc(st.detail)}`);
      else if (st.state !== "ready") showState(`US view warming up: ${esc(st.detail)}${st.requests ? ` · ${st.requests} requests so far` : ""}`);
      if (lost) return;                              // (the service answers: the stream reconnects by itself)
    } catch {
      showState("The service is not answering: it may have stopped. Start it again with start.bat.");
      conn(false, "not connected: the service may have stopped");
    }
    statusTimer = setTimeout(() => checkStatus(lost), 4000);
  }
  // the crumbs to show: an only child that repeats its parent's name, or is its unnamed rest, adds nothing (a click on
  // the parent leads to the same level: up())
  const shownCrumbs = () => S.crumbs.map((c, i) => ({ id: c.id, name: c.name, skip: c.skip, i }))
    .filter((c, i) => !(i && c.skip && (c.name === S.crumbs[i - 1].name || c.name.endsWith(" · other (approx.)"))));
  const levelName = () => (shownCrumbs().pop() || {}).name || "US market";

  function onData(d) {
    if (d.path && d.path.length) S.crumbs = d.path.map((x) => ({ id: x.id, name: x.name, skip: !!x.single }));   // (deep links, Back)
    S.data = d; S.shown = S.parent;                        // (the parent asked: d.parent can be its only child)
    const fr = d.freshness || {};
    if (!!fr.night_open !== !!S.nightNow) { S.nightNow = !!fr.night_open; syncSess(); }
    if ((fr.lanes || {}).night === "on") setNight("");
    if (!S.data) return;                                   // (switched to the night just now: its own data follow)
    hideState(); stale(false); clearTimeout(statusTimer); conn(true, "US view: live"); render();
  }
  function stale(on) { root.classList.toggle("us-stale", on); }
  function refresh() { S.data = null; tip.hidden = true; syncSess(); open(); }
  function showState(html) { const s = $("usState"); s.innerHTML = html; s.hidden = false; }
  function hideState() { $("usState").hidden = true; }

  // ── drawing: the map's circular view (flowdraw.js: the drawing the money flow map uses) ─────────────────
  // Each group (or stock) is a sphere on a ring around the level's own figures: its size the dollars traded, its
  // colour the flow z's direction (green in, red out, grey no clear flow) and its glow how unusual. The rotation
  // arrows run between them from red (the source) to green (the destination), solid when net buying pressure
  // agrees, with the map's particles when MOTION is on. The 15 largest (11 on a phone) are shown, the rest summed in one
  // "others" node (the table lists each). The ring keeps the map's dark card in both themes.
  const D = window.MFDraw, ringMax = (narrow) => (narrow ? 11 : 15);
  let css = getComputedStyle(document.documentElement), COL = {}, LIGHT = false;
  function readCol() {
    css = getComputedStyle(document.documentElement);
    LIGHT = document.documentElement.dataset.theme === "light";
    COL = { in: css.getPropertyValue("--in").trim() || "#22d38a", out: css.getPropertyValue("--out").trim() || "#ff4d6d",
      neu: css.getPropertyValue("--neu").trim() || "#8b97a8", panel: css.getPropertyValue("--panel").trim() || "#0f141a",
      text: css.getPropertyValue("--text").trim() || "#e8edf3", line: css.getPropertyValue("--line").trim() || "#1f2731" };
  }
  readCol();
  window.addEventListener("themechange", () => { readCol(); if (S.data && S.visible) render(); });
  $("usTheme").addEventListener("click", () => { const b = document.getElementById("themeBtn"); if (b) b.click(); });
  const idOf = (r) => r.id || r.symbol;
  const SHORT = { "Information Technology": "TECH", "Health Care": "HLTH", "Financials": "FIN", "Consumer Discretionary": "DISC",
    "Communication Services": "COMM", "Industrials": "INDU", "Consumer Staples": "STPL", "Energy": "ENGY", "Utilities": "UTIL",
    "Real Estate": "REAL", "Materials": "MATL", "Unclassified": "?" };
  const BRIEF = { "Information Technology": "Info Tech", "Communication Services": "Comm. Services",     // (under it, where
    "Consumer Discretionary": "Cons. Discretionary", "Consumer Staples": "Cons. Staples" };           // the whole has no room)
  function shortName(r) {                                  // inside the sphere: a symbol, a sector's code, initials
    if (r.symbol) return r.symbol;
    if (r.others) return "+" + r.others;
    if (SHORT[r.name]) return SHORT[r.name];
    const w = String(r.name || "").split(/[\s,&/-]+/).filter((x) => x && !/^(and|of|the|for|in)$/i.test(x));
    return (w.length === 1 ? w[0].slice(0, 4) : w.slice(0, 4).map((x) => x[0]).join("")).toUpperCase();
  }
  const RG = { nodes: [], edges: [], order: {}, layer: document.createElement("canvas"), parts: [], L: null };
  function draw() {
    if (!S.data) return;
    const rect = canvas.parentElement.getBoundingClientRect(), dpr = Math.min(2, window.devicePixelRatio || 1);
    const W = Math.max(280, rect.width), H = Math.max(220, rect.height), narrow = W < 560;
    for (const c of [canvas, RG.layer]) { c.width = Math.round(W * dpr); c.height = Math.round(H * dpr); }
    canvas.style.width = W + "px"; canvas.style.height = H + "px";
    const Rb = narrow ? 15 : Math.max(17, Math.min(34, Math.min(W * 0.6, H) * 0.046));        // (the map's node size)
    const all = S.data.groups || S.data.stocks || [], total = all.reduce((s, r) => s + (r.gross_usd || 0), 0);
    // (Unclassified and "other" groups under 0.5% of the level's dollars: the table lists them, the ring leaves them)
    const rows = D.topN(all.filter((r) => !(/^us:.*(:00|x)$/.test(r.id || "") && (r.gross_usd || 0) < 0.005 * total)), ringMax(narrow));
    const key = `${S.parent}|${S.tf}|${sessOf()}|${narrow}`;      // (one level's slots kept while it shows: flowdraw.js keepOrder)
    const order = D.keepOrder(RG.order[key], rows.map(idOf));
    RG.order = { [key]: order };
    const byId = Object.fromEntries(rows.map((r) => [idOf(r), r])), n = order.length;
    const padX = narrow ? 42 : 70, padTop = Rb * 1.5 + 6, padBot = Rb * 1.3 + (narrow ? 30 : 38);
    const cx = W / 2, cy = padTop + (H - padTop - padBot) / 2;
    const rx = Math.max(40, W / 2 - padX), ry = Math.max(40, (H - padTop - padBot) / 2);
    const spacing = (2 * Math.PI * Math.min(rx, ry)) / Math.max(1, n);
    const rMax = Math.max(9, Math.min(Rb * 1.45, spacing * 0.36)), rMin = Math.max(6, rMax * 0.36);
    const vmax = Math.max(1, ...rows.map((r) => r.gross_usd || 0)), P = D.ring(n, cx, cy, rx, ry);
    RG.L = { W, H, dpr, narrow, R: Rb, cx, cy, rx, ry, cr: Math.max(28, Math.min(rx, ry) * 0.3),
      fs: narrow ? 10 : Math.round(Math.max(11, Math.min(13, Rb * 0.4))),
      labelW: Math.max(44, Math.min(narrow ? 84 : 132, spacing * 0.95)) };
    RG.nodes = order.flatMap((id, i) => id == null ? [] :                // (an empty slot: the one a circle left)
      [{ x: P[i].x, y: P[i].y, R: D.radius(byId[id].gross_usd, vmax, rMin, rMax), r: byId[id] }]);
    S.rects = RG.nodes;                                     // (the keys move through them in the ring's order)
    labels(RG.L);
    RG.edges = arrows(RG.L, S.data); RG.parts = D.particles(RG.edges);
    drawStatic(); blit();
    if (S.motion) animate();
  }
  function drawStatic() {
    const L = RG.L, d = S.data; if (!L || !d) return;
    const g = RG.layer.getContext("2d");
    g.setTransform(L.dpr, 0, 0, L.dpr, 0, 0); g.clearRect(0, 0, L.W, L.H);
    g.strokeStyle = "rgba(140,160,190,0.07)"; g.lineWidth = 1;          // (faint rings, as the map's around the Fed)
    for (const k of [0.36, 0.64, 1]) { g.beginPath(); g.ellipse(L.cx, L.cy, L.rx * k, L.ry * k, 0, 0, Math.PI * 2); g.stroke(); }
    for (const e of RG.edges) D.edge(g, e.a, e.b, e.c, e.share, e.dashed);
    centre(g, L, d);
    for (const nd of RG.nodes) node(g, L, nd, idOf(nd.r) === S.hover, idOf(nd.r) === S.selId);
  }
  const disc = (nd, pad = 0) => ({ x0: nd.x - nd.R - pad, y0: nd.y - nd.R - pad, x1: nd.x + nd.R + pad, y1: nd.y + nd.R + pad });
  function labels(L) {                                     // the two lines under each circle: its name (whole where there
    const g = RG.layer.getContext("2d"), NAME = `600 ${L.fs}px "Segoe UI", sans-serif`;     // is room, else short), its figures
    const clash = (p, q) => p.x0 < q.x1 && q.x0 < p.x1 && p.y0 < q.y1 && q.y0 < p.y1;
    const put = (nd, s, w) => {
      g.font = NAME; nd.name = fit(g, s, w);
      const lw = g.measureText(nd.name).width;              // (never clipped at the edges)
      nd.lx = Math.max(lw / 2 + 2, Math.min(L.W - lw / 2 - 2, nd.x));
      nd.fx = Math.max(2, Math.min(L.W - nd.fw - 2, nd.lx - nd.fw / 2));
      nd.box = { x0: Math.min(nd.lx - lw / 2, nd.fx), x1: Math.max(nd.lx + lw / 2, nd.fx + nd.fw), y0: nd.y + nd.R + 3, y1: nd.y + nd.R + 2 * L.fs + 8 };
    };
    for (const nd of RG.nodes) {
      const r = nd.r, est = (r.est_share || 0) > 0.1 ? "≈ " : "";
      nd.full = est + (r.symbol || r.name || ""); nd.brief = est + (r.symbol || BRIEF[r.name] || r.name || "");
      nd.zs = r.symbol || r.others ? fmtUsd(r.net_usd) : fmtZ(r.flow_z); nd.cs = fmtPct(r.ret_pct);
      g.font = `600 ${L.fs - 1}px Consolas, monospace`; nd.cx = g.measureText(nd.zs).width + 7; nd.fw = nd.cx + g.measureText(nd.cs).width;
      put(nd, nd.full, L.labelW);
      if (nd.name !== nd.full) put(nd, nd.brief, L.labelW);
    }
    const hub = disc({ x: L.cx, y: L.cy, R: L.cr });
    const room = (nd) => !clash(nd.box, hub) && !RG.nodes.some((o) => o !== nd && (clash(nd.box, o.box) || clash(nd.box, disc(o, 2))));
    for (const nd of RG.nodes) {
      if (nd.name === nd.full) continue;
      put(nd, nd.full, Infinity); if (room(nd)) continue;
      put(nd, nd.brief, Infinity); if (!room(nd)) put(nd, nd.brief, L.labelW);
    }
    // two labels that touch, or one that runs under the next circle (a phone's full ring): moved apart, a little
    const move = (nd, by) => {
      const dx = Math.max(2 - nd.box.x0, Math.min(L.W - 2 - nd.box.x1, by));
      if (Math.abs(by) <= 24) { nd.lx += dx; nd.fx += dx; nd.box = { ...nd.box, x0: nd.box.x0 + dx, x1: nd.box.x1 + dx }; }
    };
    for (let k = 0; k < 4; k++) for (const p of RG.nodes) for (const q of RG.nodes) {
      if (p === q) continue;
      if (clash(p.box, disc(q, 3))) move(p, p.x < q.x ? q.x - q.R - 3 - p.box.x1 : q.x + q.R + 3 - p.box.x0);
      const by = (p.box.x1 + 6 - q.box.x0) / 2;
      if (p.x < q.x && clash({ ...p.box, x1: p.box.x1 + 6 }, q.box)) { move(p, -by); move(q, by); }
    }
  }
  function arrows(L, d) {                                  // the level's arrows, each routed clear of what is between
    const at = Object.fromEntries(RG.nodes.map((nd) => [idOf(nd.r), nd]));
    return (d.stocks ? [] : d.edges || []).flatMap((e) => {
      const a = at[e.from], b = at[e.to]; if (!a || !b) return [];
      // (as thick as the rotation is strong, on one scale: by its share of the arrows shown, a weak one alone was the thickest)
      const share = Math.max(0.05, Math.min(0.4, 0.16 * (e.weight || 0))), pad = 4 + (2 + 11 * share) / 2;
      const boxes = RG.nodes.flatMap((nd) => {
        const own = nd === a || nd === b, t = nd.box, lab = { x0: t.x0 - pad, y0: t.y0 - pad, x1: t.x1 + pad, y1: t.y1 + pad, own };
        return own ? [lab] : [lab, disc(nd, pad)];
      });
      const c = D.route(a, b, L, boxes);
      return [{ a, b, c, share, dashed: !e.flow_confirmed, span: D.span(a, b, c, [a.box, b.box]) }];
    });
  }
  // the centre's name inside its circle: in capitals on one line or two, smaller if it must; then (a phone) in plain
  // letters on up to three; cut only where these have no room either. {f: its size, lines: [[text, y]], down: what the
  // figures under it move by}
  function title(g, name, cr, fs) {
    const y = (i, k) => fs * (1.1 * i - 0.95 * (k - 1) - 0.55);      // (the baseline of line i of k, from the middle)
    const room = (i, k, f) => Math.min(cr * 1.8, 2 * Math.sqrt(Math.max(0, cr * cr - (y(i, k) - 0.75 * f) ** 2)) - 4);
    const cuts = (w, k) => k === 1 ? [[w.join(" ")]] : w.slice(k - 1).flatMap((_, i) => cuts(w.slice(i + 1), k - 1).map((r) => [w.slice(0, i + 1).join(" "), ...r]));
    for (const [s, most] of [[name.toUpperCase(), 2], [name, 3]]) for (let f = fs; f >= 9; f--) {
      g.font = `700 ${f}px "Segoe UI", sans-serif`;
      const wide = (p) => Math.max(...p.map((x) => g.measureText(x).width)), words = s.split(" ");
      for (let k = 1; k <= Math.min(most, words.length); k++) {
        const fits = cuts(words, k).filter((p) => p.every((x, i) => g.measureText(x).width <= room(i, k, f)));
        if (fits.length) return { f, lines: fits.reduce((a, b) => (wide(b) < wide(a) ? b : a)).map((x, i) => [x, y(i, k)]), down: 0.2 * fs * (k - 1) };
      }
    }
    return { f: 9, lines: [[fit(g, name, cr * 1.8), y(0, 1)]], down: 0 };
  }
  function centre(g, L, d) {                                // the level's own figures, where the map has the Fed
    const pg = d.parent_group || d.market || {}, cr = L.cr, C = D.COL;
    g.save(); g.shadowColor = "rgba(242,184,75,0.25)"; g.shadowBlur = 22;
    g.fillStyle = "rgba(14,17,22,0.92)"; g.strokeStyle = "rgba(220,226,234,0.5)"; g.lineWidth = 1.4;
    g.beginPath(); g.arc(L.cx, L.cy, cr, 0, Math.PI * 2); g.fill(); g.stroke(); g.restore();
    const fs = Math.max(9, Math.min(13, Math.round(cr * 0.2)));
    const { f, lines, down } = title(g, levelName(), cr, fs);
    g.textAlign = "center"; g.fillStyle = C.text; g.font = `700 ${f}px "Segoe UI", sans-serif`;
    for (const [s, y] of lines) g.fillText(s, L.cx, L.cy + y);
    g.font = `700 ${fs}px Consolas, monospace`;
    g.fillStyle = pg.net_usd == null || nil(pg.net_usd, 1e3) ? C.muted : pg.net_usd > 0 ? C.in : C.out;
    g.fillText(fit(g, `${fmtUsd(pg.net_usd)}${pg.flow_z != null ? " " + fmtZ(pg.flow_z) : ""}`, cr * 1.85), L.cx, L.cy + fs * 0.75 + down);
    g.fillStyle = C.muted; g.font = `${Math.max(9, fs - 2)}px "Segoe UI", sans-serif`;
    g.fillText(fit(g, `${fmtUsd(pg.gross_usd).replace("+", "")} traded`, cr * 1.7), L.cx, L.cy + fs * 2 + down);
  }
  function node(g, L, nd, hot, sel) {                      // a sphere, its name, then its flow z and return
    // a stock (and "others") has no flow z: its colour is its net buying pressure's side (|φ| 0.4% or more), no glow,
    // and its net $ is said where a group says its σ
    const r = nd.r, Rn = nd.R * (hot ? 1.08 : 1), C = D.COL, plain = !!(r.symbol || r.others);
    const phi = r.phi ?? (r.gross_usd ? (r.net_usd || 0) / r.gross_usd : null);
    const col = plain ? D.color(phi == null ? null : 0, phi == null ? null : phi >= 0.004 ? "inflow" : phi <= -0.004 ? "outflow" : "neutral")
      : D.color(r.flow_z, r.direction);
    D.sphere(g, nd, Rn, { col, z: plain ? null : r.flow_z, dashed: (r.est_share || 0) > 0.5, short: shortName(r) });
    if (sel) { g.strokeStyle = C.text; g.lineWidth = 2; g.beginPath(); g.arc(nd.x, nd.y, Rn + 5, 0, Math.PI * 2); g.stroke(); }
    const fs = L.fs, y2 = nd.y + Rn + 2 * fs + 6;             // (laid out by labels())
    const text = (s, x, y, fill) => { g.strokeText(s, x, y); g.fillStyle = fill; g.fillText(s, x, y); };
    g.strokeStyle = "rgba(7,9,12,0.88)"; g.lineWidth = 3.5; g.lineJoin = "round";          // (an arrow behind a label never hides it)
    g.textAlign = "center"; g.font = `600 ${fs}px "Segoe UI", sans-serif`;
    text(nd.name, nd.lx, nd.y + Rn + fs + 3, C.text);
    g.font = `600 ${fs - 1}px Consolas, monospace`; g.textAlign = "left";
    text(nd.zs, nd.fx, y2, plain ? (r.net_usd == null || nil(r.net_usd, 1e3) ? C.muted : r.net_usd > 0 ? C.in : C.out) : r.flow_z == null ? C.muted : col);
    text(nd.cs, nd.fx + nd.cx, y2, r.ret_pct == null || nil(r.ret_pct, 0.01) ? C.muted : r.ret_pct > 0 ? C.in : C.out);
  }
  function fit(g, s, w) {                                  // a label cut to its room
    if (g.measureText(s).width <= w) return s;
    while (s.length > 2 && g.measureText(s + "…").width > w) s = s.slice(0, -1);
    return s + "…";
  }
  function blit() {
    if (!RG.L) return;
    ctx.setTransform(1, 0, 0, 1, 0, 0); ctx.clearRect(0, 0, canvas.width, canvas.height); ctx.drawImage(RG.layer, 0, 0);
  }
  let raf = 0, lastFrame = 0;                               // the particles, as the map's (30 fps at most)
  function animate() { if (!raf) raf = requestAnimationFrame(frame); }
  function frame(ts) {
    raf = 0;
    if (!S.motion || !S.visible || document.hidden || !RG.parts.length || root.classList.contains("us-stale")) { blit(); return; }
    raf = requestAnimationFrame(frame);
    if (ts - lastFrame < 33) return;
    lastFrame = ts; blit();
    ctx.setTransform(RG.L.dpr, 0, 0, RG.L.dpr, 0, 0); D.drawParticles(ctx, RG.parts, ts / 1000);
  }
  document.addEventListener("visibilitychange", () => { if (!document.hidden && S.visible && S.motion) animate(); });
  function render() {
    const d = S.data, rows = d.groups || d.stocks || [], m = d.market || {}, f = d.freshness || {};
    const et = (iso) => new Date(iso).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", timeZone: "America/New_York" }) + " ET";
    const conf = f.confirmed_through ? et(f.confirmed_through) : null;     // (New York time, as the window's label)
    const live = f.live_through ? et(f.live_through) : null;
    const night = d.session === "night", next = night ? d.window.next_night_open : d.window.next_regular_open;
    const wu = d.warmup || {}, nextOpen = d.window.pinned && next ? new Date(next) : null;
    const parts = [esc(d.window.label)];
    if (nextOpen) parts.push(`next ${night ? "night" : "session"} ${nextOpen.toLocaleString([], { weekday: "short", hour: "2-digit", minute: "2-digit" })} your time`);
    const ap = !!d.window.auction_pending;                // (the closing auction's bucket: not estimated, SIP has it ~16:21)
    if (d.lane === "live" && !d.window.pinned && !night) {
      if (live && f.live_through > (f.confirmed_through || "")) parts.push(`≈ LIVE est. to ${ap ? et(d.window.end) : live}`);
      else if (d.session !== "reg") parts.push("no live estimate before the open or after the close");
    }
    if (ap) parts.push(`<b>closing auction pending</b> (its dollars come with SIP's, about 16:21 ET)`);
    if (conf && !d.window.pinned) parts.push(`✓ SIP to ${conf}`);
    if (night) parts.push(`${m.traded || 0} of ${m.members || 0} stocks traded, no live estimate at night`);
    if (f.nowcast_median_err_pct != null) parts.push(`estimate's median error ${f.nowcast_median_err_pct.toFixed(1)}%`);
    const h = wu.history || {};
    if (night) { if (wu.baseline_sessions < wu.z_at) parts.push(`${wu.baseline_sessions} nights of history (rvol from ${wu.rvol_at}, z from ${wu.z_at})`); }
    else if (h.of && h.done < h.of) parts.push(`history ${h.done}/${h.of} sessions (rvol from ${wu.rvol_at}, z from ${wu.z_at})`);
    if (!night) parts.push(`${m.members || 0} stocks`);
    $("usFresh").innerHTML = parts.join(" · ");
    $("usCrumbs").innerHTML = shownCrumbs().map((c, k, a) => k === a.length - 1 ? `<b>${esc(c.name)}</b>` : `<a href="#" data-i="${c.i}">${esc(c.name)}</a>`).join(" › ");
    const pg = d.parent_group || m, sub = d.parent !== "us:mkt";        // the group drilled into, the market beside it
    $("usMarket").innerHTML = `<h3>${esc(levelName())}</h3>` +
      `<div class="row"><span>Dollars traded</span><span>${fmtUsd(pg.gross_usd).replace("+", "")}${pg.rvol != null ? ` · ${pg.rvol.toFixed(2)}× usual` : ""}</span></div>` +
      (sub && pg.share != null ? `<div class="row"><span>Share of the market's dollars</span><span>${(pg.share * 100).toFixed(1)}%</span></div>` : "") +
      `<div class="row"><span>Net buying pressure (est.)</span><span class="${cls(pg.net_usd, 1e3)}">${fmtUsd(pg.net_usd)}${pg.flow_z != null ? ` (${fmtZ(pg.flow_z)})` : ""}</span></div>` +
      `<div class="row"><span>Return</span><span class="${cls(pg.ret_pct, 0.01)}">${fmtPct(pg.ret_pct)}${pg.z != null ? ` (${fmtZ(pg.z)})` : ""}</span></div>` +
      (pg.breadth ? `<div class="row"><span>Advancers / decliners</span><span>${known(pg.breadth) ? `${pg.breadth.adv} / ${pg.breadth.dec}` : "—"}${pg.breadth.up_volume_pct != null ? ` · ${pg.breadth.up_volume_pct.toFixed(0)}% up-volume` : ""}</span></div>` : "") +
      (pg.breadth_daily ? `<div class="row"><span>52-week highs / lows</span><span>${pg.breadth_daily.new_highs} / ${pg.breadth_daily.new_lows}</span></div>` +
        `<div class="row"><span>Above 50- / 200-day average</span><span>${pg.breadth_daily.above_50dma_pct == null ? "—" : pg.breadth_daily.above_50dma_pct.toFixed(0) + "%"} / ${pg.breadth_daily.above_200dma_pct == null ? "—" : pg.breadth_daily.above_200dma_pct.toFixed(0) + "%"}</span></div>` : "") +
      (sub ? `<div class="row muted"><span>US market</span><span>${fmtUsd(m.gross_usd).replace("+", "")} · net ${fmtUsd(m.net_usd)} · ${fmtPct(m.ret_pct)}</span></div>` : "") +
      legendHtml(d) + edgesHtml(d, rows) + taxHtml(d) + HOW(d);
    const stock = !!d.stocks;
    const head = stock ? ["Stock", "Net $ (est.)", "Dollars", "φ", "Return", "z", "rvol"] : ["Group", "Net $ (est.)", "Flow z", "Dollars", "rvol", "Δ share", "Return", "z", "A / D", "Top (share of net)"];
    const keyOf = { "Net $ (est.)": "net", "Flow z": "flow_z", "Dollars": "gross", "rvol": "rvol", "z": "z" };
    const sorted = rows.slice().sort((a, b) => S.sort === "net" ? Math.abs(b.net_usd || 0) - Math.abs(a.net_usd || 0)
      : S.sort === "flow_z" ? Math.abs(b.flow_z || 0) - Math.abs(a.flow_z || 0) : S.sort === "rvol" ? (b.rvol || 0) - (a.rvol || 0)
        : S.sort === "z" ? Math.abs(b.z || 0) - Math.abs(a.z || 0) : (b.gross_usd || 0) - (a.gross_usd || 0));
    $("usTable").innerHTML = `<thead><tr>${head.map((h) => `<th${keyOf[h] ? ` data-sort="${keyOf[h]}" class="sortable"` : ""}>${esc(h)}</th>`).join("")}</tr></thead><tbody>` +
      sorted.map((r) => stock
        ? `<tr data-sym="${esc(r.symbol)}" class="tap"><td>${(r.est_share || 0) > 0.1 ? "≈ " : ""}${esc(r.symbol)}${r.approx ? ` <span class="muted" title="${esc(placedBy(r))}">approx.</span>` : ""} <span class="muted">${esc((r.name || "").slice(0, 28))}</span></td><td class="${cls(r.net_usd, 1e3)}">${fmtUsd(r.net_usd)}</td><td>${fmtUsd(r.gross_usd).replace("+", "")}</td>` +
          `<td>${r.phi == null ? "—" : fmtPct(r.phi * 100)}</td><td class="${cls(r.ret_pct, 0.01)}">${fmtPct(r.ret_pct)}</td><td>${fmtZ(r.z)}</td><td>${r.rvol == null ? "—" : r.rvol.toFixed(2) + "×"}</td></tr>`
        : `<tr data-id="${esc(r.id)}" class="drill"><td>${(r.est_share || 0) > 0.1 ? "≈ " : ""}${esc(r.name)}${r.thin ? ' <span class="muted">thin</span>' : ""}${r.dominance && r.dominance.dominated ? ` <span class="muted">◐ ${esc((r.top[0] || {}).symbol || "")}</span>` : ""}</td>` +
          `<td class="${cls(r.net_usd, 1e3)}">${fmtUsd(r.net_usd)}</td><td class="${cls(r.flow_z, 0.1)}">${fmtZ(r.flow_z)}</td><td>${fmtUsd(r.gross_usd).replace("+", "")}</td>` +
          `<td>${r.rvol == null ? "—" : r.rvol.toFixed(2) + "×"}</td><td>${r.delta_share == null ? "—" : fmtPct(r.delta_share * 100, 1)}</td>` +
          `<td class="${cls(r.ret_pct, 0.01)}">${fmtPct(r.ret_pct)}</td><td>${fmtZ(r.z)}</td><td>${known(r.breadth) ? `${r.breadth.adv} / ${r.breadth.dec}` : "—"}</td>` +
          `<td>${(r.top || []).slice(0, 2).map((t) => `${esc(t.symbol)}${t.share_of_net != null ? ` ${(t.share_of_net * 100).toFixed(0)}%` : ""}`).join(", ")}</td></tr>`).join("") + "</tbody>";
    fundsTable(d.etf_activity);
    $("usNotices").innerHTML = (d.notices || []).map(esc).join(" · ");
    draw();
    spark();
    if (S.focus) { const tr = document.querySelector(`#usTable tr[data-sym="${CSS.escape(S.focus)}"]`); if (tr) { tr.classList.add("focus"); tr.scrollIntoView({ block: "nearest" }); } S.focus = null; }
  }

  // the sector funds: with each snapshot, and between two of them as they trade (`through`: over the map's stream)
  const nyTime = new Intl.DateTimeFormat("en-GB", { timeZone: "America/New_York", hour: "2-digit", minute: "2-digit", second: "2-digit" });
  // (their net: from their own trades as far as those are in, `net_through`; the bars' estimate since, and without them)
  const netOf = (ea, d) => {
    if (!ea.net_through) return "";
    const to = nyTime.format(new Date(ea.net_through)).slice(0, 5), all = ea.net_through >= (ea.through || d.window.end);
    return `Net: from the fund's own trades${d.session === "all" ? " of the regular session" : ""} (bought above the last price, sold below it)` +
      `${all ? "" : `, to ${to} New York; since then estimated from its price`}. A fund's price follows what it holds, so the two can point different ways. `;
  };
  function fundsTable(ea) {
    $("usEtf").hidden = !(ea && ea.rows && ea.rows.length);
    if (!ea || !ea.rows) return;
    $("usEtf").innerHTML = `<h3>${esc(ea.title)}</h3><table class="us-table"><thead><tr><th>Fund</th><th>${ea.net_through ? "Net $" : "Net $ (est.)"}</th><th>Flow z</th><th>Dollars</th><th>rvol</th><th>Return</th></tr></thead><tbody>` +
      ea.rows.slice().sort((a, b) => (b.gross_usd || 0) - (a.gross_usd || 0)).map((r) =>
        `<tr><td>${esc(r.symbol)} <span class="muted">${esc(r.name)}</span></td><td class="${cls(r.net_usd, 1e3)}">${fmtUsd(r.net_usd)}</td><td class="${cls(r.flow_z, 0.1)}">${fmtZ(r.flow_z)}</td>` +
        `<td>${fmtUsd(r.gross_usd).replace("+", "")}</td><td>${r.rvol == null ? "—" : r.rvol.toFixed(2) + "×"}</td><td class="${cls(r.ret_pct, 0.01)}">${fmtPct(r.ret_pct)}</td></tr>`).join("") +
      `</tbody></table><div class="note muted">${ea.through ? `Live to ${nyTime.format(new Date(ea.through))} New York, trade by trade. ` : ""}${netOf(ea, S.data)}A fund's trading, not its creations and redemptions; never added into the stock groups.</div>`;
  }

  let sparkAt = {}, sparkAsk = "";
  const sparkKey = (d) => !d || d.tf !== "today" || d.session !== "reg" || d.stocks ? "" : `${d.parent}|${S.lane}|${LIGHT ? "light" : "dark"}`;
  async function spark() {                                 // (TODAY's strip: drawn only while its own window and group show)
    const box = $("usSpark"), d = S.data, key = sparkKey(d);
    if (!key) { box.innerHTML = ""; return; }
    const id = d.parent, now = Date.now(), ask = `${key}|${d.gen}`;
    if (sparkAt.key !== key) box.innerHTML = "";
    else if (sparkAt.gen === d.gen || now - sparkAt.t < 60000) { if (!box.firstChild) box.innerHTML = sparkAt.html; return; }
    if (sparkAsk === ask) return;                          // (asked, not here yet)
    sparkAsk = ask;
    try {
      const h = await (await fetch(`/api/v1/us/history/${encodeURIComponent(id)}?${q({ res: "5m", lane: S.lane })}`, { cache: "no-store" })).json();
      const P = h.points || [];
      if (P.length < 2) { if (sparkKey(S.data) === key) box.innerHTML = ""; return; }
      const W = 276, H = 78, vals = P.flatMap((p) => [p[1], p[5], p[6]]).filter((v) => v != null);
      const lo = Math.min(...vals), hi = Math.max(...vals), span = (hi - lo) || 1, n = h.session_points || 79;   // (43 when it closes at 13:00)
      const x = (i) => (i / (n - 1)) * W, y = (v) => H - ((v - lo) / span) * (H - 6) - 3;
      const band = P.filter((p) => p[5] != null && p[6] != null);
      const poly = band.length > 1 ? band.map((p) => `${x(P.indexOf(p)).toFixed(1)},${y(p[6]).toFixed(1)}`).join(" ") + " " +
        band.slice().reverse().map((p) => `${x(P.indexOf(p)).toFixed(1)},${y(p[5]).toFixed(1)}`).join(" ") : "";
      const line = P.map((p, i) => `${x(i).toFixed(1)},${y(p[1]).toFixed(1)}`).join(" ");
      const cells = P.map((p, i) => { const ph = p[2] > 0 ? p[3] / p[2] : 0, a = Math.min(0.9, Math.abs(ph) * 8);
        return `<rect x="${x(i).toFixed(1)}" y="0" width="${(W / n + 0.5).toFixed(1)}" height="12" fill="${ph >= 0 ? COL.in : COL.out}" fill-opacity="${a.toFixed(2)}"${p[4] ? "" : ' stroke-dasharray="2 2"'}/>`; }).join("");
      const html = `<div class="note muted">Today against the usual range (the same clock, p10-p90 of the past sessions), and net buying pressure by 5 minutes</div>` +
        `<svg viewBox="0 0 ${W} ${H}" width="100%" height="${H}" aria-label="today's index and its usual range">${poly ? `<polygon points="${poly}" fill="${COL.neu}" fill-opacity="0.18"/>` : ""}` +
        `<polyline points="${line}" fill="none" stroke="${COL.text}" stroke-width="1.6"/></svg>` +
        `<svg viewBox="0 0 ${W} 12" width="100%" height="12" aria-label="net buying pressure by 5 minutes">${cells}</svg>`;
      if (sparkKey(S.data) !== key) return;                 // (another window or group meanwhile)
      sparkAt = { key, gen: d.gen, t: now, html };
      box.innerHTML = html;
    } catch { if (sparkKey(S.data) === key) box.innerHTML = ""; } finally { if (sparkAsk === ask) sparkAsk = ""; }
  }
  const PLACED = { ssga: "Sector from its SPDR sector fund's holdings, its group by Finnhub's industry (no GICS without a contact)",
                   finnhub_sector: "Sector and group by Finnhub's industry (no GICS without a contact)" };
  const placedBy = (r) => PLACED[r.class_source] || "Placed by Finnhub (peers or its industry), not by an S&P list";
  function taxHtml(d) {                                   // how much of the dollars is placed approximately
    const t = d.taxonomy || {}, bits = [];
    const review = t.review ? `<div class="note us-prompt">${esc(t.review)}</div>` : "";
    if (t.id === "sectors-approx" && t.approx_share) {     // (no contact: the S&P 500 by the SPDR funds, the rest by Finnhub)
      const f = t.ssga_share || 0;
      bits.push(`sectors approximate: ${(f * 100).toFixed(1)}% of the dollars placed by the SPDR sector funds' holdings, ` +
        `${(Math.max(0, t.approx_share - f) * 100).toFixed(1)}% by Finnhub's industry`);
    } else if (t.approx_share) bits.push(`${(t.approx_share * 100).toFixed(1)}% of the dollars in stocks placed approximately (Finnhub)`);
    if (t.unclassified_share) bits.push(`${(t.unclassified_share * 100).toFixed(1)}% Unclassified`);
    const part = bits.length ? `<div class="note muted">${esc(bits.join(" · "))}</div>` : "";
    if (!t.prompt) return review + part;
    const cut = t.prompt.indexOf(": "), title = cut > 0 && cut < 60 ? t.prompt.slice(0, cut) : "About the sectors";
    return review + fold("tax", title, `<p>${esc(title === t.prompt.slice(0, cut) ? t.prompt.slice(cut + 2) : t.prompt)}</p>${part}`, "us-prompt");
  }
  // the side panel's words: what the map shows, always there; the longer notes folded, each kept as the reader left it
  const fold = (key, title, html, css = "") =>
    `<details class="note us-fold ${css}" data-k="${key}"${S.open[key] ? " open" : ""}><summary>${esc(title)}</summary>${html}</details>`;
  $("usMarket").addEventListener("toggle", (e) => { const k = e.target.dataset && e.target.dataset.k; if (k) S.open[k] = e.target.open; }, true);
  // how far to trust the colours, by session: set against signed trades (README 3.10). At night nothing can check them:
  // most trades print between the bid and the ask, and the two ways of telling a trade's side disagree
  const trust = (d) => {
    const who = d.stocks ? "one stock's side" : "a sector's colour", n = d.stocks ? 6 : 7;
    if (d.session === "night") return "Estimated from prices and volume, and a weak guess at night: trading is thin, and who bought cannot be checked. Look at the dollars and returns first.";
    return "Estimated from prices and volume while the session trades: " + (d.session === "ext"
      ? `before the open ${who} is right about ${n} times in 10, with the hours after the close 5 to 6 (a coin toss has 5).`
      : `over an hour or a day, ${who} is right about ${n} times in 10${d.stocks ? " (a coin toss has 5)" : ""}.`) + " A jump between two sessions is in the return, not in the colour. It says what has happened, not what comes next.";
  };
  const legendHtml = (d) =>
    `<div class="note us-legend"><b class="up">Green</b>: ${d.stocks ? "net buying (est.)" : "more buying than usual for that group"}. ` +
    `<b class="down">Red</b>: ${d.stocks ? "net selling" : "more selling"}. Size: dollars traded.</div><div class="note muted">${trust(d)}</div>`;
  const HOW = (d) => fold("how", "How to read it, and how far to trust it",
    `<p><b>Size</b>: dollars traded. The ${ringMax(canvas.parentElement.clientWidth < 560)} largest are drawn, the rest summed in one "others" circle; the table lists each.</p>` +
    `<p><b>Colour</b>: flow z, how unusual the window's net buying pressure is against the same hours of the past sessions. Green: more buying than usual for that group; red: more selling; grey: within ±0.5σ. The glow is the stronger the more unusual. A stock's colour is the side of its net buying pressure.</p>` +
    `<p><b>Green and down?</b> The colour reads the moves while the session trades. The return also counts the jump from one session to the next (news overnight), so a stock can gap down, be bought all day, and show both.</p>` +
    `<p><b>Arrows</b>: rotation, from a group that fell against the others (the red end) to one that rose (the green end); the stronger, the thicker. Solid: net buying pressure agrees (below zero at the source, above at the destination). Dashed: only prices say so.</p>` +
    `<p><b>How sure</b>: net buying pressure is estimated from prices and volume, not a count of who bought. Set against signed trades, a sector's colour has the right side about 7 times in 10, over an hour or a whole day; a solid arrow points the right way about 7 in 10 over an hour, a dashed one 6; one stock's net has the right side about 6 in 10 (a coin toss has 5).</p>` +
    (d.session === "night" ? `<p><b>At night</b>: that was measured by day. At night most trades print between the bid and the ask, so even the trades do not show who bought, and the colours cannot be checked. A stock's night move was, on average, still there at the open; it said nothing about the rest of the day.</p>` : "") +
    `<p><b>Not a forecast</b>: the colours did not foretell the next hour or day, nor the arrows the next day.</p>` +
    `<p>≈ estimated; a dashed ring: mostly estimated.</p>`);
  function whyNone(d) {                                     // why a level has no arrow at all, in one sentence (the arrows
    // compare prices: a red circle can still have risen as the others did)
    const R = Object.values(d.no_edge || {}), vs = d.parent === "us:mkt" ? "the market" : esc((d.parent_group || {}).name || "its parent");
    const far = (side) => R.filter((r) => r.z != null && r.code !== "neutral" && Math.sign(r.z) === side).length, up = far(1), down = far(-1);
    const one = (k, did, not) => `by price, ${k} ${k === 1 ? "group" : "groups"} ${did} clearly against ${vs}, but none ${not} clearly`;
    const see = typeof matchMedia === "function" && matchMedia("(hover: none)").matches ? "tap a circle for" : "hover a circle for";
    if (R.some((r) => r.code === "session")) return "outside the regular session prices are thin, so a group's move has no yardstick";
    if (!R.some((r) => r.z != null)) return R.some((r) => r.code === "no_value") ? "the history is still warming up" : `${see} why`;
    if (d.edges_basis !== "relative" || (up && down)) return `no two groups made a strong enough pair (${see} why)`;
    return (up ? one(up, "rose", "fell") : down ? one(down, "fell", "rose") : `by price, the groups moved together, none clearly against ${vs}`) + ` (${see} its own reason)`;
  }
  function edgesHtml(d, rows) {
    const E = d.edges || [];
    if (d.stocks) return "";
    const nm = {}; for (const r of rows) nm[r.id] = r.name;
    const basis = d.edges_basis === "flow" ? "by flow z" : d.edges_basis === "absolute" ? "by z" : "relative to " + esc((d.parent_group || {}).name || "the market");
    if (!E.length) return `<div class="note muted">No rotation arrows: ${whyNone(d)}.</div>`;
    return `<h3 style="margin-top:12px">Rotation (${basis})</h3>` + E.map((e) =>
      `<div class="row"><span>${esc(nm[e.from] || e.from)} → ${esc(nm[e.to] || e.to)}</span><span class="us-nowrap">${e.weight.toFixed(2)} · ${e.flow_confirmed ? "solid" : "dashed"}</span></div>`).join("") +
      `<div class="note muted">Inferred, never observed. Solid: net buying pressure agrees; dashed: only prices say so.</div>`;
  }

  // ── interaction ────────────────────────────────────────────────────────────────────────
  function drill(id, name) {
    if (LEVEL_OF(id) === "stock") return;
    S.crumbs.push({ id, name }); S.parent = id; writeHash(); refresh();
  }
  function up(i) {                                         // a crumb's level (past its only children: level=next)
    S.crumbs = S.crumbs.slice(0, i + 1); S.parent = S.crumbs[i].id; writeHash(); refresh();
  }
  function back() {                                        // Escape: the level above what is shown, past any skipped
    let i = S.crumbs.length - 2;
    while (i > 0 && S.crumbs[i + 1] && S.crumbs[i + 1].skip) i--;
    if (i >= 0 && S.crumbs[i + 1] && S.crumbs[i + 1].skip) return;   // (the market's own single child: nothing above)
    if (i >= 0) { S.crumbs = S.crumbs.slice(0, i + 1); S.parent = S.crumbs[i].id; writeHash(); refresh(); }
  }
  function writeHash() { const h = `#/us/${S.parent}`; if (location.hash !== h) history.pushState(null, "", h); }
  $("usCrumbs").addEventListener("click", (e) => { const a = e.target.closest("a[data-i]"); if (!a) return; e.preventDefault(); up(+a.dataset.i); });
  const PHONE = window.matchMedia("(max-width: 640px)");
  $("usTable").addEventListener("click", (e) => {
    if (!S.data) return;                                 // (a new level or window loading)
    const th = e.target.closest("th[data-sort]"); if (th) { S.sort = th.dataset.sort; return render(); }
    const tr = e.target.closest("tr[data-id]");
    if (tr) { const r = (S.data.groups || []).find((g) => g.id === tr.dataset.id); if (r) { if (PHONE.matches) sheet(r); else drill(r.id, r.name); } return; }
    const ts = e.target.closest("tr[data-sym]");
    if (ts && PHONE.matches) { const r = (S.data.stocks || []).find((x) => x.symbol === ts.dataset.sym); if (r) sheet(r); }
  });
  function sheet(r) {                                      // phones: a row's figures in a sheet from the bottom
    tip.hidden = true; $("usSheetBody").innerHTML = tipHtml(r);
    const drillBtn = $("usSheetDrill"); drillBtn.hidden = !!r.symbol || !!r.others;
    drillBtn.onclick = () => { $("usSheet").hidden = true; drill(r.id, r.name); };
    $("usSheet").hidden = false;
  }
  $("usSheetClose").addEventListener("click", () => { $("usSheet").hidden = true; });
  // keys: "/" search, Escape up, arrows move between the circles, Enter opens one
  document.addEventListener("keydown", (e) => {
    if (!S.visible || e.ctrlKey || e.metaKey || e.altKey) return;
    const typing = e.target && (e.target.tagName === "INPUT" || e.target.tagName === "TEXTAREA");
    if (e.key === "/" && !typing) { e.preventDefault(); $("usSearch").focus(); return; }
    if (typing) return;
    if (e.key === "Escape") { if (!$("usSheet").hidden) { $("usSheet").hidden = true; return; } if (S.crumbs.length > 1) back(); return; }
    if ((e.key === "ArrowRight" || e.key === "ArrowLeft") && S.rects.length) {     // (the selection is a group's id)
      e.preventDefault(); const at = S.rects.findIndex((t) => idOf(t.r) === S.selId);
      const n = ((at < 0 ? -1 : at) + (e.key === "ArrowRight" ? 1 : -1) + S.rects.length) % S.rects.length;
      S.selId = idOf(S.rects[n].r); drawStatic(); blit(); return;
    }
    const st = S.rects.find((t) => idOf(t.r) === S.selId);
    if (e.key === "Enter" && st && !st.r.symbol && !st.r.others) { S.selId = null; drill(st.r.id, st.r.name); }
  });
  let searchTimer = null, results = [];
  $("usSearch").addEventListener("input", () => { results = []; clearTimeout(searchTimer); searchTimer = setTimeout(search, 200); });
  $("usSearch").addEventListener("keydown", async (e) => {
    if (e.key === "Enter") {                               // (this query's results, asked now if they are not in)
      e.preventDefault(); clearTimeout(searchTimer);
      if (!results.length || results.q !== $("usSearch").value.trim()) await search();
      if (results.length) go(results[0]);
    }
    if (e.key === "Escape") { results = []; $("usSearch").value = ""; $("usResults").hidden = true; $("usSearch").blur(); }
  });
  async function search() {
    const v = $("usSearch").value.trim();
    if (!v) { $("usResults").hidden = true; return; }
    try {
      const j = await (await fetch(`/api/v1/us/search?${q({ q: v, limit: 12 })}`, { cache: "no-store" })).json();
      if ($("usSearch").value.trim() !== v) return;          // (an older query's answer)
      results = j.results || [];
      results.q = v;
      $("usResults").innerHTML = results.length ? results.map((x, i) => `<div class="us-result" role="option" data-i="${i}">${x.kind === "stock"
        ? `<b>${esc(x.symbol)}</b> ${esc(x.name)}${x.approx ? ' <span class="muted">approx.</span>' : ""}` : `${esc(x.name)} <span class="muted">${esc(x.level.replace("_", " "))}</span>`}</div>`).join("")
        : `<div class="us-result muted">Nothing matches</div>`;
      $("usResults").hidden = false;
    } catch { $("usResults").hidden = true; }
  }
  $("usResults").addEventListener("click", (e) => { const el = e.target.closest("[data-i]"); if (el) go(results[+el.dataset.i]); });
  function go(x) {                                         // a group: drill to it; a stock: to its sub-industry, marked
    $("usResults").hidden = true; $("usSearch").value = ""; $("usSearch").blur(); results = [];
    if (x.kind === "stock") { S.focus = x.symbol; location.hash = "#/us/" + x.path[x.path.length - 1]; }
    else location.hash = "#/us/" + x.id;
  }
  const prefetched = new Set();                            // hovering a circle warms its next level (the server's cache)
  function prefetch(r) {
    if (!r || r.symbol || r.others || !S.data) return;
    const k = `${S.data.gen}|${r.id}|${S.tf}|${S.lane}`;
    if (prefetched.has(k)) return;
    if (prefetched.size > 500) prefetched.clear();           // (a tab left open for days: bounded)
    prefetched.add(k);
    fetch(`/api/v1/us/snapshot?${q({ tf: S.tf, level: "next", parent: r.id, session: sessOf(), lane: S.lane, fields: "core" })}`).catch(() => {});
  }
  function hit(x, y, touch) {                              // the nearest circle under the pointer (a finger: wider)
    let best = null, bd = Infinity;
    for (const nd of RG.nodes) { const dd = Math.hypot(nd.x - x, nd.y - y); if (dd < nd.R + (touch ? 16 : 6) && dd < bd) { best = nd; bd = dd; } }
    return best;
  }
  canvas.addEventListener("click", (e) => {
    if (!S.data) return;                                   // (the last ring, dimmed, while a new one loads)
    const b = canvas.getBoundingClientRect(), t = hit(e.clientX - b.left, e.clientY - b.top, PHONE.matches);
    if (!t) return;
    if (PHONE.matches) sheet(t.r);
    else if (t.r.others) $("usTable").scrollIntoView({ behavior: "smooth", block: "start" });   // (each one is in the table)
    else if (!t.r.symbol) drill(t.r.id, t.r.name);
  });
  canvas.addEventListener("pointermove", (e) => {        // (a mouse's or a pen's: a finger's tap opens the sheet)
    if (e.pointerType === "touch") return;
    if (!S.data) { tip.hidden = true; return; }
    const b = canvas.getBoundingClientRect(), t = hit(e.clientX - b.left, e.clientY - b.top), id = t ? idOf(t.r) : null;
    if (id !== S.hover) { S.hover = id; drawStatic(); if (!S.motion || !raf) blit(); }   // (else the loop's next frame)
    if (!t) { tip.hidden = true; return; }
    const r = t.r;
    prefetch(r);
    tip.innerHTML = tipHtml(r);
    tip.hidden = false; const w = canvas.parentElement.getBoundingClientRect(), tw = tip.offsetWidth, th = tip.offsetHeight;
    const x = e.clientX - w.left, y = e.clientY - w.top;
    tip.style.left = Math.max(4, Math.min(x + 14, w.width - tw - 4)) + "px";
    tip.style.top = Math.max(4, y + 14 + th <= w.height ? y + 14 : y - th - 10) + "px";
  });
  function tipHtml(r) {
    const d = S.data || {};
    return `<b>${esc(r.symbol || r.name)}</b>${r.symbol ? ` <span class="muted">${esc(r.name || "")}</span>` : ` <span class="muted">${r.traded}/${r.members} traded</span>`}` +
      `<div class="row"><span>Net buying pressure (est.)</span><span class="${cls(r.net_usd, 1e3)}">${fmtUsd(r.net_usd)} · φ ${r.phi == null ? "—" : fmtPct(r.phi * 100)}</span></div>` +
      `<div class="row"><span>Flow z</span><span>${fmtZ(r.flow_z)}${r.flow_sigma_method ? ` <span class="muted">(${esc(r.flow_sigma_method)})</span>` : ""}</span></div>` +
      `<div class="row"><span>Dollars traded</span><span>${fmtUsd(r.gross_usd).replace("+", "")}${r.rvol != null ? ` · ${r.rvol.toFixed(2)}× usual` : ""}${r.share != null ? ` · ${(r.share * 100).toFixed(1)}% of the market` : ""}</span></div>` +
      `<div class="row"><span>Return</span><span class="${cls(r.ret_pct, 0.01)}">${fmtPct(r.ret_pct)}${r.ret_ew_pct != null ? ` (equal weight ${fmtPct(r.ret_ew_pct)})` : ""} · ${fmtZ(r.z)}</span></div>` +
      (r.top && r.top.length ? `<div class="row"><span>Top by net</span><span>${r.top.map((x) => `${esc(x.symbol)} ${fmtUsd(x.net_usd)}`).join(", ")}</span></div>` : "") +
      ((r.est_share || 0) > 0 ? `<div class="note muted">${(r.est_share * 100).toFixed(0)}% of its dollars are the live estimate (IEX), replaced by full-market data 16-21 min later.</div>` : "") +
      (r.rel_z != null ? `<div class="row"><span>Against ${esc((d.parent_group || {}).name || "its parent")}</span><span>${fmtZ(r.rel_z)}</span></div>` : "") +
      (d.no_edge && d.no_edge[r.id] ? `<div class="note muted">${esc(d.no_edge[r.id].text)}</div>` : "") +
      (r.others ? `<div class="note muted">The smaller ones summed: the table below lists each.</div>` : "");
  }
  canvas.addEventListener("mouseleave", () => { tip.hidden = true; if (S.hover) { S.hover = null; drawStatic(); blit(); } });
  let rt = null;
  window.addEventListener("resize", () => { if (!S.visible) return; clearTimeout(rt); rt = setTimeout(draw, 120); });

  window.MFUS = {
    show(hash) {
      S.visible = true;
      S.motion = U.store.get("motion", S.motion); markMotion();           // (the map's MOTION button shares it)
      const id = (hash || "").replace(/^#\/us\/?/, "");
      if (id && id !== S.parent && id.startsWith("us:")) {
        const i = S.crumbs.findIndex((c) => c.id === id);
        if (i >= 0) S.crumbs = S.crumbs.slice(0, i + 1); else S.crumbs.push({ id, name: id });
        S.parent = id;
      } else if (!id) { S.crumbs = S.crumbs.slice(0, 1); S.parent = "us:mkt"; }
      refresh();
    },
    hide() { S.visible = false; close(); },
  };
})();
