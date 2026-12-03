// The US stocks view (loaded on its first visit): net buying pressure (est.) by sector, industry and stock.
// A treemap sized by dollars traded and coloured by flow z (how unusual the window's buying or selling pressure is),
// drill-down by click, a table, the window and lane chips. It reads /api/v1/us/snapshot every 30 s (ETag), the
// map's stream and animation paused meanwhile (app.js: MF.map.stop). Figures are estimates, not cash in or out.
(function () {
  "use strict";
  const U = window.MF.util, esc = U.esc, fmtUsd = U.fmtUsd, fmtPct = U.fmtPct, fmtZ = U.fmtZ, cls = U.cls;
  const known = (b) => !!b && (b.adv + b.dec + b.unch) > 0;        // (breadth with no return known: a dash, not 0 / 0)
  const tok = new URLSearchParams(location.search).get("token");
  const q = (o) => Object.entries(o).filter(([, v]) => v != null).map(([k, v]) => `${k}=${encodeURIComponent(v)}`).join("&")
    + (tok ? "&token=" + encodeURIComponent(tok) : "");
  const NEXT = { market: "sector", sector: "industry_group", industry_group: "industry", industry: "sub_industry", sub_industry: "stock" };
  const LEVEL_OF = (id) => id === "us:mkt" ? "market" : id.startsWith("us:sec:") ? "sector" : id.startsWith("us:igp:") ? "industry_group"
    : id.startsWith("us:ind:") ? "industry" : id.startsWith("us:sub:") ? "sub_industry" : "stock";
  const S = { tf: U.store.get("us.tf", "today"), session: U.store.get("us.session", "reg"), lane: U.store.get("us.lane", "live"),
    parent: "us:mkt", crumbs: [{ id: "us:mkt", name: "US market" }], data: null, want: null, rects: [], visible: false,
    sort: "gross" };
  const root = document.getElementById("usView");

  root.innerHTML = `
  <div class="titlebar">
    <div><h1>US STOCKS</h1><div class="subtitle">NET BUYING PRESSURE (EST.) · SECTORS → INDUSTRIES → STOCKS</div></div>
    <div class="us-searchwrap"><input id="usSearch" type="search" placeholder="Search a stock or an industry  ( / )" autocomplete="off" aria-label="Search"><div id="usResults" class="us-results" role="listbox" hidden></div></div>
    <div class="controls">
      <div class="views" role="tablist" aria-label="View"><button data-view="map" role="tab">MONEY FLOW MAP</button><button data-view="us" role="tab" aria-selected="true">US STOCKS</button></div>
      <div class="tfs" id="usTf" role="tablist" aria-label="Window"><button data-v="1h" role="tab">1H</button><button data-v="today" role="tab">TODAY</button><button data-v="1w" role="tab" title="The regular sessions of the last 7 days">1W</button><button data-v="1m" role="tab" title="The regular sessions of the last 30 days">1M</button></div>
      <div class="tfs" id="usSess" role="tablist" aria-label="Session"><button data-v="reg" role="tab" title="Regular session 09:30-16:05 (the closing auction included)">REG</button><button data-v="ext" role="tab" title="Pre-market and post-market">EXT</button><button data-v="all" role="tab" title="04:00-20:00">ALL</button><button data-v="night" role="tab" disabled title="The night session (21:00-04:00): off until the probe has shown this plan's data covers it">NIGHT</button></div>
      <div class="tfs" id="usLane" role="tablist" aria-label="Data"><button data-v="live" role="tab" title="The newest 16-21 minutes estimated from IEX, shaded">LIVE est.</button><button data-v="confirmed" role="tab" title="SIP (every venue) only: 16-21 minutes late">CONFIRMED</button></div>
      <button class="ghost" id="usTheme" title="Light or dark (both views)">THEME</button>
    </div>
  </div>
  <div class="us-fresh" id="usFresh" aria-live="polite"></div>
  <div class="us-crumbs" id="usCrumbs"></div>
  <div class="us-body">
    <div class="us-mapwrap" id="usMapWrap"><canvas id="usMap" aria-label="US stocks treemap: size = dollars traded, colour = flow z"></canvas><div id="usTip" class="tip" hidden></div><div class="us-state" id="usState" hidden></div></div>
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
  // 1W and 1M add whole regular sessions: EXT and ALL are off for them (the request asks session=reg)
  const SPAN = { "1w": true, "1m": true };
  const sessOf = () => (SPAN[S.tf] ? "reg" : S.session);
  document.querySelectorAll("#usSess button").forEach((b) => { b.dataset.title = b.title || ""; });
  function syncSess() {
    document.querySelectorAll("#usSess button").forEach((b) => {
      if (b.dataset.v === "night") { b.disabled = true; return; }          // (the night lane: until the probe's check)
      const off = !!SPAN[S.tf] && b.dataset.v !== "reg";
      b.disabled = off;
      b.title = off ? "1W and 1M read whole regular sessions" : b.dataset.title;
      b.setAttribute("aria-selected", String(b.dataset.v === sessOf()));
    });
  }
  syncSess();
  root.querySelectorAll("[data-view]").forEach((b) => b.addEventListener("click", () => { location.hash = b.dataset.view === "us" ? "#/us" : "#/map"; }));

  // ── data: a Server-Sent Events stream of the snapshot (sent when it changes, at most every 5 s). An open stream
  // counts as a viewer (the service's auto-stop), as the map's WebSocket does; it closes with the view. ─────
  let es = null, statusTimer = null;
  function open() {
    close();
    if (!S.visible) return;
    const level = NEXT[LEVEL_OF(S.parent)] || "stock";
    S.want = { parent: S.parent, level };
    stale(true);                                    // (until this window's data come: never the last one's as its)
    es = new EventSource(`/api/v1/us/sse?${q({ topic: "snapshot", tf: S.tf, level, parent: S.parent, session: sessOf(), lane: S.lane })}`);
    es.addEventListener("snapshot", (ev) => { try { onData(JSON.parse(ev.data)); } catch (e) { console.error(e); } });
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
  function close() { if (es) { es.close(); es = null; } clearTimeout(statusTimer); }
  // a stream the server refused (no reconnecting): why, from the same read over REST
  async function closedStream() {
    try {
      const level = NEXT[LEVEL_OF(S.parent)] || "stock";
      const r = await fetch(`/api/v1/us/snapshot?${q({ tf: S.tf, level, parent: S.parent, session: sessOf(), lane: S.lane, fields: "core" })}`, { cache: "no-store" });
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
    const n = ((ix.capabilities || {}).night) || "unverified", b = document.querySelector('#usSess [data-v="night"]');
    if (b) b.title = n === "verified" ? "The night session (21:00-04:00)" : n === "off" ? "The night session: switched off ([us_market] night = off)"
      : "The night session (21:00-04:00, from 7 Dec): off until the probe has shown this plan's data covers it";
  }).catch(() => {});
  async function checkStatus(lost = false) {
    clearTimeout(statusTimer);
    if (!S.visible || (!lost && S.data && S.data.parent === S.parent)) return;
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
  function onData(d) {
    if (!S.want || d.parent !== S.want.parent) return;      // (a stream of an earlier view, closing)
    if (d.path && d.path.length) S.crumbs = d.path.map((x) => ({ id: x.id, name: x.name, skip: !!x.single }));   // (deep links, Back)
    S.data = d;
    const rows = d.groups || d.stocks || [];
    if (!d.stocks && rows.length === 1 && rows[0].id !== S.parent) {   // a single child: skip the level
      S.crumbs.push({ id: rows[0].id, name: rows[0].name, skip: true }); S.parent = rows[0].id; return open();
    }
    hideState(); stale(false); clearTimeout(statusTimer); conn(true, "US view: live"); render();
  }
  function stale(on) { root.classList.toggle("us-stale", on); }
  function refresh() { S.data = null; syncSess(); open(); }
  function showState(html) { const s = $("usState"); s.innerHTML = html; s.hidden = false; }
  function hideState() { $("usState").hidden = true; }

  // ── drawing ────────────────────────────────────────────────────────────────────────────
  let css = getComputedStyle(document.documentElement), COL = {}, LIGHT = false;
  function readCol() {
    css = getComputedStyle(document.documentElement);
    LIGHT = document.documentElement.dataset.theme === "light";
    COL = { in: css.getPropertyValue("--in").trim() || "#22d38a", out: css.getPropertyValue("--out").trim() || "#ff4d6d",
      neu: css.getPropertyValue("--neu").trim() || "#8b97a8", panel: css.getPropertyValue("--panel").trim() || "#0f141a",
      text: css.getPropertyValue("--text").trim() || "#e8edf3", line: css.getPropertyValue("--line").trim() || "#1f2731" };
  }
  readCol();
  const ink = (a) => (LIGHT ? `rgba(22,32,43,${a})` : `rgba(232,237,243,${a})`);
  window.addEventListener("themechange", () => { readCol(); if (S.data && S.visible) render(); });
  $("usTheme").addEventListener("click", () => { const b = document.getElementById("themeBtn"); if (b) b.click(); });
  const hex = (h) => { h = h.replace("#", ""); return [0, 2, 4].map((i) => parseInt(h.slice(i, i + 2), 16)); };
  const mix = (a, b, t) => { const x = hex(a), y = hex(b); return `rgb(${x.map((v, i) => Math.round(v + (y[i] - v) * t)).join(",")})`; };
  function colour(r) {
    const z = r.flow_z;
    if (z == null) { const p = r.phi || 0; return mix(COL.panel, p >= 0 ? COL.in : COL.out, Math.min(0.35, Math.abs(p) * 6)); }
    if (Math.abs(z) < 0.5) return mix(COL.panel, COL.neu, 0.25);
    return mix(COL.panel, z > 0 ? COL.in : COL.out, Math.min(0.95, 0.3 + (Math.abs(z) - 0.5) / 2.5 * 0.65));
  }
  function squarify(items, x, y, w, h) {                 // Bruls, Huizing, van Wijk: items [{v}] sorted by v desc
    const out = [], total = items.reduce((s, it) => s + it.v, 0);
    if (!total || w <= 0 || h <= 0) return out;
    let rest = items.map((it) => ({ it, a: it.v / total * w * h }));
    while (rest.length) {
      const short = Math.min(w, h); let row = [], best = Infinity;
      for (const r of rest) {
        const t = row.concat(r), s = t.reduce((a, b) => a + b.a, 0), mx = Math.max(...t.map((b) => b.a)), mn = Math.min(...t.map((b) => b.a));
        const worst = Math.max(short * short * mx / (s * s), s * s / (short * short * mn));
        if (worst > best && row.length) break;
        row = t; best = worst;
      }
      const s = row.reduce((a, b) => a + b.a, 0);
      if (w >= h) { const cw = s / h; let cy = y; for (const r of row) { const ch = r.a / cw; out.push({ ...r.it, x, y: cy, w: cw, h: ch }); cy += ch; } x += cw; w -= cw; }
      else { const ch = s / w; let cx = x; for (const r of row) { const cw2 = r.a / ch; out.push({ ...r.it, x: cx, y, w: cw2, h: ch }); cx += cw2; } y += ch; h -= ch; }
      rest = rest.slice(row.length);
    }
    return out;
  }
  function draw() {
    const rows = (S.data && (S.data.groups || S.data.stocks)) || [];
    const rect = canvas.parentElement.getBoundingClientRect(), dpr = Math.min(2, window.devicePixelRatio || 1);
    canvas.width = Math.max(1, rect.width * dpr); canvas.height = Math.max(1, rect.height * dpr);
    canvas.style.width = rect.width + "px"; canvas.style.height = rect.height + "px";
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0); ctx.clearRect(0, 0, rect.width, rect.height);
    const items = rows.filter((r) => r.gross_usd > 0).sort((a, b) => b.gross_usd - a.gross_usd).map((r) => ({ v: r.gross_usd, r }));
    S.rects = layout(items, rect.width, rect.height);
    ctx.font = "12px " + (css.getPropertyValue("--sans") || "sans-serif"); ctx.textBaseline = "top";
    for (const t of S.rects) {
      const r = t.r, fill = colour(r); ctx.fillStyle = fill; ctx.fillRect(t.x + 1, t.y + 1, t.w - 2, t.h - 2);
      const lf = lum(fill), dark = (lf + 0.05) / 0.05 >= 1.05 / (lf + 0.05);   // (black or white, the higher contrast: 4.6:1 at least)
      if ((r.est_share || 0) > 0.5) {                      // mostly estimated: hatched
        ctx.save(); ctx.beginPath(); ctx.rect(t.x + 1, t.y + 1, t.w - 2, t.h - 2); ctx.clip(); ctx.strokeStyle = ink(0.12);
        for (let d = -t.h; d < t.w; d += 7) { ctx.beginPath(); ctx.moveTo(t.x + d, t.y + t.h); ctx.lineTo(t.x + d + t.h, t.y); ctx.stroke(); } ctx.restore();
      }
      if (t.w >= 60 && t.h >= 28) {  // (labels; the rotation arrows are drawn over the boxes below)
        ctx.fillStyle = dark ? "#000" : "#fff"; const name = (r.symbol || r.name || "").slice(0, Math.max(3, Math.floor(t.w / 7)));
        ctx.fillText(((r.est_share || 0) > 0.1 ? "≈ " : "") + name, t.x + 5, t.y + 4);
        if (t.h >= 44) { ctx.fillText(`${fmtUsd(r.net_usd)} · ${r.flow_z == null ? "—" : fmtZ(r.flow_z)}`, t.x + 5, t.y + 20); }
      }
    }
    drawEdges();
    const sel = S.rects.find((t) => t.r.id === S.selId);
    if (sel) { ctx.save(); ctx.strokeStyle = COL.text; ctx.lineWidth = 2.5; ctx.strokeRect(sel.x + 2, sel.y + 2, sel.w - 4, sel.h - 4); ctx.restore(); }
  }
  // The layout stays while the same groups are shown at about the same shares: the tiles keep their places (only
  // their colours move); laid out again on a drill, a resize, a new group or one whose share moved by over 10% (the
  // same tiles then in the order they had: each keeps its place in the run, only the sizes move).
  let lay = null;
  function layout(items, w, h) {
    const tot = items.reduce((s, it) => s + it.v, 0) || 1;
    const key = `${S.parent}|${S.tf}|${sessOf()}|${Math.round(w)}x${Math.round(h)}`;
    const ids = items.map((it) => it.r.id).sort().join(",");
    const keep = lay && lay.key === key && lay.ids === ids &&
      items.every((it) => { const s0 = lay.share[it.r.id]; return s0 != null && Math.abs(it.v / tot - s0) <= 0.1 * s0; });
    if (keep) {
      const byId = Object.fromEntries(items.map((it) => [it.r.id, it.r]));
      return lay.rects.map((t) => ({ ...t, r: byId[t.r.id] }));
    }
    if (lay && lay.key === key && lay.ids === ids) {
      const at = Object.fromEntries(items.map((it) => [it.r.id, it]));
      items = lay.order.map((id) => at[id]);
    }
    const rects = squarify(items, 0, 0, w, h);
    lay = { key, ids, order: items.map((it) => it.r.id), share: Object.fromEntries(items.map((it) => [it.r.id, it.v / tot])), rects };
    return rects;
  }
  const lum = (c) => {                                     // a fill's relative luminance (rgb(...) or #hex)
    const m = c.match(/\d+/g), v = c.startsWith("#") ? hex(c) : (m || [0, 0, 0]).slice(0, 3).map(Number);
    const ch = v.map((x) => { x /= 255; return x <= 0.03928 ? x / 12.92 : Math.pow((x + 0.055) / 1.055, 2.4); });
    return 0.2126 * ch[0] + 0.7152 * ch[1] + 0.0722 * ch[2];
  };
  function drawEdges() {                                   // rotation: solid = net buying pressure agrees
    const E = (S.data && S.data.edges) || [], at = {};
    for (const t of S.rects) at[t.r.id] = [t.x + t.w / 2, t.y + t.h / 2];
    for (const e of E) {
      const a = at[e.from], b = at[e.to];
      if (!a || !b) continue;
      const x1 = a[0] + (b[0] - a[0]) * 0.18, y1 = a[1] + (b[1] - a[1]) * 0.18;
      const x2 = a[0] + (b[0] - a[0]) * 0.82, y2 = a[1] + (b[1] - a[1]) * 0.82, ang = Math.atan2(y2 - y1, x2 - x1);
      ctx.save(); ctx.strokeStyle = ctx.fillStyle = ink(0.9); ctx.lineWidth = 1.5 + 3 * (e.share || 0);
      if (!e.flow_confirmed) ctx.setLineDash([7, 5]);
      ctx.beginPath(); ctx.moveTo(x1, y1); ctx.lineTo(x2, y2); ctx.stroke(); ctx.setLineDash([]);
      ctx.beginPath(); ctx.moveTo(x2, y2); ctx.lineTo(x2 - 11 * Math.cos(ang - 0.45), y2 - 11 * Math.sin(ang - 0.45));
      ctx.lineTo(x2 - 11 * Math.cos(ang + 0.45), y2 - 11 * Math.sin(ang + 0.45)); ctx.closePath(); ctx.fill(); ctx.restore();
    }
  }
  function render() {
    const d = S.data, rows = d.groups || d.stocks || [], m = d.market || {}, f = d.freshness || {};
    const et = (iso) => new Date(iso).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", timeZone: "America/New_York" }) + " ET";
    const conf = f.confirmed_through ? et(f.confirmed_through) : null;     // (New York time, as the window's label)
    const live = f.live_through ? et(f.live_through) : null;
    const wu = d.warmup || {}, nextOpen = d.window.pinned && d.window.next_regular_open ? new Date(d.window.next_regular_open) : null;
    const parts = [esc(d.window.label)];
    if (nextOpen) parts.push(`next session ${nextOpen.toLocaleString([], { weekday: "short", hour: "2-digit", minute: "2-digit" })} your time`);
    const ap = !!d.window.auction_pending;                // (the closing auction's bucket: not estimated, SIP has it ~16:21)
    if (live && d.lane === "live" && !d.window.pinned) parts.push(`≈ LIVE est. to ${ap ? et(d.window.end) : live}`);
    if (ap) parts.push(`<b>closing auction pending</b> (its dollars come with SIP's, about 16:21 ET)`);
    if (conf && !d.window.pinned) parts.push(`✓ SIP to ${conf}`);
    if (f.nowcast_median_err_pct != null) parts.push(`estimate's median error ${f.nowcast_median_err_pct.toFixed(1)}%`);
    const h = wu.history || {};
    if (h.of && h.done < h.of) parts.push(`history ${h.done}/${h.of} sessions (rvol from ${wu.rvol_at}, z from ${wu.z_at})`);
    parts.push(`${m.members || 0} stocks`);
    $("usFresh").innerHTML = parts.join(" · ");
    $("usCrumbs").innerHTML = S.crumbs.map((c, i) => i === S.crumbs.length - 1 ? `<b>${esc(c.name)}</b>` : `<a href="#" data-i="${i}">${esc(c.name)}</a>`).join(" › ");
    const pg = d.parent_group || m, sub = d.parent !== "us:mkt";        // the group drilled into, the market beside it
    $("usMarket").innerHTML = `<h3>${esc(S.crumbs[S.crumbs.length - 1].name)}</h3>` +
      `<div class="row"><span>Dollars traded</span><span>${fmtUsd(pg.gross_usd).replace("+", "")}${pg.rvol != null ? ` · ${pg.rvol.toFixed(2)}× usual` : ""}</span></div>` +
      (sub && pg.share != null ? `<div class="row"><span>Share of the market's dollars</span><span>${(pg.share * 100).toFixed(1)}%</span></div>` : "") +
      `<div class="row"><span>Net buying pressure (est.)</span><span class="${cls(pg.net_usd)}">${fmtUsd(pg.net_usd)}${pg.flow_z != null ? ` (${fmtZ(pg.flow_z)})` : ""}</span></div>` +
      `<div class="row"><span>Return</span><span class="${cls(pg.ret_pct)}">${fmtPct(pg.ret_pct)}${pg.z != null ? ` (${fmtZ(pg.z)})` : ""}</span></div>` +
      (pg.breadth ? `<div class="row"><span>Advancers / decliners</span><span>${known(pg.breadth) ? `${pg.breadth.adv} / ${pg.breadth.dec}` : "—"}${pg.breadth.up_volume_pct != null ? ` · ${pg.breadth.up_volume_pct.toFixed(0)}% up-volume` : ""}</span></div>` : "") +
      (pg.breadth_daily ? `<div class="row"><span>52-week highs / lows</span><span>${pg.breadth_daily.new_highs} / ${pg.breadth_daily.new_lows}</span></div>` +
        `<div class="row"><span>Above 50- / 200-day average</span><span>${pg.breadth_daily.above_50dma_pct == null ? "—" : pg.breadth_daily.above_50dma_pct.toFixed(0) + "%"} / ${pg.breadth_daily.above_200dma_pct == null ? "—" : pg.breadth_daily.above_200dma_pct.toFixed(0) + "%"}</span></div>` : "") +
      (sub ? `<div class="row muted"><span>US market</span><span>${fmtUsd(m.gross_usd).replace("+", "")} · net ${fmtUsd(m.net_usd)} · ${fmtPct(m.ret_pct)}</span></div>` : "") +
      taxHtml(d) + edgesHtml(d, rows) +
      `<div class="note muted">Size: dollars traded. Colour: flow z, how unusual the window's net buying pressure is (green in, red out; grey within ±0.5σ). ≈ estimated; hatched: mostly estimated.</div>`;
    const stock = !!d.stocks;
    const head = stock ? ["Stock", "Net $ (est.)", "Dollars", "φ", "Return", "z", "rvol"] : ["Group", "Net $ (est.)", "Flow z", "Dollars", "rvol", "Δ share", "Return", "z", "A / D", "Top (share of net)"];
    const keyOf = { "Net $ (est.)": "net", "Flow z": "flow_z", "Dollars": "gross", "rvol": "rvol", "z": "z" };
    const sorted = rows.slice().sort((a, b) => S.sort === "net" ? Math.abs(b.net_usd || 0) - Math.abs(a.net_usd || 0)
      : S.sort === "flow_z" ? Math.abs(b.flow_z || 0) - Math.abs(a.flow_z || 0) : S.sort === "rvol" ? (b.rvol || 0) - (a.rvol || 0)
        : S.sort === "z" ? Math.abs(b.z || 0) - Math.abs(a.z || 0) : (b.gross_usd || 0) - (a.gross_usd || 0));
    $("usTable").innerHTML = `<thead><tr>${head.map((h) => `<th${keyOf[h] ? ` data-sort="${keyOf[h]}" class="sortable"` : ""}>${esc(h)}</th>`).join("")}</tr></thead><tbody>` +
      sorted.map((r) => stock
        ? `<tr data-sym="${esc(r.symbol)}" class="tap"><td>${(r.est_share || 0) > 0.1 ? "≈ " : ""}${esc(r.symbol)}${r.approx ? ` <span class="muted" title="${esc(placedBy(r))}">approx.</span>` : ""} <span class="muted">${esc((r.name || "").slice(0, 28))}</span></td><td class="${cls(r.net_usd)}">${fmtUsd(r.net_usd)}</td><td>${fmtUsd(r.gross_usd).replace("+", "")}</td>` +
          `<td>${r.phi == null ? "—" : r.phi.toFixed(3)}</td><td class="${cls(r.ret_pct)}">${fmtPct(r.ret_pct)}</td><td>${fmtZ(r.z)}</td><td>${r.rvol == null ? "—" : r.rvol.toFixed(2) + "×"}</td></tr>`
        : `<tr data-id="${esc(r.id)}" class="drill"><td>${(r.est_share || 0) > 0.1 ? "≈ " : ""}${esc(r.name)}${r.thin ? ' <span class="muted">thin</span>' : ""}${r.dominance && r.dominance.dominated ? ` <span class="muted">◐ ${esc((r.top[0] || {}).symbol || "")}</span>` : ""}</td>` +
          `<td class="${cls(r.net_usd)}">${fmtUsd(r.net_usd)}</td><td class="${cls(r.flow_z)}">${fmtZ(r.flow_z)}</td><td>${fmtUsd(r.gross_usd).replace("+", "")}</td>` +
          `<td>${r.rvol == null ? "—" : r.rvol.toFixed(2) + "×"}</td><td>${r.delta_share == null ? "—" : fmtPct(r.delta_share * 100, 1)}</td>` +
          `<td class="${cls(r.ret_pct)}">${fmtPct(r.ret_pct)}</td><td>${fmtZ(r.z)}</td><td>${known(r.breadth) ? `${r.breadth.adv} / ${r.breadth.dec}` : "—"}</td>` +
          `<td>${(r.top || []).slice(0, 2).map((t) => `${esc(t.symbol)}${t.share_of_net != null ? ` ${(t.share_of_net * 100).toFixed(0)}%` : ""}`).join(", ")}</td></tr>`).join("") + "</tbody>";
    const ea = d.etf_activity;
    $("usEtf").hidden = !(ea && ea.rows && ea.rows.length);
    if (ea && ea.rows) {
      $("usEtf").innerHTML = `<h3>${esc(ea.title)}</h3><table class="us-table"><thead><tr><th>Fund</th><th>Net $ (est.)</th><th>Flow z</th><th>Dollars</th><th>rvol</th><th>Return</th></tr></thead><tbody>` +
        ea.rows.slice().sort((a, b) => (b.gross_usd || 0) - (a.gross_usd || 0)).map((r) =>
          `<tr><td>${esc(r.symbol)} <span class="muted">${esc(r.name)}</span></td><td class="${cls(r.net_usd)}">${fmtUsd(r.net_usd)}</td><td class="${cls(r.flow_z)}">${fmtZ(r.flow_z)}</td>` +
          `<td>${fmtUsd(r.gross_usd).replace("+", "")}</td><td>${r.rvol == null ? "—" : r.rvol.toFixed(2) + "×"}</td><td class="${cls(r.ret_pct)}">${fmtPct(r.ret_pct)}</td></tr>`).join("") +
        `</tbody></table><div class="note muted">A fund's trading, not its creations and redemptions; never added into the stock groups.</div>`;
    }
    $("usNotices").innerHTML = (d.notices || []).map(esc).join(" · ");
    draw();
    spark();
    if (S.focus) { const tr = document.querySelector(`#usTable tr[data-sym="${CSS.escape(S.focus)}"]`); if (tr) { tr.classList.add("focus"); tr.scrollIntoView({ block: "nearest" }); } S.focus = null; }
  }

  let sparkAt = {};
  async function spark() {
    const box = $("usSpark"), d = S.data;
    if (!d || d.tf !== "today" || d.session !== "reg" || d.stocks) { box.innerHTML = ""; return; }
    const id = d.parent, now = Date.now(), key = `${id}|${S.lane}|${LIGHT ? "light" : "dark"}`;
    if (sparkAt.key === key && sparkAt.gen === d.gen) return;
    if (sparkAt.key === key && now - sparkAt.t < 60000 && sparkAt.html) { box.innerHTML = sparkAt.html; return; }
    try {
      const h = await (await fetch(`/api/v1/us/history/${encodeURIComponent(id)}?${q({ res: "5m", lane: S.lane })}`, { cache: "no-store" })).json();
      const P = h.points || [];
      if (P.length < 2) { box.innerHTML = ""; return; }
      const W = 276, H = 78, vals = P.flatMap((p) => [p[1], p[5], p[6]]).filter((v) => v != null);
      const lo = Math.min(...vals), hi = Math.max(...vals), span = (hi - lo) || 1, n = 79;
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
      sparkAt = { id, key, gen: d.gen, t: now, html };
      if (S.data && S.data.parent === id) box.innerHTML = html;
    } catch { box.innerHTML = ""; }
  }
  const PLACED = { ssga: "Sector from its SPDR sector fund's holdings, its group by Finnhub's industry (no GICS without a contact)",
                   finnhub_sector: "Sector and group by Finnhub's industry (no GICS without a contact)" };
  const placedBy = (r) => PLACED[r.class_source] || "Placed by Finnhub (peers or its industry), not by an S&P list";
  function taxHtml(d) {                                   // how much of the dollars is placed approximately
    const t = d.taxonomy || {}, bits = [];
    const prompt = (t.prompt || t.review) ? `<div class="note us-prompt">${esc(t.prompt || t.review)}</div>` : "";
    if (t.id === "sectors-approx" && t.approx_share) {     // (no contact: the S&P 500 by the SPDR funds, the rest by Finnhub)
      const f = t.ssga_share || 0;
      bits.push(`sectors approximate: ${(f * 100).toFixed(1)}% of the dollars placed by the SPDR sector funds' holdings, ` +
        `${(Math.max(0, t.approx_share - f) * 100).toFixed(1)}% by Finnhub's industry`);
    } else if (t.approx_share) bits.push(`${(t.approx_share * 100).toFixed(1)}% of the dollars in stocks placed approximately (Finnhub)`);
    if (t.unclassified_share) bits.push(`${(t.unclassified_share * 100).toFixed(1)}% Unclassified`);
    return prompt + (bits.length ? `<div class="note muted">${esc(bits.join(" · "))}</div>` : "");
  }
  function edgesHtml(d, rows) {
    const E = d.edges || [];
    if (d.stocks) return "";
    const nm = {}; for (const r of rows) nm[r.id] = r.name;
    const basis = d.edges_basis === "flow" ? "by flow z" : d.edges_basis === "absolute" ? "by z" : "relative to " + esc((d.parent_group || {}).name || "the market");
    if (!E.length) return `<div class="note muted">No rotation arrows (${basis}): hover a box for why.</div>`;
    return `<h3 style="margin-top:12px">Rotation (${basis})</h3>` + E.map((e) =>
      `<div class="row"><span>${esc(nm[e.from] || e.from)} → ${esc(nm[e.to] || e.to)}</span><span>${e.weight.toFixed(2)}${e.flow_confirmed ? " · flow-confirmed" : " · price only"}</span></div>`).join("") +
      `<div class="note muted">Inferred, never observed: solid when net buying pressure agrees (the source sold, the destination bought), dashed when only prices say so.</div>`;
  }

  // ── interaction ────────────────────────────────────────────────────────────────────────
  function drill(id, name) {
    if (LEVEL_OF(id) === "stock") return;
    S.crumbs.push({ id, name }); S.parent = id; writeHash(); refresh();
  }
  function up(i) {                                         // a crumb's level: through its single-child chain
    while (S.crumbs[i + 1] && S.crumbs[i + 1].skip) i++;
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
    const th = e.target.closest("th[data-sort]"); if (th) { S.sort = th.dataset.sort; return render(); }
    const tr = e.target.closest("tr[data-id]");
    if (tr) { const r = (S.data.groups || []).find((g) => g.id === tr.dataset.id); if (r) { if (PHONE.matches) sheet(r); else drill(r.id, r.name); } return; }
    const ts = e.target.closest("tr[data-sym]");
    if (ts && PHONE.matches) { const r = (S.data.stocks || []).find((x) => x.symbol === ts.dataset.sym); if (r) sheet(r); }
  });
  function sheet(r) {                                      // phones: a row's figures in a sheet from the bottom
    $("usSheetBody").innerHTML = tipHtml(r);
    const drillBtn = $("usSheetDrill"); drillBtn.hidden = !!r.symbol;
    drillBtn.onclick = () => { $("usSheet").hidden = true; drill(r.id, r.name); };
    $("usSheet").hidden = false;
  }
  $("usSheetClose").addEventListener("click", () => { $("usSheet").hidden = true; });
  // keys: "/" search, Escape up, arrows move between the boxes, Enter opens one
  document.addEventListener("keydown", (e) => {
    if (!S.visible || e.ctrlKey || e.metaKey || e.altKey) return;
    const typing = e.target && (e.target.tagName === "INPUT" || e.target.tagName === "TEXTAREA");
    if (e.key === "/" && !typing) { e.preventDefault(); $("usSearch").focus(); return; }
    if (typing) return;
    if (e.key === "Escape") { if (!$("usSheet").hidden) { $("usSheet").hidden = true; return; } if (S.crumbs.length > 1) back(); return; }
    if ((e.key === "ArrowRight" || e.key === "ArrowLeft") && S.rects.length) {     // (the selection is a group's id)
      e.preventDefault(); const at = S.rects.findIndex((t) => t.r.id === S.selId);
      const n = ((at < 0 ? -1 : at) + (e.key === "ArrowRight" ? 1 : -1) + S.rects.length) % S.rects.length;
      S.selId = S.rects[n].r.id; draw(); return;
    }
    const st = S.rects.find((t) => t.r.id === S.selId);
    if (e.key === "Enter" && st && !st.r.symbol) { S.selId = null; drill(st.r.id, st.r.name); }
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
  const prefetched = new Set();                            // hovering a box warms its next level (the server's cache)
  function prefetch(r) {
    if (!r || r.symbol || !S.data) return;
    const k = `${S.data.gen}|${r.id}|${S.tf}|${S.lane}`;
    if (prefetched.has(k)) return;
    if (prefetched.size > 500) prefetched.clear();           // (a tab left open for days: bounded)
    prefetched.add(k);
    fetch(`/api/v1/us/snapshot?${q({ tf: S.tf, level: NEXT[LEVEL_OF(r.id)] || "stock", parent: r.id, session: sessOf(), lane: S.lane, fields: "core" })}`).catch(() => {});
  }
  const hit = (x, y) => S.rects.find((t) => x >= t.x && x < t.x + t.w && y >= t.y && y < t.y + t.h);
  canvas.addEventListener("click", (e) => {
    const b = canvas.getBoundingClientRect(), t = hit(e.clientX - b.left, e.clientY - b.top);
    if (!t) return;
    if (PHONE.matches) sheet(t.r); else if (!t.r.symbol) drill(t.r.id, t.r.name);
  });
  canvas.addEventListener("mousemove", (e) => {
    const b = canvas.getBoundingClientRect(), t = hit(e.clientX - b.left, e.clientY - b.top);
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
    return `<b>${esc(r.symbol || r.name)}</b>${r.symbol ? ` <span class="muted">${esc(r.name || "")}</span>` : ` <span class="muted">${r.traded}/${r.members} traded</span>`}` +
      `<div class="row"><span>Net buying pressure (est.)</span><span class="${cls(r.net_usd)}">${fmtUsd(r.net_usd)} · φ ${r.phi == null ? "—" : r.phi.toFixed(3)}</span></div>` +
      `<div class="row"><span>Flow z</span><span>${fmtZ(r.flow_z)}${r.flow_sigma_method ? ` <span class="muted">(${esc(r.flow_sigma_method)})</span>` : ""}</span></div>` +
      `<div class="row"><span>Dollars traded</span><span>${fmtUsd(r.gross_usd).replace("+", "")}${r.rvol != null ? ` · ${r.rvol.toFixed(2)}× usual` : ""}${r.share != null ? ` · ${(r.share * 100).toFixed(1)}% of the market` : ""}</span></div>` +
      `<div class="row"><span>Return</span><span class="${cls(r.ret_pct)}">${fmtPct(r.ret_pct)}${r.ret_ew_pct != null ? ` (equal weight ${fmtPct(r.ret_ew_pct)})` : ""} · ${fmtZ(r.z)}</span></div>` +
      (r.top && r.top.length ? `<div class="row"><span>Top by net</span><span>${r.top.map((x) => `${esc(x.symbol)} ${fmtUsd(x.net_usd)}`).join(", ")}</span></div>` : "") +
      ((r.est_share || 0) > 0 ? `<div class="note muted">${(r.est_share * 100).toFixed(0)}% of its dollars are the live estimate (IEX), replaced by full-market data 16-21 min later.</div>` : "") +
      (r.rel_z != null ? `<div class="row"><span>Against ${esc((S.data.parent_group || {}).name || "its parent")}</span><span>${fmtZ(r.rel_z)}</span></div>` : "") +
      (S.data.no_edge && S.data.no_edge[r.id] ? `<div class="note muted">${esc(S.data.no_edge[r.id].text)}</div>` : "");
  }
  canvas.addEventListener("mouseleave", () => { tip.hidden = true; });
  let rt = null;
  window.addEventListener("resize", () => { if (!S.visible) return; clearTimeout(rt); rt = setTimeout(draw, 120); });

  window.MFUS = {
    show(hash) {
      S.visible = true;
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
