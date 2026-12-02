// The US stocks view (loaded on its first visit): net buying pressure (est.) by sector, industry and stock.
// A treemap sized by dollars traded and coloured by flow z (how unusual the window's buying or selling pressure is),
// drill-down by click, a table, the window and lane chips. It reads /api/v1/us/snapshot every 30 s (ETag), the
// map's stream and animation paused meanwhile (app.js: MF.map.stop). Figures are estimates, not cash in or out.
(function () {
  "use strict";
  const U = window.MF.util, esc = U.esc, fmtUsd = U.fmtUsd, fmtPct = U.fmtPct, fmtZ = U.fmtZ, cls = U.cls;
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
    <div class="controls">
      <div class="views" role="tablist" aria-label="View"><button data-view="map" role="tab">MONEY FLOW MAP</button><button data-view="us" role="tab" aria-selected="true">US STOCKS</button></div>
      <div class="tfs" id="usTf" role="tablist" aria-label="Window"><button data-v="1h" role="tab">1H</button><button data-v="today" role="tab">TODAY</button><button data-v="1w" role="tab" title="The regular sessions of the last 7 days">1W</button><button data-v="1m" role="tab" title="The regular sessions of the last 30 days">1M</button></div>
      <div class="tfs" id="usSess" role="tablist" aria-label="Session"><button data-v="reg" role="tab" title="Regular session 09:30-16:05 (the closing auction included)">REG</button><button data-v="ext" role="tab" title="Pre-market and post-market">EXT</button><button data-v="all" role="tab" title="04:00-20:00">ALL</button></div>
      <div class="tfs" id="usLane" role="tablist" aria-label="Data"><button data-v="live" role="tab" title="The newest 16-21 minutes estimated from IEX, shaded">LIVE est.</button><button data-v="confirmed" role="tab" title="SIP (every venue) only: 16-21 minutes late">CONFIRMED</button></div>
    </div>
  </div>
  <div class="us-fresh" id="usFresh" aria-live="polite"></div>
  <div class="us-crumbs" id="usCrumbs"></div>
  <div class="us-body">
    <div class="us-mapwrap" id="usMapWrap"><canvas id="usMap" aria-label="US stocks treemap: size = dollars traded, colour = flow z"></canvas><div id="usTip" class="tip" hidden></div><div class="us-state" id="usState" hidden></div></div>
    <div class="us-side panel" id="usMarket"></div>
  </div>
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
    es = new EventSource(`/api/v1/us/sse?${q({ topic: "snapshot", tf: S.tf, level, parent: S.parent, session: sessOf(), lane: S.lane })}`);
    es.addEventListener("snapshot", (ev) => { try { onData(JSON.parse(ev.data)); } catch (e) { console.error(e); } });
    es.onerror = () => { if (!S.data) checkStatus(); };
    checkStatus();
  }
  function close() { if (es) { es.close(); es = null; } clearTimeout(statusTimer); }
  async function checkStatus() {
    clearTimeout(statusTimer);
    if (!S.visible || (S.data && S.data.parent === S.parent)) return;
    try {
      const r = await fetch(`/api/v1/us/status?${q({})}`, { cache: "no-store" });
      if (r.status === 401) return showState("This server needs a token: open it as …/?token=YOUR_TOKEN");
      const st = await r.json();
      if (st.state === "failed") showState(`US view: ${esc(st.detail)}`);
      else if (st.state !== "ready") showState(`US view warming up: ${esc(st.detail)}${st.requests ? ` · ${st.requests} requests so far` : ""}`);
    } catch { showState("The service is not answering (it may have stopped)."); }
    statusTimer = setTimeout(checkStatus, 4000);
  }
  function onData(d) {
    if (!S.want || d.parent !== S.want.parent) return;      // (a stream of an earlier view, closing)
    if (d.path && d.path.length) S.crumbs = d.path.map((x) => ({ id: x.id, name: x.name }));   // (deep links, Back)
    S.data = d;
    const rows = d.groups || d.stocks || [];
    if (!d.stocks && rows.length === 1 && rows[0].id !== S.parent) {   // a single child: skip the level
      S.crumbs.push({ id: rows[0].id, name: rows[0].name }); S.parent = rows[0].id; return open();
    }
    hideState(); clearTimeout(statusTimer); render();
  }
  function refresh() { S.data = null; syncSess(); open(); }
  function showState(html) { const s = $("usState"); s.innerHTML = html; s.hidden = false; }
  function hideState() { $("usState").hidden = true; }

  // ── drawing ────────────────────────────────────────────────────────────────────────────
  const css = getComputedStyle(document.documentElement);
  const COL = { in: css.getPropertyValue("--in").trim() || "#22d38a", out: css.getPropertyValue("--out").trim() || "#ff4d6d",
    neu: css.getPropertyValue("--neu").trim() || "#8b97a8", panel: css.getPropertyValue("--panel").trim() || "#0f141a",
    text: css.getPropertyValue("--text").trim() || "#e8edf3", line: css.getPropertyValue("--line").trim() || "#1f2731" };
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
    S.rects = squarify(items, 0, 0, rect.width, rect.height);
    ctx.font = "12px " + (css.getPropertyValue("--sans") || "sans-serif"); ctx.textBaseline = "top";
    for (const t of S.rects) {
      const r = t.r; ctx.fillStyle = colour(r); ctx.fillRect(t.x + 1, t.y + 1, t.w - 2, t.h - 2);
      if ((r.est_share || 0) > 0.5) {                      // mostly estimated: hatched
        ctx.save(); ctx.beginPath(); ctx.rect(t.x + 1, t.y + 1, t.w - 2, t.h - 2); ctx.clip(); ctx.strokeStyle = "rgba(255,255,255,.12)";
        for (let d = -t.h; d < t.w; d += 7) { ctx.beginPath(); ctx.moveTo(t.x + d, t.y + t.h); ctx.lineTo(t.x + d + t.h, t.y); ctx.stroke(); } ctx.restore();
      }
      if (t.w >= 60 && t.h >= 28) {  // (labels; the rotation arrows are drawn over the boxes below)
        ctx.fillStyle = COL.text; const name = (r.symbol || r.name || "").slice(0, Math.max(3, Math.floor(t.w / 7)));
        ctx.fillText(((r.est_share || 0) > 0.1 ? "≈ " : "") + name, t.x + 5, t.y + 4);
        if (t.h >= 44) { ctx.fillStyle = "rgba(232,237,243,.75)"; ctx.fillText(`${fmtUsd(r.net_usd)} · ${r.flow_z == null ? "—" : fmtZ(r.flow_z)}`, t.x + 5, t.y + 20); }
      }
    }
    drawEdges();
  }
  function drawEdges() {                                   // rotation: solid = net buying pressure agrees
    const E = (S.data && S.data.edges) || [], at = {};
    for (const t of S.rects) at[t.r.id] = [t.x + t.w / 2, t.y + t.h / 2];
    for (const e of E) {
      const a = at[e.from], b = at[e.to];
      if (!a || !b) continue;
      const x1 = a[0] + (b[0] - a[0]) * 0.18, y1 = a[1] + (b[1] - a[1]) * 0.18;
      const x2 = a[0] + (b[0] - a[0]) * 0.82, y2 = a[1] + (b[1] - a[1]) * 0.82, ang = Math.atan2(y2 - y1, x2 - x1);
      ctx.save(); ctx.strokeStyle = ctx.fillStyle = "rgba(232,237,243,.9)"; ctx.lineWidth = 1.5 + 3 * (e.share || 0);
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
    if (live && d.lane === "live" && !d.window.pinned) parts.push(`≈ LIVE est. to ${live}`);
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
      (pg.breadth ? `<div class="row"><span>Advancers / decliners</span><span>${pg.breadth.adv} / ${pg.breadth.dec}${pg.breadth.up_volume_pct != null ? ` · ${pg.breadth.up_volume_pct.toFixed(0)}% up-volume` : ""}</span></div>` : "") +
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
        ? `<tr><td>${esc(r.symbol)}${r.approx ? ' <span class="muted" title="Placed by Finnhub (peers or its industry), not by an S&amp;P list">approx.</span>' : ""} <span class="muted">${esc((r.name || "").slice(0, 28))}</span></td><td class="${cls(r.net_usd)}">${fmtUsd(r.net_usd)}</td><td>${fmtUsd(r.gross_usd).replace("+", "")}</td>` +
          `<td>${r.phi == null ? "—" : r.phi.toFixed(3)}</td><td class="${cls(r.ret_pct)}">${fmtPct(r.ret_pct)}</td><td>${fmtZ(r.z)}</td><td>${r.rvol == null ? "—" : r.rvol.toFixed(2) + "×"}</td></tr>`
        : `<tr data-id="${esc(r.id)}" class="drill"><td>${(r.est_share || 0) > 0.1 ? "≈ " : ""}${esc(r.name)}${r.thin ? ' <span class="muted">thin</span>' : ""}${r.dominance && r.dominance.dominated ? ` <span class="muted">◐ ${esc((r.top[0] || {}).symbol || "")}</span>` : ""}</td>` +
          `<td class="${cls(r.net_usd)}">${fmtUsd(r.net_usd)}</td><td class="${cls(r.flow_z)}">${fmtZ(r.flow_z)}</td><td>${fmtUsd(r.gross_usd).replace("+", "")}</td>` +
          `<td>${r.rvol == null ? "—" : r.rvol.toFixed(2) + "×"}</td><td>${r.delta_share == null ? "—" : fmtPct(r.delta_share * 100, 1)}</td>` +
          `<td class="${cls(r.ret_pct)}">${fmtPct(r.ret_pct)}</td><td>${fmtZ(r.z)}</td><td>${r.breadth ? `${r.breadth.adv} / ${r.breadth.dec}` : "—"}</td>` +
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
  }

  function taxHtml(d) {                                   // how much of the dollars is placed approximately
    const t = d.taxonomy || {}, bits = [];
    if (t.approx_share) bits.push(`${(t.approx_share * 100).toFixed(1)}% of the dollars in stocks placed approximately (Finnhub)`);
    if (t.unclassified_share) bits.push(`${(t.unclassified_share * 100).toFixed(1)}% Unclassified`);
    return bits.length ? `<div class="note muted">${esc(bits.join(" · "))}</div>` : "";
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
  function up(i) { S.crumbs = S.crumbs.slice(0, i + 1); S.parent = S.crumbs[i].id; writeHash(); refresh(); }
  function writeHash() { const h = `#/us/${S.parent}`; if (location.hash !== h) history.pushState(null, "", h); }
  $("usCrumbs").addEventListener("click", (e) => { const a = e.target.closest("a[data-i]"); if (!a) return; e.preventDefault(); up(+a.dataset.i); });
  $("usTable").addEventListener("click", (e) => {
    const th = e.target.closest("th[data-sort]"); if (th) { S.sort = th.dataset.sort; return render(); }
    const tr = e.target.closest("tr[data-id]"); if (tr) { const r = (S.data.groups || []).find((g) => g.id === tr.dataset.id); if (r) drill(r.id, r.name); }
  });
  const hit = (x, y) => S.rects.find((t) => x >= t.x && x < t.x + t.w && y >= t.y && y < t.y + t.h);
  canvas.addEventListener("click", (e) => { const b = canvas.getBoundingClientRect(), t = hit(e.clientX - b.left, e.clientY - b.top); if (t && !t.r.symbol) drill(t.r.id, t.r.name); });
  canvas.addEventListener("mousemove", (e) => {
    const b = canvas.getBoundingClientRect(), t = hit(e.clientX - b.left, e.clientY - b.top);
    if (!t) { tip.hidden = true; return; }
    const r = t.r;
    tip.innerHTML = `<b>${esc(r.symbol || r.name)}</b>${r.symbol ? ` <span class="muted">${esc(r.name || "")}</span>` : ` <span class="muted">${r.traded}/${r.members} traded</span>`}` +
      `<div class="row"><span>Net buying pressure (est.)</span><span class="${cls(r.net_usd)}">${fmtUsd(r.net_usd)} · φ ${r.phi == null ? "—" : r.phi.toFixed(3)}</span></div>` +
      `<div class="row"><span>Flow z</span><span>${fmtZ(r.flow_z)}${r.flow_sigma_method ? ` <span class="muted">(${esc(r.flow_sigma_method)})</span>` : ""}</span></div>` +
      `<div class="row"><span>Dollars traded</span><span>${fmtUsd(r.gross_usd).replace("+", "")}${r.rvol != null ? ` · ${r.rvol.toFixed(2)}× usual` : ""}${r.share != null ? ` · ${(r.share * 100).toFixed(1)}% of the market` : ""}</span></div>` +
      `<div class="row"><span>Return</span><span class="${cls(r.ret_pct)}">${fmtPct(r.ret_pct)}${r.ret_ew_pct != null ? ` (equal weight ${fmtPct(r.ret_ew_pct)})` : ""} · ${fmtZ(r.z)}</span></div>` +
      (r.top && r.top.length ? `<div class="row"><span>Top by net</span><span>${r.top.map((x) => `${esc(x.symbol)} ${fmtUsd(x.net_usd)}`).join(", ")}</span></div>` : "") +
      ((r.est_share || 0) > 0 ? `<div class="note muted">${(r.est_share * 100).toFixed(0)}% of its dollars are the live estimate (IEX), replaced by full-market data 16-21 min later.</div>` : "") +
      (r.rel_z != null ? `<div class="row"><span>Against ${esc((S.data.parent_group || {}).name || "its parent")}</span><span>${fmtZ(r.rel_z)}</span></div>` : "") +
      (S.data.no_edge && S.data.no_edge[r.id] ? `<div class="note muted">${esc(S.data.no_edge[r.id].text)}</div>` : "");
    tip.hidden = false; const w = canvas.parentElement.getBoundingClientRect();
    tip.style.left = Math.min(e.clientX - w.left + 14, w.width - 320) + "px"; tip.style.top = Math.min(e.clientY - w.top + 14, w.height - 120) + "px";
  });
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
