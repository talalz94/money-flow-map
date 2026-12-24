// The flow views' shared drawing, so that the money flow map and the US stocks view read alike: spheres coloured
// by flow, curved edges from red (the source) to green (the destination) and their particles, and the US view's
// ring (its nodes' places, sizes and order). Plain canvas code over the positions each view lays out; node loads it
// too (tests/test_flowdraw.py).
(function (root) {
  "use strict";
  const COL = { in: "#22d38a", out: "#ff4d6d", neu: "#8b97a8", amber: "#f2b84b", text: "#e8edf3", muted: "#8592a3" };
  const hexA = (hex, a) => { const n = parseInt(hex.slice(1), 16); return `rgba(${(n >> 16) & 255},${(n >> 8) & 255},${n & 255},${a})`; };
  const qpt = (a, c, b, t) => ({ x: (1 - t) * (1 - t) * a.x + 2 * (1 - t) * t * c.x + t * t * b.x,
                                 y: (1 - t) * (1 - t) * a.y + 2 * (1 - t) * t * c.y + t * t * b.y });
  // a node's colour: its direction (inflow, outflow or no clear flow), grey without a z
  const color = (z, direction) => z == null ? COL.neu : direction === "inflow" ? COL.in : direction === "outflow" ? COL.out : COL.neu;

  // an edge's control point (L: {W, H, R, narrow}): bowed away from the centre; one node above the other (a column)
  // bows inwards and clear, so that a near-straight line does not hide under the spheres and labels between them
  function curve(a, b, k, L) {
    const mx = (a.x + b.x) / 2, my = (a.y + b.y) / 2, dx = b.x - a.x, dy = b.y - a.y;
    const len = Math.hypot(dx, dy) || 1, nx = -dy / len, ny = dx / len;
    const cx = L.cx ?? L.W / 2, cy = L.cy ?? L.H / 2;
    let side = ((mx - cx) * nx + (my - cy) * ny) > 0 ? 1 : -1;
    let off = Math.min(90, len * 0.16);
    if (Math.abs(dx) < L.R * 2) {
      side = -side;
      off = Math.max(off, L.R * (L.narrow ? 4.2 : 2.4));   // (phones: past the labels under each node)
    }
    off *= side * k;
    return { x: mx + nx * off, y: my + ny * off };
  }

  // a node: a glow by |z| in its colour, the shaded sphere, its ring (dim: grey and dashed, the map's stale or no
  // data; dashed: in its colour, the US view's mostly estimated) and its short name (fitted inside)
  function sphere(g, p, R, o) {
    const col = o.col, z = o.z, mag = Math.min(4, Math.abs(z ?? 0));
    if (z != null && mag > 0.3) {
      const gl = g.createRadialGradient(p.x, p.y, R * 0.6, p.x, p.y, R * (1.6 + mag * 0.35));
      gl.addColorStop(0, hexA(col, 0.30 + 0.12 * mag)); gl.addColorStop(1, hexA(col, 0));
      g.fillStyle = gl; g.beginPath(); g.arc(p.x, p.y, R * (1.6 + mag * 0.35), 0, Math.PI * 2); g.fill();
    }
    const body = g.createRadialGradient(p.x - R * 0.35, p.y - R * 0.45, R * 0.1, p.x, p.y, R);
    body.addColorStop(0, "#e9edf2"); body.addColorStop(0.35, "#8d96a2"); body.addColorStop(0.8, "#2c333c"); body.addColorStop(1, "#15191e");
    g.fillStyle = body; g.beginPath(); g.arc(p.x, p.y, R, 0, Math.PI * 2); g.fill();
    g.lineWidth = 2.4; g.strokeStyle = o.dim ? "rgba(139,151,168,0.6)" : col;
    if (o.dim || o.dashed) g.setLineDash([4, 4]);
    g.beginPath(); g.arc(p.x, p.y, R + 1, 0, Math.PI * 2); g.stroke(); g.setLineDash([]);
    if (o.short && R >= 12) {
      let fs = Math.round(R * 0.36);
      g.font = `800 ${fs}px "Segoe UI", sans-serif`;
      while (fs > 7 && g.measureText(o.short).width > R * 1.75) { fs--; g.font = `800 ${fs}px "Segoe UI", sans-serif`; }
      g.textAlign = "center"; g.fillStyle = "#0d1014";
      g.fillText(o.short, p.x, p.y + R * 0.13);
    }
  }

  // an edge, red at its source to green at its destination, wider and more opaque with its share; dashed when only
  // prices say so (the US view's rotation that net buying pressure does not confirm)
  function edge(g, pa, pb, c, share, dashed) {
    const grad = g.createLinearGradient(pa.x, pa.y, pb.x, pb.y);
    const al = 0.4 + 0.5 * Math.min(1, share * 4);                // (even a minor flow stays readable)
    grad.addColorStop(0, `rgba(255,77,109,${al})`); grad.addColorStop(1, `rgba(34,211,138,${al})`);
    g.strokeStyle = grad; g.lineWidth = 2 + 11 * share; g.lineCap = "round";
    if (dashed) g.setLineDash([8, 6 + 1.5 * g.lineWidth]);          // (the round ends eat a line's width of each gap)
    g.beginPath(); g.moveTo(pa.x, pa.y); g.quadraticCurveTo(c.x, c.y, pb.x, pb.y); g.stroke();
    if (dashed) g.setLineDash([]);
  }

  // the particles of edges [{a, b, c, share}]: more and faster with the share; from one end to the other, or over the
  // part `span` of the curve (none where nothing of it shows)
  function particles(edges) {
    const out = [];
    for (const e of edges) {
      if (e.span && e.span[0] >= e.span[1]) continue;
      const s = Math.min(1, e.share * 3), count = 2 + Math.round(s * 7), speed = 0.10 + 0.25 * s;
      for (let i = 0; i < count; i++) out.push({ a: e.a, b: e.b, c: e.c, t0: i / count, speed, size: 1.6 + 2.2 * s, span: e.span });
    }
    return out;
  }
  function drawParticles(ctx, parts, t) {
    for (const p of parts) {
      const w = (p.t0 + t * p.speed) % 1, u = p.span ? p.span[0] + (p.span[1] - p.span[0]) * w : w, q = qpt(p.a, p.c, p.b, u);
      const r = Math.round(255 * (1 - u) + 34 * u), gg = Math.round(77 * (1 - u) + 211 * u), bb = Math.round(109 * (1 - u) + 138 * u);
      ctx.fillStyle = `rgba(${r},${gg},${bb},0.35)`; ctx.beginPath(); ctx.arc(q.x, q.y, p.size * 2.2, 0, Math.PI * 2); ctx.fill();
      ctx.fillStyle = "rgba(255,255,255,0.92)"; ctx.beginPath(); ctx.arc(q.x, q.y, p.size, 0, Math.PI * 2); ctx.fill();
    }
  }

  // ── the US view's ring ──────────────────────────────────────────────────────────────────────────────────
  // n places on an ellipse around (cx, cy), the first at the top, clockwise
  function ring(n, cx, cy, rx, ry) {
    const out = [];
    for (let i = 0; i < n; i++) {
      const a = -Math.PI / 2 + (2 * Math.PI * i) / Math.max(1, n);
      out.push({ x: cx + rx * Math.cos(a), y: cy + ry * Math.sin(a), a });
    }
    return out;
  }
  // an arrow's control point on the ring: of a fan of curves, bowed either way, the one that crosses the least of
  // `boxes` ([{x0, y0, x1, y1, own}]: the circles and labels it should clear; own: its two ends' labels, which count
  // less), keeps off the centre's disc and inside the card, and is nearest the map's own bow
  function route(a, b, L, boxes) {
    const mx = (a.x + b.x) / 2, my = (a.y + b.y) / 2, dx = b.x - a.x, dy = b.y - a.y, len = Math.hypot(dx, dy) || 1;
    const most = 1.9 * Math.min(L.rx, L.ry), bow = Math.min(90, len * 0.16), N = 48;
    const side = ((mx - L.cx) * -dy + (my - L.cy) * dx) >= 0 ? 1 : -1;      // (away from the centre, as the map bows)
    let best = null;
    for (let i = 0; i <= 40; i++) {
      const off = side * (i % 2 ? -1 : 1) * (Math.ceil(i / 2) / 20) * most;
      const c = { x: mx - (dy / len) * off, y: my + (dx / len) * off };
      let cost = 1.5 * Math.abs(Math.abs(off) - bow) / most;
      for (let k = 1; k < N; k++) {
        const q = qpt(a, c, b, k / N);
        if (Math.hypot(q.x - a.x, q.y - a.y) < a.R || Math.hypot(q.x - b.x, q.y - b.y) < b.R) continue;
        if (Math.hypot(q.x - L.cx, q.y - L.cy) < L.cr + 12) cost += 2;
        if (q.x < 6 || q.y < 6 || q.x > L.W - 6 || q.y > L.H - 6) cost += 3;
        for (const r of boxes) if (q.x > r.x0 && q.x < r.x1 && q.y > r.y0 && q.y < r.y1) cost += r.own ? 0.4 : 1;
      }
      if (!best || cost < best.cost - 1e-9) best = { cost, c };
    }
    return best.c;
  }
  // the part [from, to] of an arrow between its two circles and past their labels' boxes, where its dots run (over a
  // circle they hid its name)
  function span(a, b, c, boxes) {
    const N = 80, hid = (k) => {
      const q = qpt(a, c, b, k / N);
      return [a, b].some((n) => Math.hypot(q.x - n.x, q.y - n.y) < n.R + 3) || boxes.some((r) => q.x > r.x0 - 4 && q.x < r.x1 + 4 && q.y > r.y0 - 4 && q.y < r.y1 + 4);
    };
    let i = 0, j = N;
    while (i < N && hid(i)) i++;
    while (j > i && hid(j)) j--;
    return [i / N, j / N];
  }
  // the rows a ring shows: the n largest by dollars traded, and past them one "others" node that sums the rest
  // (a stock row has no members or traded counts: one member, traded, as only traded rows are drawn; no share)
  function topN(rows, n) {
    const live = rows.filter((r) => (r.gross_usd || 0) > 0).sort((a, b) => b.gross_usd - a.gross_usd);
    if (live.length <= n + 1) return live;
    const rest = live.slice(n), sum = (f) => rest.reduce((s, r) => s + f(r), 0);
    const gross = sum((r) => r.gross_usd || 0), net = sum((r) => r.net_usd || 0);
    return live.slice(0, n).concat([{ id: "others", others: rest.length, name: `${rest.length} others`,
      gross_usd: gross, net_usd: net, phi: gross > 0 ? net / gross : null,
      share: rest.some((r) => r.share != null) ? sum((r) => r.share || 0) : null, flow_z: null, z: null, ret_pct: null,
      direction: null, members: sum((r) => r.members ?? 1), traded: sum((r) => r.traded ?? 1) }]);
  }
  // a ring's slots kept between updates: an id keeps its slot; one that left frees it for the first newcomer, or
  // leaves it empty (null), so that one change moves one circle and the ring's count (each one's angle) holds;
  // newcomers past the free slots go after. A level shown afresh starts from ids, in their order.
  function keepOrder(prev, ids) {
    const have = new Set(ids), out = (prev || []).map((id) => (have.has(id) ? id : null)), kept = new Set(out);
    const fresh = ids.filter((id) => !kept.has(id));
    for (let i = 0; i < out.length && fresh.length; i++) if (out[i] == null) out[i] = fresh.shift();
    return out.concat(fresh);
  }
  // a node's radius: its area by the dollars traded, from rMin (none) to rMax (the largest)
  const radius = (v, vmax, rMin, rMax) => rMin + (rMax - rMin) * Math.sqrt(Math.max(0, v || 0) / (vmax || 1));

  const api = { COL, hexA, qpt, color, curve, sphere, edge, particles, drawParticles, ring, route, span, topN, keepOrder, radius };
  root.MFDraw = api;
  if (typeof module !== "undefined" && module.exports) module.exports = api;
})(typeof window !== "undefined" ? window : globalThis);
