"""The flow views' shared drawing (moneyflow/static/flowdraw.js): both pages load it before their own script (the
map's look and the US view's from one place); under node, where it is installed, the map's drawing is pinned to the
code it was moved from (68fbb06's app.js: curve, particles, spheres, edges), and the US view's ring is checked."""
import json
import re
import shutil
import subprocess
from pathlib import Path

import pytest

STATIC = Path(__file__).resolve().parents[1] / "moneyflow" / "static"
NODE = shutil.which("node")


def run_node(script: str) -> dict:
    out = subprocess.run([NODE, "-e", script, str(STATIC / "flowdraw.js")], capture_output=True, encoding="utf-8", timeout=120)
    assert out.returncode == 0, out.stderr
    return json.loads(out.stdout)


def test_both_pages_load_the_shared_drawing_first():
    for page, own in (("index.html", "/static/app.js"), ("us.html", "/static/us.js")):
        html = (STATIC / page).read_text(encoding="utf-8")
        assert "/static/flowdraw.js" in html and html.index("/static/flowdraw.js") < html.index(own)
    us, app = (STATIC / "us.js").read_text(encoding="utf-8"), (STATIC / "app.js").read_text(encoding="utf-8")
    assert "window.MFDraw" in us and "window.MFDraw" in app and "squarify" not in us     # (the treemap is gone)
    # the map's bows from its own four fields: a cx or cy in its layout must not move them
    assert "D.curve(a, b, k, S.layout)" not in app and "{ W: L.W, H: L.H, R: L.R, narrow: L.narrow }" in app


@pytest.mark.skipif(NODE is None, reason="node is not installed")
def test_dollars_take_the_next_unit_when_they_round_up_to_it():
    """$999,960 is $1.0M, not $1000K; both pages' own copy of it."""
    for page in ("app.js", "us.html"):
        fn = re.search(r"const fmtUsd = .*?\n.*?; \};", (STATIC / page).read_text(encoding="utf-8")).group(0)
        got = run_node(fn + "console.log(JSON.stringify([999499, -999960, 1e6, 999949999, 999960000, -2.5e9, 0, null].map(fmtUsd)))")
        assert got == ["+$999K", "−$1.0M", "+$1.0M", "+$999.9M", "+$1.00B", "−$2.50B", "+$0K", "—"]


@pytest.mark.skipif(NODE is None, reason="node is not installed")
def test_a_figure_that_rounds_to_zero_has_no_sign_and_no_colour():
    """In the US view, whichever page shows it (each hands it its own formatters)."""
    own = re.search(r"  const nil = .*?\n  const cls = [^\n]*\n", (STATIC / "us.js").read_text(encoding="utf-8"), re.S).group(0)
    for page in ("app.js", "us.html"):
        text = (STATIC / page).read_text(encoding="utf-8")
        fns = [re.search(r"const fmtUsd = .*?\n.*?; \};", text).group(0)] + [re.search(rf"const {n} = .*", text).group(0) for n in ("fmtPct", "fmtZ", "cls")]
        got = run_node("const U = (() => {" + "\n".join(fns) + "\nreturn { fmtUsd, fmtPct, fmtZ, cls }; })();\n" + own + "console.log(JSON.stringify(["
                       "fmtZ(-0.04), fmtZ(0.06), fmtZ(null), fmtPct(-0.004), fmtPct(-0.02), fmtPct(0.04, 1), fmtUsd(-300), fmtUsd(-93000),"
                       "fmtUsd(12.94481e12), fmtUsd(-2.77175e12), fmtUsd(999.996e9), fmtUsd(999.9e9), fmtUsd(null),"
                       "cls(-0.04, 0.1), cls(-0.06, 0.1), cls(-300, 1e3), cls(0.02, 0.01), cls(null, 0.1)]))")
        assert got == ["0.0σ", "+0.1σ", "—", "0.00%", "−0.02%", "0.0%", "$0K", "−$93K",
                       "+$12.94T", "−$2.77T", "+$1.00T", "+$999.90B", "—", "flat", "down", "flat", "up", "flat"], page


@pytest.mark.skipif(NODE is None, reason="node is not installed")
def test_how_far_to_trust_the_colours_is_said_for_the_session_shown():
    """What was measured by day is not said of the night, nor of the hours after the close."""
    fn = re.search(r"  const trust = .*?\n  \};\n", (STATIC / "us.js").read_text(encoding="utf-8"), re.S).group(0)
    got = run_node(fn + "const out = {}; for (const s of ['reg', 'all', 'ext', 'night']) out[s] = [trust({ session: s }), trust({ session: s, stocks: [] })];"
                   "console.log(JSON.stringify(out))")
    assert "a sector's colour is right about 7 times in 10." in got["reg"][0] and "one stock's side is right about 6 times in 10" in got["reg"][1]
    assert got["all"] == got["reg"] and "over an hour or a day" in got["reg"][0]
    assert all("before the open" in t and "with the hours after the close 5 to 6" in t for t in got["ext"])
    assert all("weak guess at night" in t and "times in 10" not in t for t in got["night"])
    assert all("A jump between two sessions is in the return, not in the colour." in t for s in ("reg", "ext") for t in got[s])


@pytest.mark.skipif(NODE is None, reason="node is not installed")
def test_the_funds_table_says_how_far_their_net_is_from_their_own_trades():
    us = (STATIC / "us.js").read_text(encoding="utf-8")
    fn = us[us.index("  const nyTime = "):us.index("  function fundsTable(ea)")]
    at = "2026-12-08T{}:00.000Z".format
    ask = [[{}, {"window": {"end": at("16:01")}}], [{"net_through": at("15:45")}, {"session": "reg", "window": {"end": at("16:01")}}],
           [{"net_through": at("15:45")}, {"session": "reg", "window": {"end": at("15:45")}}],
           [{"net_through": at("15:45"), "through": at("16:01")}, {"session": "all", "window": {"end": at("15:45")}}]]
    got = run_node(fn + f"console.log(JSON.stringify({json.dumps(ask)}.map(([ea, d]) => netOf(ea, d))))")
    assert got[0] == "" and "to 10:45 New York; since then estimated from its price." in got[1]
    assert "New York" not in got[2] and "from the fund's own trades (bought above the last price, sold below it)." in got[2]
    assert "own trades of the regular session (bought" in got[3] and "to 10:45 New York" in got[3]


@pytest.mark.skipif(NODE is None, reason="node is not installed")
def test_a_level_without_arrows_says_why_in_a_sentence():
    us = (STATIC / "us.js").read_text(encoding="utf-8")
    fn = us[us.index("  function whyNone(d)"):us.index("  function edgesHtml(d, rows)")]
    far = lambda *zs: {f"g{i}": {"code": "neutral" if abs(z) < 0.5 else "no_counterpart", "z": z} for i, z in enumerate(zs)}
    level = lambda no_edge, **kw: {"parent": "us:mkt", "edges_basis": "relative", "no_edge": no_edge, **kw}
    cases = [level(far(0.7, 0.6, 0.5, -0.4)), level(far(-0.9, 0.1)), level(far(0.2, -0.3)), level(far(0.7, -0.8)),
             level({"a": {"code": "session"}, "b": {"code": "unclassified"}}), level({"a": {"code": "no_value"}}), level({}),
             level(far(0.7, 0.1), parent="us:sec:45", parent_group={"name": "Information Technology"})]
    got = run_node("const esc = (s) => s;" + fn + f"console.log(JSON.stringify({json.dumps(cases)}.map(whyNone)))")
    assert got[0].startswith("by price, 3 groups rose clearly against the market, but none fell clearly (hover")
    assert got[1].startswith("by price, 1 group fell clearly against the market, but none rose clearly")
    assert got[2].startswith("by price, the groups moved together, none clearly against the market") and "strong enough pair" in got[3]
    assert "outside the regular session" in got[4] and "warming up" in got[5] and got[6] == "hover a circle for why"
    assert got[7].startswith("by price, 1 group rose clearly against Information Technology, but none fell")


@pytest.mark.skipif(NODE is None, reason="node is not installed")
def test_todays_strip_shows_with_its_own_window_only():
    """TODAY's strip that arrives after a switch to 1W is not drawn there; back on TODAY it is there again, asked
    once; a group's strip does not stand under another group."""
    us = (STATIC / "us.js").read_text(encoding="utf-8")
    code = us[us.index("  let sparkAt = {}"):us.index("  const PLACED = {")]
    got = run_node("""
const box = { innerHTML: "", get firstChild() { return this.innerHTML ? {} : null; } }, $ = () => box, LIGHT = false, COL = {}, q = () => "";
const S = { lane: "live", data: null }, asked = [], today = (parent, gen) => ({ tf: "today", session: "reg", parent, gen }), out = {};
globalThis.fetch = (url) => new Promise((ok) => asked.push(() => ok({ json: async () => ({ points: [[0, 1, 5, 1, 1, 1, 2], [1, 2, 5, -1, 1, 1, 2]] }) })));
const settle = () => new Promise((r) => setTimeout(r, 5));
""" + code + """
(async () => {
  S.data = today("us:mkt", 1); spark(); spark(); out.once = asked.length;
  S.data = { tf: "1w", session: "reg", parent: "us:mkt", gen: 1 }; spark(); asked[0](); await settle(); out.week = box.innerHTML;
  S.data = today("us:mkt", 1); spark(); asked[1](); await settle(); out.today = box.innerHTML.includes("usual range");
  S.data = { tf: "1w", session: "reg", parent: "us:mkt", gen: 1 }; spark(); out.week2 = box.innerHTML;
  S.data = today("us:mkt", 1); spark(); out.back = box.innerHTML.includes("usual range"); out.asked = asked.length;
  S.data = today("us:sec:45", 1); spark(); out.other = box.innerHTML; asked[2](); await settle(); out.sector = box.innerHTML.includes("usual range");
  console.log(JSON.stringify(out));
})();
""")
    assert got == {"once": 1, "week": "", "today": True, "week2": "", "back": True, "asked": 2, "other": "", "sector": True}


@pytest.mark.skipif(NODE is None, reason="node is not installed")
def test_the_rings_places_sizes_order_and_others():
    script = """
const D = require(process.argv[1]);
const rows = Array.from({ length: 20 }, (_, i) => ({ id: "g" + i, gross_usd: 100 - i, net_usd: i % 2 ? 1 : -1, members: 2, traded: 2, share: 0.01 }));
const top = D.topN(rows, 15), all16 = D.topN(rows.slice(0, 16), 15), P = D.ring(4, 100, 100, 50, 40);
const stocks = Array.from({ length: 20 }, (_, i) => ({ symbol: "S" + i, gross_usd: 100 - i, net_usd: i < 17 ? 2 : -1, phi: 0.1 }));
const so = D.topN(stocks, 15)[15];
const s15 = Array.from({ length: 15 }, (_, i) => "s" + i);
console.log(JSON.stringify({
  n: top.length, last: top[15], all16: all16.length, so,
  ring: P.map((p) => [Math.round(p.x), Math.round(p.y)]),
  order: D.keepOrder(["g3", "g1", "gone", "others"], ["g1", "g2", "g3", "others"]),
  hole: D.keepOrder(["a", "b", "c", "d"], ["a", "c", "d"]),
  refill: D.keepOrder(["a", null, "c", "d"], ["d", "e", "a", "c"]),
  more: D.keepOrder(["a", "b"], ["c", "a", "d", "b"]),
  swap: D.keepOrder(s15.concat(["others"]), s15.slice(0, 14).concat(["s15", "others"])),
  fresh: D.keepOrder(undefined, ["x", "y", "others"]),
  r: [D.radius(0, 100, 6, 30), D.radius(100, 100, 6, 30), D.radius(25, 100, 6, 30)],
  col: [D.color(null, "inflow"), D.color(1.2, "inflow"), D.color(-1, "outflow"), D.color(0.1, "neutral")],
}));
"""
    j = run_node(script)
    assert j["n"] == 16 and j["last"]["id"] == "others" and j["last"]["others"] == 5          # (15 and the rest summed)
    assert j["last"]["gross_usd"] == sum(100 - i for i in range(15, 20)) and j["last"]["members"] == 10
    assert j["last"]["traded"] == 10 and j["last"]["share"] == pytest.approx(0.05)
    assert j["last"]["flow_z"] is None and j["all16"] == 16                                 # (16: no "others" for one)
    # stocks have no members, traded or share: each one a member, traded (only traded rows are drawn); its phi
    so = j["so"]
    assert so["members"] == 5 and so["traded"] == 5 and so["share"] is None
    assert so["phi"] == pytest.approx((2 * 2 - 3) / sum(100 - i for i in range(15, 20)))
    assert j["ring"] == [[100, 60], [150, 100], [100, 140], [50, 100]]                       # (the first at the top, clockwise)
    # slots: an id keeps its slot, a newcomer takes the one an id left (or it stays empty), more go after
    assert j["order"] == ["g3", "g1", "g2", "others"]
    assert j["hole"] == ["a", None, "c", "d"] and j["refill"] == ["a", "e", "c", "d"] and j["more"] == ["a", "b", "c", "d"]
    assert j["swap"] == [f"s{i}" for i in range(14)] + ["s15", "others"]                     # (the 15/16 cut: one moves)
    assert j["fresh"] == ["x", "y", "others"]
    assert j["r"] == [6, 30, 18]                                                             # (area by the dollars)
    assert j["col"] == ["#8b97a8", "#22d38a", "#ff4d6d", "#8b97a8"]


@pytest.mark.skipif(NODE is None, reason="node is not installed")
def test_the_rings_arrows_keep_clear():
    """An arrow between any two circles of the US ring crosses no other circle, no other label, not the centre, and
    stays inside the card (the map's own bow ran through one circle in five, and one label in four); its moving dots
    run between its two circles, not over them."""
    script = """
const D = require(process.argv[1]), out = [];
for (const [W, H, n] of [[970, 567, 11], [970, 567, 16], [1140, 680, 12], [700, 420, 11]]) {
  const Rb = Math.max(17, Math.min(34, Math.min(W * 0.6, H) * 0.046)), top = Rb * 1.5 + 6, bot = Rb * 1.3 + 38, fs = 12;
  const L = { W, H, R: Rb, cx: W / 2, cy: top + (H - top - bot) / 2, rx: W / 2 - 70, ry: (H - top - bot) / 2 }; L.cr = L.ry * 0.3;
  const lw = Math.min(132, (2 * Math.PI * L.ry / n) * 0.95), hits = { circle: 0, label: 0, centre: 0, out: 0, dots: 0 };
  const P = D.ring(n, L.cx, L.cy, L.rx, L.ry).map((p, i) => ({ x: p.x, y: p.y, R: D.radius(n - i, n, Rb * 0.5, Math.min(Rb * 1.45, lw * 0.38)) }));
  for (const p of P) { const x = Math.max(lw / 2 + 2, Math.min(W - lw / 2 - 2, p.x)); p.box = { x0: x - lw / 2, x1: x + lw / 2, y0: p.y + p.R + 3, y1: p.y + p.R + 2 * fs + 8 }; }
  for (const a of P) for (const b of P) {
    if (a === b) continue;
    const grow = (r, own) => ({ x0: r.x0 - 6, y0: r.y0 - 6, x1: r.x1 + 6, y1: r.y1 + 6, own });
    const c = D.route(a, b, L, P.flatMap((p) => p === a || p === b ? [grow(p.box, true)] : [grow(p.box), grow({ x0: p.x - p.R, y0: p.y - p.R, x1: p.x + p.R, y1: p.y + p.R })]));
    const h = { circle: 0, label: 0, centre: 0, out: 0, dots: 0 }, [u0, u1] = D.span(a, b, c, [a.box, b.box]);
    if (!(u0 > 0 && u1 < 1 && u1 - u0 > 0.2)) h.dots = 1;
    for (let k = 1; k < 100; k++) {
      const q = D.qpt(a, c, b, k / 100);
      if (Math.hypot(q.x - L.cx, q.y - L.cy) < L.cr) h.centre = 1;
      if (q.x < 0 || q.y < 0 || q.x > W || q.y > H) h.out = 1;
      const e = D.qpt(a, c, b, u0 + (u1 - u0) * k / 100);
      for (const p of [a, b]) if (Math.hypot(e.x - p.x, e.y - p.y) < p.R || (k < 2 || k > 98) && e.x > p.box.x0 && e.x < p.box.x1 && e.y > p.box.y0 && e.y < p.box.y1) h.dots = 1;
      for (const p of P) if (p !== a && p !== b) {
        if (Math.hypot(q.x - p.x, q.y - p.y) < p.R) h.circle = 1;
        if (q.x > p.box.x0 && q.x < p.box.x1 && q.y > p.box.y0 && q.y < p.box.y1) h.label = 1;
      }
    }
    for (const k in h) hits[k] += h[k];
  }
  out.push(hits);
}
// an arrow with nothing to see (its circles or their labels cover it all) has no dots, another has them in its part
const a = { x: 0, y: 0, R: 9 }, b = { x: 20, y: 0, R: 9 }, far = { x: 300, y: 0, R: 9 }, c = { x: 10, y: 0 }, m = { x: 150, y: 40 };
out.push([D.particles([{ a, b, c, share: 0.2, span: D.span(a, b, c, []) }]).length, D.particles([{ a, b: far, c: m, share: 0.2, span: D.span(a, far, m, []) }]).length]);
console.log(JSON.stringify(out));
"""
    *rings, (hidden, seen) = run_node(script)
    for hits in rings:
        assert hits == {"circle": 0, "label": 0, "centre": 0, "out": 0, "dots": 0}
    assert len(rings) == 4 and hidden == 0 and seen > 2
    us = (STATIC / "us.js").read_text(encoding="utf-8")
    assert "D.route(a, b, L, boxes)" in us and "D.curve(" not in us and "span: D.span(a, b, c, [a.box, b.box])" in us
    assert "0.16 * (e.weight || 0)" in us and "e.share" not in us.split("function arrows")[1].split("function centre")[0]


@pytest.mark.skipif(NODE is None, reason="node is not installed")
def test_a_sectors_name_is_whole_where_there_is_room_and_short_not_cut_where_there_is_none():
    """On a wide ring every sector's whole name; on a phone "Info Tech" and not "Information T…", no two labels over
    each other."""
    us = (STATIC / "us.js").read_text(encoding="utf-8")
    part = lambda a, b: us[us.index(a):us.index(b)]
    code = part("  const BRIEF = ", "  function shortName(r)") + part("  const disc = ", "  function arrows(L, d)") + part("  function fit(g, s, w)", "  function blit()")
    script = """
const D = require(process.argv[1]), fmtUsd = (v) => "$" + v, fmtZ = (v) => "+" + v.toFixed(1) + "s", fmtPct = (v) => "+" + v.toFixed(2) + "%";
const ctx = { font: "", measureText(s) { return { width: (s.length * 0.54 + s.replace(/[^A-Z&]/g, "").length * 0.12) * parseFloat(/(\\d+)px/.exec(this.font)[1]) }; } };
const RG = { nodes: [], layer: { getContext: () => ctx } };
""" + code + """
const NAMES = ["Information Technology", "Communication Services", "Industrials", "Consumer Discretionary", "Health Care", "Financials",
  "Consumer Staples", "Energy", "Materials", "Utilities", "Real Estate"], out = [];
for (const [W, H, narrow] of [[970, 567, false], [355, 442, true]]) {
  const Rb = narrow ? 15 : 26, top = Rb * 1.5 + 6, bot = Rb * 1.3 + (narrow ? 30 : 38), cx = W / 2, cy = top + (H - top - bot) / 2;
  const rx = W / 2 - (narrow ? 42 : 70), ry = (H - top - bot) / 2, spacing = 2 * Math.PI * Math.min(rx, ry) / 11;
  RG.nodes = D.ring(11, cx, cy, rx, ry).map((p, i) => ({ x: p.x, y: p.y, R: Rb * (i ? 0.75 : 1.45), r: { name: NAMES[i], flow_z: 1.2, ret_pct: 1.91 } }));
  labels({ W, H, cx, cy, cr: Math.min(rx, ry) * 0.3, fs: narrow ? 10 : 12, labelW: Math.max(44, Math.min(narrow ? 84 : 132, spacing * 0.95)) });
  let over = 0;
  for (const p of RG.nodes) for (const q of RG.nodes) if (p !== q && p.box.x0 < q.box.x1 && q.box.x0 < p.box.x1 && p.box.y0 < q.box.y1 && q.box.y0 < p.box.y1) over++;
  out.push({ names: RG.nodes.map((n) => n.name), over });
}
console.log(JSON.stringify({ NAMES, out }));
"""
    j = run_node(script); wide, phone = j["out"]
    assert wide["names"] == j["NAMES"] and wide["over"] == 0
    assert phone["names"][0] == "Info Tech" and not [n for n in phone["names"] if "…" in n] and phone["over"] == 0
    # a phone's fuller ring, with long names and figures: no label over another, nor under the next circle; and the
    # centre's name whole: smaller, on two lines, on a phone in plain letters on up to three; each line inside the circle
    script = script[:script.index("const NAMES")] + part("  function title(g, name, cr, fs)", "  function centre(g, L, d)") + """
const NAMES = ["Electrical Equipment", "Aerospace & Defense", "Machinery", "Road & Rail", "Professional Services", "Building", "Construction",
  "Commercial Services & Supplies", "Trading Companies & Distributors", "Airlines", "Logistics & Transportation", "Industrial Conglomerates"];
const W = 355, H = 442, Rb = 15, top = 28.5, bot = 49.5, ry = (H - top - bot) / 2, cy = top + ry, rx = W / 2 - 42, n = NAMES.length;
RG.nodes = D.ring(n, W / 2, cy, rx, ry).map((p, i) => ({ x: p.x, y: p.y, R: 21 - i, r: { name: NAMES[i], flow_z: 1.2, ret_pct: 11.76 } }));
labels({ W, H, cx: W / 2, cy, cr: rx * 0.3, fs: 10, labelW: Math.max(44, Math.min(84, 2 * Math.PI * rx / n * 0.95)) });
const hit = (p, q) => p.x0 < q.x1 && q.x0 < p.x1 && p.y0 < q.y1 && q.y0 < p.y1; let over = 0, under = 0;
for (const p of RG.nodes) for (const q of RG.nodes) if (p !== q) { over += hit(p.box, q.box); under += hit(p.box, { x0: q.x - q.R, y0: q.y - q.R, x1: q.x + q.R, y1: q.y + q.R }); }
console.log(JSON.stringify({ over, under, inside: RG.nodes.every((p) => p.box.x0 >= 0 && p.box.x1 <= W), off: Math.max(...RG.nodes.map((p) => Math.abs(p.lx - p.x))),
  titles: [["Industrials", 75, 13], ["Information Technology", 75, 13], ["Telecommunication", 64, 13], ["Semiconductors", 44, 9], ["Hotels, Restaurants & Leisure", 44, 9], ["Telecommunication", 30, 9]].map(([s, cr, fs]) => {
    const t = title(ctx, s, cr, fs); ctx.font = `700 ${t.f}px x`;
    return [t.f, t.lines.map((l) => l[0]), t.lines.every(([x, y]) => Math.hypot(ctx.measureText(x).width / 2, y - 0.7 * t.f) <= cr)]; }) }));
"""
    j = run_node(script)
    assert (j["over"], j["under"], j["inside"]) == (0, 0, True) and j["off"] <= 60, j
    *whole, last = j["titles"]
    assert [t[:2] for t in whole] == [[13, ["INDUSTRIALS"]], [13, ["INFORMATION", "TECHNOLOGY"]], [10, ["TELECOMMUNICATION"]],
                                      [9, ["Semiconductors"]], [9, ["Hotels,", "Restaurants", "& Leisure"]]], whole
    assert all(t[2] for t in j["titles"]) and last[1][0].endswith("…")


# 68fbb06's app.js (the map before its drawing moved): its curve over S.layout, its particles, its node's glow,
# sphere, ring and short name, its edge and its frame's particles, with hexA and the node's colour as inputs
OLD_MAP = """
const hexA = (hex, a) => { const n = parseInt(hex.slice(1), 16); return `rgba(${(n >> 16) & 255},${(n >> 8) & 255},${n & 255},${a})`; };
const qpt = (a, c, b, t) => ({ x: (1 - t) * (1 - t) * a.x + 2 * (1 - t) * t * c.x + t * t * b.x,
                               y: (1 - t) * (1 - t) * a.y + 2 * (1 - t) * t * c.y + t * t * b.y });
function oldCurve(a, b, k, c) {
  const mx = (a.x + b.x) / 2, my = (a.y + b.y) / 2, dx = b.x - a.x, dy = b.y - a.y;
  const len = Math.hypot(dx, dy) || 1, nx = -dy / len, ny = dx / len;
  const cx = c.W / 2, cy = c.H / 2;
  let side = ((mx - cx) * nx + (my - cy) * ny) > 0 ? 1 : -1;
  let off = Math.min(90, len * 0.16);
  if (Math.abs(dx) < c.R * 2) { side = -side; off = Math.max(off, c.R * (c.narrow ? 4.2 : 2.4)); }
  off *= side * k;
  return { x: mx + nx * off, y: my + ny * off };
}
function oldParticles(E) {
  const out = [];
  for (const e of E) {
    const count = 2 + Math.round(Math.min(1, e.share * 3) * 7), speed = 0.10 + 0.25 * Math.min(1, e.share * 3);
    for (let i = 0; i < count; i++) out.push({ a: e.a, b: e.b, c: e.c, t0: i / count, speed, size: 1.6 + 2.2 * Math.min(1, e.share * 3) });
  }
  return out;
}
function oldSphere(g, p, R, col, z, dimmed, short) {
  const mag = Math.min(4, Math.abs(z ?? 0));
  if (z != null && mag > 0.3) {
    const gl = g.createRadialGradient(p.x, p.y, R * 0.6, p.x, p.y, R * (1.6 + mag * 0.35));
    gl.addColorStop(0, hexA(col, 0.30 + 0.12 * mag)); gl.addColorStop(1, hexA(col, 0));
    g.fillStyle = gl; g.beginPath(); g.arc(p.x, p.y, R * (1.6 + mag * 0.35), 0, Math.PI * 2); g.fill();
  }
  const body = g.createRadialGradient(p.x - R * 0.35, p.y - R * 0.45, R * 0.1, p.x, p.y, R);
  body.addColorStop(0, "#e9edf2"); body.addColorStop(0.35, "#8d96a2"); body.addColorStop(0.8, "#2c333c"); body.addColorStop(1, "#15191e");
  g.fillStyle = body; g.beginPath(); g.arc(p.x, p.y, R, 0, Math.PI * 2); g.fill();
  g.lineWidth = 2.4; g.strokeStyle = dimmed ? "rgba(139,151,168,0.6)" : col;
  if (dimmed) g.setLineDash([4, 4]);
  g.beginPath(); g.arc(p.x, p.y, R + 1, 0, Math.PI * 2); g.stroke(); g.setLineDash([]);
  g.textAlign = "center"; g.fillStyle = "#0d1014"; g.font = `800 ${Math.round(R * 0.36)}px "Segoe UI", sans-serif`;
  g.fillText(short, p.x, p.y + R * 0.13);
}
function oldEdge(g, pa, pb, c, share) {
  const grad = g.createLinearGradient(pa.x, pa.y, pb.x, pb.y);
  const al = 0.4 + 0.5 * Math.min(1, share * 4);
  grad.addColorStop(0, `rgba(255,77,109,${al})`); grad.addColorStop(1, `rgba(34,211,138,${al})`);
  g.strokeStyle = grad; g.lineWidth = 2 + 11 * share; g.lineCap = "round";
  g.beginPath(); g.moveTo(pa.x, pa.y); g.quadraticCurveTo(c.x, c.y, pb.x, pb.y); g.stroke();
}
function oldFrame(ctx, parts, t) {
  for (const p of parts) {
    const u = (p.t0 + t * p.speed) % 1, q = qpt(p.a, p.c, p.b, u);
    const r = Math.round(255 * (1 - u) + 34 * u), gg = Math.round(77 * (1 - u) + 211 * u), bb = Math.round(109 * (1 - u) + 138 * u);
    ctx.fillStyle = `rgba(${r},${gg},${bb},0.35)`; ctx.beginPath(); ctx.arc(q.x, q.y, p.size * 2.2, 0, Math.PI * 2); ctx.fill();
    ctx.fillStyle = "rgba(255,255,255,0.92)"; ctx.beginPath(); ctx.arc(q.x, q.y, p.size, 0, Math.PI * 2); ctx.fill();
  }
}
"""

# a canvas context that records each drawing call with the state it draws in (so the order of setters is free)
RECORDER = """
function rec() {
  const ops = [], st = { fillStyle: null, strokeStyle: null, lineWidth: 1, lineCap: "butt", font: "", textAlign: "start" };
  let dash = [];
  const grad = (kind, args) => { const o = { kind, args, stops: [] }; o.addColorStop = (t, c) => o.stops.push([t, c]); return o; };
  const v = (x) => (x && typeof x === "object" ? { kind: x.kind, args: x.args, stops: x.stops } : x);
  const g = {
    createRadialGradient: (...a) => grad("radial", a), createLinearGradient: (...a) => grad("linear", a),
    setLineDash: (d) => { dash = d.slice(); },
    measureText: (s) => ({ width: s.length * 0.5 * parseFloat(/(\\d+(?:\\.\\d+)?)px/.exec(st.font)[1]) }),
    beginPath: () => ops.push(["beginPath"]), moveTo: (...a) => ops.push(["moveTo", ...a]),
    arc: (...a) => ops.push(["arc", ...a]), quadraticCurveTo: (...a) => ops.push(["quad", ...a]),
    fill: () => ops.push(["fill", v(st.fillStyle)]),
    stroke: () => ops.push(["stroke", v(st.strokeStyle), st.lineWidth, st.lineCap, dash.slice()]),
    fillText: (s, x, y) => ops.push(["fillText", s, x, y, v(st.fillStyle), st.font, st.textAlign]),
  };
  for (const k of Object.keys(st)) Object.defineProperty(g, k, { get: () => st[k], set: (x) => { st[k] = x; } });
  return { g, ops };
}
let seed = 20261206;                                      // (a fixed sequence: the same layouts every run)
const rnd = () => { seed = (seed * 1103515245 + 12345) % 2147483648; return seed / 2147483648; };
"""


@pytest.mark.skipif(NODE is None, reason="node is not installed")
def test_the_maps_drawing_is_the_code_it_was_moved_from():
    script = "const D = require(process.argv[1]);\n" + OLD_MAP + RECORDER + """
let curveDiff = 0, curveN = 0;
for (let i = 0; i < 20000; i++) {                         // the map's layouts: W, H, R, narrow (no cx, cy)
  const L = { W: 280 + rnd() * 1600, H: 220 + rnd() * 900, R: 17 + rnd() * 21, narrow: rnd() < 0.3 };
  const a = { x: rnd() * L.W, y: rnd() * L.H }, b = rnd() < 0.2 ? { x: a.x + (rnd() - 0.5) * L.R * 3, y: rnd() * L.H } : { x: rnd() * L.W, y: rnd() * L.H };
  const k = rnd() < 0.5 ? 1 : -1, n = D.curve(a, b, k, L), o = oldCurve(a, b, k, L);
  curveDiff = Math.max(curveDiff, Math.abs(n.x - o.x), Math.abs(n.y - o.y)); curveN++;
}
const ring = D.curve({ x: 410, y: 380 }, { x: 590, y: 520 }, 1, { W: 100, H: 100, R: 20, narrow: false, cx: 500, cy: 500 });
const ringRef = oldCurve({ x: 410, y: 380 }, { x: 590, y: 520 }, 1, { W: 1000, H: 1000, R: 20, narrow: false });
const E = [];
for (let i = 0; i < 300; i++) {
  const s = [0, 0.01, 0.05, 1 / 3, 0.5, 1, 1.4][i % 7] + (i > 6 ? rnd() * 0.2 : 0);
  E.push({ a: { x: rnd() * 900, y: rnd() * 600 }, b: { x: rnd() * 900, y: rnd() * 600 }, c: { x: rnd() * 900, y: rnd() * 600 }, share: s });
}
const parts = D.particles(E), partsRef = oldParticles(E);
let sphereSame = 0, sphereN = 0, firstDiff = null;
for (const R of [17, 17 * 1.08, 26.5, 38, 38 * 1.08])
  for (const z of [null, 0, 0.2, 0.31, 1.5, -2.7, 9])
    for (const dim of [false, true])
      for (const col of [D.COL.in, D.COL.out, D.COL.neu])
        for (const short of ["BTC", "SPX", "GOLD", "US10Y", "DXY"]) {
          const p = { x: 100 + rnd() * 500, y: 80 + rnd() * 300 }, A = rec(), B = rec();
          D.sphere(A.g, p, R, { col, z, dim, short }); oldSphere(B.g, p, R, col, z, dim, short);
          const same = JSON.stringify(A.ops) === JSON.stringify(B.ops); sphereSame += same; sphereN++;
          if (!same && !firstDiff) firstDiff = { R, z, dim, col, short, new: A.ops, old: B.ops };
        }
let edgeSame = 0, edgeN = 0;
for (let i = 0; i < 500; i++) {
  const pa = { x: rnd() * 900, y: rnd() * 600 }, pb = { x: rnd() * 900, y: rnd() * 600 }, c = { x: rnd() * 900, y: rnd() * 600 };
  const share = [0, 0.02, 0.25, 0.6, 1][i % 5] * rnd(), A = rec(), B = rec();
  D.edge(A.g, pa, pb, c, share, false); oldEdge(B.g, pa, pb, c, share);
  edgeSame += JSON.stringify(A.ops) === JSON.stringify(B.ops); edgeN++;
}
const dashed = rec(); for (const s of [0.05, 0.3, 1]) D.edge(dashed.g, { x: 0, y: 0 }, { x: 10, y: 0 }, { x: 5, y: 5 }, s, true);
let frameSame = 0;
for (const t of [0, 0.37, 1.9, 12.25, 3600.5]) {
  const A = rec(), B = rec(); D.drawParticles(A.g, parts, t); oldFrame(B.g, partsRef, t);
  frameSame += JSON.stringify(A.ops) === JSON.stringify(B.ops);
}
console.log(JSON.stringify({ curveDiff, curveN, ring: [ring, ringRef], partsSame: JSON.stringify(parts) === JSON.stringify(partsRef),
  partsN: parts.length, sphereSame, sphereN, firstDiff, edgeSame, edgeN, dashed: dashed.ops, frameSame }));
"""
    j = run_node(script)
    assert j["curveN"] == 20000 and j["curveDiff"] == 0                       # (the same bows, to the last bit)
    assert j["ring"][0] == j["ring"][1]                                       # (the ring's own centre: cx, cy)
    assert j["partsSame"] and j["partsN"] > 300                               # (count, speed and size by share)
    assert j["sphereSame"] == j["sphereN"] == 1050, j["firstDiff"]            # (glow, body, ring, dash, short name)
    assert j["edgeSame"] == j["edgeN"] == 500 and j["frameSame"] == 5
    strokes = [op for op in j["dashed"] if op[0] == "stroke"]                 # (the US view's "only prices say so")
    assert [op[2] for op in strokes] == [2.55, 5.3, 13]
    for _, _, width, cap, (dash, gap) in strokes:                             # the round ends eat a width of each gap:
        assert cap == "round" and gap - width >= 6 and dash > 0               # the widest looked solid (gaps of 7 px)


def test_the_dark_cards_keep_the_dark_themes_colours_in_the_light_theme():
    css, us = (STATIC / "style.css").read_text(encoding="utf-8"), (STATIC / "us.css").read_text(encoding="utf-8")
    html = (STATIC / "index.html").read_text(encoding="utf-8")

    def block(text, selector):
        m = re.search(re.escape(selector) + r"\s*\{([^}]*)\}", text)
        assert m, selector
        return m.group(1)
    for text, sel in ((css, ':root[data-theme="light"] .mapwrap'), (css, ':root[data-theme="light"] .gauge-card'),
                      (us, ':root[data-theme="light"] .us-mapwrap')):
        b = block(text, sel)                                    # (the light theme's green and red were 3.4-3.6:1 there)
        assert "--in: #22d38a" in b and "--out: #ff4d6d" in b and "--panel: #0f141a" in b and "--text: #e8edf3" in b, sel
    # the risk meter's card: its needle, hub and the score's halo are drawn for a dark card
    assert re.search(r'<div class="card gauge-card">\s*<div class="card-h">RISK-ON / RISK-OFF METER', html)
    # a stale view dims its ring with the rest (a new window or level loading, or the stream lost)
    assert re.search(r"\.us-stale \.us-mapwrap canvas[^{]*\{ opacity: \.35; \}", us)


def test_the_us_rings_pointer_handling():
    js = (STATIC / "us.js").read_text(encoding="utf-8")
    # hover is a mouse's (a tap opens the sheet, never the tooltip as well); nothing reads a level still loading
    assert '"pointermove"' in js and 'e.pointerType === "touch"' in js and '"mousemove"' not in js
    assert js.count("if (!S.data)") >= 3 and "const d = S.data || {};" in js
    assert "if (!S.motion || !raf) blit();" in js                              # (a hover drawn without arrows)
    assert 'root.classList.contains("us-stale")' in js                        # (no particles over a stale ring)
    # a slow first answer: a word over the empty card, gone with the data or the view
    assert 'if (!S.data && $("usState").hidden) showState("Loading…"); }, 1500);' in js and js.count("clearTimeout(waitTimer)") == 1
    assert "clearTimeout(waitTimer); }" in js.split("function close()")[1].splitlines()[0]
