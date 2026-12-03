"""The flow views' shared drawing (moneyflow/static/flowdraw.js): both pages load it before their own script (the
map's look and the US view's from one place), and the US view's ring, run under node where it is installed."""
import json
import shutil
import subprocess
from pathlib import Path

import pytest

STATIC = Path(__file__).resolve().parents[1] / "moneyflow" / "static"
NODE = shutil.which("node")


def test_both_pages_load_the_shared_drawing_first():
    for page, own in (("index.html", "/static/app.js"), ("us.html", "/static/us.js")):
        html = (STATIC / page).read_text(encoding="utf-8")
        assert "/static/flowdraw.js" in html and html.index("/static/flowdraw.js") < html.index(own)
    us, app = (STATIC / "us.js").read_text(encoding="utf-8"), (STATIC / "app.js").read_text(encoding="utf-8")
    assert "window.MFDraw" in us and "window.MFDraw" in app and "squarify" not in us     # (the treemap is gone)


@pytest.mark.skipif(NODE is None, reason="node is not installed")
def test_the_rings_places_sizes_order_and_others():
    script = """
const D = require(process.argv[1]);
const rows = Array.from({ length: 20 }, (_, i) => ({ id: "g" + i, gross_usd: 100 - i, net_usd: i % 2 ? 1 : -1, members: 2, traded: 2 }));
const top = D.topN(rows, 15), all16 = D.topN(rows.slice(0, 16), 15), P = D.ring(4, 100, 100, 50, 40);
console.log(JSON.stringify({
  n: top.length, last: top[15], all16: all16.length,
  ring: P.map((p) => [Math.round(p.x), Math.round(p.y)]),
  order: D.keepOrder(["g3", "g1", "gone", "others"], ["g1", "g2", "g3", "others"]),
  r: [D.radius(0, 100, 6, 30), D.radius(100, 100, 6, 30), D.radius(25, 100, 6, 30)],
  col: [D.color(null, "inflow"), D.color(1.2, "inflow"), D.color(-1, "outflow"), D.color(0.1, "neutral")],
}));
"""
    out = subprocess.run([NODE, "-e", script, str(STATIC / "flowdraw.js")], capture_output=True, text=True, timeout=60)
    assert out.returncode == 0, out.stderr
    j = json.loads(out.stdout)
    assert j["n"] == 16 and j["last"]["id"] == "others" and j["last"]["others"] == 5          # (15 and the rest summed)
    assert j["last"]["gross_usd"] == sum(100 - i for i in range(15, 20)) and j["last"]["members"] == 10
    assert j["last"]["flow_z"] is None and j["all16"] == 16                                 # (16: no "others" for one)
    assert j["ring"] == [[100, 60], [150, 100], [100, 140], [50, 100]]                       # (the first at the top, clockwise)
    assert j["order"] == ["g3", "g1", "g2", "others"]                                        # (kept, new after, "others" last)
    assert j["r"] == [6, 30, 18]                                                             # (area by the dollars)
    assert j["col"] == ["#8b97a8", "#22d38a", "#ff4d6d", "#8b97a8"]
