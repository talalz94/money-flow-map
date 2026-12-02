"""How another app reads the US stocks view (turn it on with [us_market] enabled = true, then start the service:
python -m moneyflow run).

    python examples/us_client.py              # one REST read: sectors, rotation, the week's movers
    python examples/us_client.py --stream     # live updates over the WebSocket (Ctrl+C to stop)
    python examples/us_client.py --files      # the daily export file (data/cache/us/exports)

Figures are derived: net buying pressure is an estimate (every trade has a buyer and a seller), not cash in or out.
"""
import asyncio
import csv
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from moneyflow.client import MoneyFlowClient  # noqa: E402

BASE = "http://127.0.0.1:8765"


def one_read(c: MoneyFlowClient) -> list[str]:
    out = []
    snap = c.us.snapshot(tf="today", level="sector", fields="core")
    m = snap["market"]
    out.append(f"{snap['window']['label']}: ${m['gross_usd'] / 1e9:.1f}B traded, net {m['net_usd'] / 1e9:+.2f}B (est.)")
    for g in snap["groups"]:
        fz = "—" if g.get("flow_z") is None else f"{g['flow_z']:+.1f}σ"
        out.append(f"  {g['name'][:30]:30s} ${g['gross_usd'] / 1e9:7.1f}B  net {g['net_usd'] / 1e6:+9.0f}M  flow z {fz}")
    names = {g["id"]: g["name"] for g in snap["groups"]}
    for e in snap.get("edges") or []:
        out.append(f"  rotation {names.get(e['from'], e['from'])} -> {names.get(e['to'], e['to'])} "
                   f"({e['weight']:.2f}, {'flow-confirmed' if e['flow_confirmed'] else 'price only'})")
    mv = c.us.movers(tf="1w", by="net", level="industry", n=3)
    for side in ("top", "bottom"):
        for r in mv[side]:
            out.append(f"  week's {side}: {r['name']} net {r['net_usd'] / 1e6:+.0f}M")
    return out


async def stream(c: MoneyFlowClient, limit: int | None = None) -> list[str]:
    out = []
    async for snap in c.us.stream("snapshot", tf="today", level="sector", fields="core"):
        m = snap["market"]
        line = f"{snap['generated_at']} {snap['window']['label']}: net {m['net_usd'] / 1e9:+.2f}B (est.)"
        print(line, flush=True)
        out.append(line)
        if limit and len(out) >= limit:
            return out
    return out


def files(data_dir: Path) -> list[str]:
    f = data_dir / "cache" / "us" / "exports" / "groups_daily.csv"
    if not f.exists():
        return [f"no export yet: {f}"]
    with open(f, encoding="utf-8") as fh:
        rows = [r for r in csv.DictReader(fh) if r["level"] == "sector"]
    last = max(r["date"] for r in rows) if rows else None
    return [f"{r['date']} {r['name']}: ${float(r['gross_usd']) / 1e9:.1f}B, net {float(r['net_usd']) / 1e6:+.0f}M"
            for r in rows if r["date"] == last]


if __name__ == "__main__":
    client = MoneyFlowClient(BASE)
    if "--stream" in sys.argv:
        try:
            asyncio.run(stream(client))
        except KeyboardInterrupt:
            pass
    elif "--files" in sys.argv:
        print("\n".join(files(Path(__file__).resolve().parents[1] / "data")))
    else:
        print("\n".join(one_read(client)))
