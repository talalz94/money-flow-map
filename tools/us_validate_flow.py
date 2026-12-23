"""BVC against the tick rule, on recorded IEX trades (the US stocks view's Phase 4 check).

    python tools/us_validate_flow.py data/recorded.jsonl.gz [--symbols SPY,QQQ] [--bucket 300]

How well the view's net buying pressure (bulk-volume classification of 5-minute buckets: dollars x (2 Phi(r /
sigma5) - 1)) agrees with a trade-by-trade classification of the same trades. Reads Alpaca's trade messages
("T": "t") from a recording made with tools/record.py (the map's IEX stream: its ETFs), and per symbol and bucket:
  tick rule  each trade's dollars signed by its price against the last different price (up: bought, down: sold)
  BVC        the bucket's dollars x (2 Phi(r / sigma5) - 1), r the log return from its first trade to its last,
             sigma5 the RMS of the symbol's bucket returns in the recording (the view uses each stock's history)
Prints, per symbol and overall, the correlation of the two (as phi = net / dollars) and how often their signs agree.
(The view's net is this BVC at bvc.NET_SIZE: a constant factor changes neither figure.)
Offline: no keys, no requests; recordings are raw provider data, kept local (never committed). On whole sessions of
SIP trades and quotes, with the size of the net too: python -m moneyflow.usmarket tape."""
from __future__ import annotations

import argparse
import gzip
import json
import math
import sys
from collections import defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from moneyflow import clock  # noqa: E402
from moneyflow.usmarket import bvc  # noqa: E402


def trades(path: Path, symbols: set[str] | None = None) -> dict[str, list[tuple[float, float, float]]]:
    """{symbol: [(time, price, size)]} of the recording's Alpaca trades, in time order."""
    out = defaultdict(list)
    with gzip.open(path, "rt", encoding="utf-8") as fh:
        for line in fh:
            try:
                rec = json.loads(line)
            except ValueError:
                continue
            if rec.get("c") != "alpaca":
                continue
            try:
                msgs = json.loads(rec.get("d") or "[]")
            except ValueError:
                continue
            for m in msgs if isinstance(msgs, list) else [msgs]:
                if not isinstance(m, dict) or m.get("T") != "t":
                    continue
                s = m.get("S")
                if not s or (symbols and s not in symbols):
                    continue
                try:
                    out[s].append((clock.parse_iso(m["t"]), float(m["p"]), float(m["s"])))
                except (KeyError, TypeError, ValueError):
                    continue
    for s in out:
        out[s].sort()
    return dict(out)


def buckets(tr: list[tuple[float, float, float]], step: float = 300.0) -> list[dict]:
    """Per bucket: dollars, the first and last price, and the tick rule's signed dollars."""
    out, cur, key, last_diff, sign = [], None, None, None, 0
    for t, p, sz in tr:
        k = int(t // step)
        if k != key:
            if cur:
                out.append(cur)
            cur, key = {"k": k, "dollars": 0.0, "first": p, "last": p, "tick": 0.0}, k
        if last_diff is not None and p != last_diff:
            sign = 1 if p > last_diff else -1
        if last_diff is None or p != last_diff:
            last_diff = p
        d = p * sz
        cur["dollars"] += d
        cur["last"] = p
        cur["tick"] += sign * d
    if cur:
        out.append(cur)
    return out


def compare(bs: list[dict]) -> dict:
    """BVC against the tick rule over a symbol's buckets: their phi's correlation and sign agreement."""
    rets = [math.log(b["last"] / b["first"]) for b in bs if b["first"] > 0 and b["last"] > 0]
    sig = math.sqrt(sum(r * r for r in rets) / len(rets)) if rets else 0.0
    pairs = []
    for b in bs:
        if b["dollars"] <= 0 or b["first"] <= 0:
            continue
        r = math.log(b["last"] / b["first"])
        net = bvc.net_flow(b["dollars"], r, sig) if sig > 0 else 0.0
        pairs.append((net / b["dollars"], b["tick"] / b["dollars"]))
    both = [(a, c) for a, c in pairs if a != 0 and c != 0]
    agree = sum(1 for a, c in both if (a > 0) == (c > 0)) / len(both) if both else None
    return {"buckets": len(pairs), "sigma5": sig, "corr": _corr(pairs), "sign_agreement": agree}


def _corr(pairs: list[tuple[float, float]]) -> float | None:
    if len(pairs) < 3:
        return None
    xs, ys = [p[0] for p in pairs], [p[1] for p in pairs]
    mx, my = sum(xs) / len(xs), sum(ys) / len(ys)
    sxx = sum((x - mx) ** 2 for x in xs)
    syy = sum((y - my) ** 2 for y in ys)
    if sxx <= 0 or syy <= 0:
        return None
    return sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / math.sqrt(sxx * syy)


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("recording", type=Path)
    p.add_argument("--symbols", help="comma-separated (default: every symbol with trades)")
    p.add_argument("--bucket", type=float, default=300.0, help="the bucket in seconds (default 300)")
    a = p.parse_args(argv)
    if not a.recording.exists():
        print(f"no recording at {a.recording} (make one with tools/record.py)", file=sys.stderr)
        return 2
    syms = {s.strip().upper() for s in a.symbols.split(",")} if a.symbols else None
    tr = trades(a.recording, syms)
    if not tr:
        print("no trades in the recording", file=sys.stderr)
        return 1
    pooled = []
    print(f"{'symbol':8s} {'buckets':>7s} {'corr':>6s} {'signs':>6s}")
    for s in sorted(tr):
        bs = buckets(tr[s], a.bucket)
        c = compare(bs)
        pooled.append((s, c))
        corr = "—" if c["corr"] is None else format(c["corr"], "+.2f")
        signs = "—" if c["sign_agreement"] is None else format(c["sign_agreement"] * 100, ".0f") + "%"
        print(f"{s:8s} {c['buckets']:7d} {corr:>6s} {signs:>6s}")
    n = sum(c["buckets"] for _, c in pooled)
    ag = [c["sign_agreement"] for _, c in pooled if c["sign_agreement"] is not None]
    print(f"overall: {n} buckets over {len(pooled)} symbols; sign agreement {sum(ag) / len(ag) * 100:.0f}% (mean of symbols)"
          if ag else f"overall: {n} buckets")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
