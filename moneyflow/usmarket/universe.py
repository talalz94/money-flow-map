"""The universe's candidates: Nasdaq Trader's daily symbol directory (nasdaqlisted.txt, otherlisted.txt; keyless,
two files a day), parsed and filtered. Pure: the text in, the candidates out (sources/reference.py fetches).

Kept: common stocks and ADRs ("American Depositary Shares"). Dropped: test issues, ETFs (their own layer),
warrants, units, rights, preferreds (and their depositary shares), notes and debentures, by the directory's
own flags, the symbol's special characters and the security name. Symbols are Alpaca's form (BRK.B)."""
from __future__ import annotations

import re

NASDAQ_FILE, OTHER_FILE = "nasdaqlisted.txt", "otherlisted.txt"
EXCHANGES = {"Q": "Nasdaq", "N": "NYSE", "A": "NYSE American", "P": "NYSE Arca", "Z": "Cboe BZX", "V": "IEX"}
_NOT_STOCK = re.compile(r"\b(warrants?|units?|rights?|preferred|preference|notes?|debentures?|bonds?|"
                        r"trust preferred|capital securities|subordinated)\b", re.I)
_SPECIAL = set("$^+=#*!~")          # (preferreds, rights, warrants, units, when-issued: by the directory's symbols)


def _rows(text: str) -> tuple[list[str], list[list[str]]]:
    lines = [ln.strip("\r") for ln in (text or "").splitlines() if ln.strip()]
    if not lines:
        return [], []
    head = lines[0].split("|")
    rows = [ln.split("|") for ln in lines[1:] if not ln.startswith("File Creation Time")]
    return head, [r for r in rows if len(r) == len(head)]


def parse(nasdaq_text: str, other_text: str) -> list[dict]:
    """[{symbol, name, exchange}] of the common stocks and ADRs in the two directory files, sorted by symbol."""
    out: dict[str, dict] = {}
    head, rows = _rows(nasdaq_text)
    if head:
        ix = {h: i for i, h in enumerate(head)}
        for r in rows:
            sym, name = r[ix["Symbol"]].strip(), r[ix["Security Name"]].strip()
            etf = "ETF" in ix and r[ix["ETF"]] == "Y"
            if r[ix["Test Issue"]] == "Y" or etf:
                continue
            if _is_stock(sym, name):
                out[sym] = {"symbol": sym, "name": name, "exchange": "Nasdaq"}
    head, rows = _rows(other_text)
    if head:
        ix = {h: i for i, h in enumerate(head)}
        for r in rows:
            sym, name = r[ix["ACT Symbol"]].strip(), r[ix["Security Name"]].strip()
            if r[ix["Test Issue"]] == "Y" or r[ix["ETF"]] == "Y":
                continue
            if _is_stock(sym, name) and sym not in out:
                out[sym] = {"symbol": sym, "name": name, "exchange": EXCHANGES.get(r[ix["Exchange"]], r[ix["Exchange"]])}
    return [out[s] for s in sorted(out)]


def _is_stock(sym: str, name: str) -> bool:
    if not sym or any(c in _SPECIAL for c in sym):
        return False
    return not _NOT_STOCK.search(name)


# ── ranking and selection ────────────────────────────────────────────────────────────────────────
MIN_SESSIONS = 5                        # a new listing joins after 5 sessions (flagged new)


def dollar_volumes(daily: dict[str, list[dict]], days: int = 20) -> dict[str, dict]:
    """Per symbol, from its daily bars (oldest first): the median and mean dollars traded over the last `days`
    sessions (v x vw), its last close and its number of sessions."""
    out = {}
    for sym, bars in daily.items():
        last = bars[-days:]
        if not last:
            continue
        dv = sorted(b["v"] * b["vw"] for b in last)
        n = len(dv)
        med = dv[n // 2] if n % 2 else 0.5 * (dv[n // 2 - 1] + dv[n // 2])
        out[sym] = {"median_usd": med, "adv20": sum(dv) / n, "prev_close": last[-1]["c"], "sessions": len(bars)}
    return out


def select(ranked: dict[str, dict], n: int, always: set[str], previous: dict | None = None) -> dict:
    """{"symbols": [...], "strikes": {sym: k}, "new": [...]}: the top `n` by median dollars traded plus `always`;
    a stock already in keeps its place until it ranks past 1.25 n on two checks running."""
    prev = set((previous or {}).get("symbols") or [])
    strikes = dict((previous or {}).get("strikes") or {})
    order = sorted((s for s, r in ranked.items() if r["sessions"] >= MIN_SESSIONS), key=lambda s: -ranked[s]["median_usd"])
    rank = {s: i + 1 for i, s in enumerate(order)}
    keep = set(order[:n]) | {s for s in always if s in ranked}
    for s in prev:
        r = rank.get(s)
        if r is not None and r <= int(1.25 * n):
            strikes.pop(s, None)
            keep.add(s)
        elif s in ranked:
            strikes[s] = strikes.get(s, 0) + 1
            if strikes[s] < 2:
                keep.add(s)
    for s in list(strikes):
        if s not in keep:
            strikes.pop(s, None)
    new = sorted(s for s in keep if ranked.get(s, {}).get("sessions", 99) < 20)
    return {"symbols": sorted(keep), "strikes": {s: k for s, k in strikes.items() if s in keep}, "new": new}
