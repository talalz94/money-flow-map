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
