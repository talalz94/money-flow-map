"""SEC industry codes (a Phase 4 option, off by default): a generic sector for the stocks no other rung places, from
the SIC code SEC's filings carry. It runs only when you set [us_market] sec_user_agent (your contact, which SEC's
fair-access policy asks of automated clients and which is sent to sec.gov) and add "sec_sic" to [us_market]
classification. SEC's data is public domain; the SIC -> sector table below is committed (generic, sector level
only: marked approx.). At most 5 requests a second (SEC allows 10), cached a month in data/cache/us/sec.json."""
from __future__ import annotations

TICKERS = "https://www.sec.gov/files/company_tickers.json"
SUBMISSIONS = "https://data.sec.gov/submissions/CIK{cik:010d}.json"
PACE_S = 0.2

# SIC code ranges -> a GICS-style sector (10 Energy, 15 Materials, 20 Industrials, 25 Consumer Discretionary,
# 30 Consumer Staples, 35 Health Care, 40 Financials, 45 Information Technology, 50 Communication Services,
# 55 Utilities, 60 Real Estate); the first range that holds a code decides (the narrow ones come first)
_TABLE = [
    (2830, 2836, "35"), (3570, 3579, "45"), (3661, 3679, "45"), (3711, 3716, "25"), (3720, 3729, "20"),
    (3840, 3851, "35"), (4812, 4813, "50"), (4830, 4841, "50"), (5411, 5499, "30"), (5912, 5912, "30"),
    (6500, 6553, "60"), (6798, 6798, "60"), (7370, 7379, "45"), (7810, 7829, "50"), (7011, 7011, "25"),
    (8000, 8099, "35"), (8731, 8734, "35"),
    (100, 999, "30"), (1000, 1099, "15"), (1200, 1399, "10"), (1400, 1499, "15"), (1500, 1799, "20"),
    (2000, 2199, "30"), (2200, 2399, "25"), (2400, 2499, "15"), (2500, 2599, "25"), (2600, 2699, "15"),
    (2700, 2799, "50"), (2800, 2899, "15"), (2900, 2999, "10"), (3000, 3099, "15"), (3100, 3199, "25"),
    (3200, 3399, "15"), (3400, 3599, "20"), (3600, 3699, "45"), (3700, 3799, "20"), (3800, 3899, "45"),
    (3900, 3999, "25"), (4000, 4799, "20"), (4800, 4899, "50"), (4900, 4999, "55"), (5000, 5199, "20"),
    (5200, 5999, "25"), (6000, 6499, "40"), (6700, 6799, "40"), (7000, 7099, "25"), (7200, 7299, "25"),
    (7300, 7399, "20"), (7500, 7599, "25"), (7800, 7999, "25"), (8100, 8999, "20"),
]


def sector_of_sic(sic) -> str | None:
    """The sector a SIC code belongs to (None for an unknown one)."""
    try:
        s = int(sic)
    except (TypeError, ValueError):
        return None
    for lo, hi, sec in _TABLE:
        if lo <= s <= hi:
            return sec
    return None


def ciks_of(tickers_json: dict) -> dict[str, int]:
    """company_tickers.json -> {ticker in Alpaca's form (BRK.B): CIK}."""
    out = {}
    for row in (tickers_json or {}).values():
        try:
            out[str(row["ticker"]).upper().replace("-", ".")] = int(row["cik_str"])
        except (KeyError, TypeError, ValueError):
            continue
    return out


async def get_json(session, url: str, user_agent: str, timeout: float = 20.0):
    import aiohttp
    async with session.get(url, headers={"User-Agent": user_agent, "Accept": "application/json"},
                           timeout=aiohttp.ClientTimeout(total=timeout)) as r:
        if r.status == 404:
            return None
        r.raise_for_status()
        return await r.json(content_type=None)
