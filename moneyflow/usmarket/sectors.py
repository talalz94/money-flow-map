"""Sectors without a contact: when the GICS classification from Wikipedia is not there (no `[us_market] contact`,
which Wikimedia asks automated clients for; or Wikipedia refusing), each stock's sector comes from

  1. the SPDR sector funds' daily holdings (State Street Global Advisors' public files, 11 small downloads a week;
     the S&P 500's members by their GICS sector; runtime only: data/cache/us/ssga.json), else
  2. its Finnhub industry (its profile, which the cap weights fetch anyway), placed in a sector by the crosswalk
     below, our own (approximate),

and below each sector its stocks grouped by their Finnhub industry (approximate). The 11 sector names are GICS's,
public; no company's classification is in the repo."""
from __future__ import annotations

import io
import re
import zipfile
import xml.etree.ElementTree as ET

SECTOR_NAMES = {"10": "Energy", "15": "Materials", "20": "Industrials", "25": "Consumer Discretionary",
                "30": "Consumer Staples", "35": "Health Care", "40": "Financials", "45": "Information Technology",
                "50": "Communication Services", "55": "Utilities", "60": "Real Estate"}
SSGA_FUNDS = {"XLE": "10", "XLB": "15", "XLI": "20", "XLY": "25", "XLP": "30", "XLV": "35", "XLF": "40", "XLK": "45",
              "XLC": "50", "XLU": "55", "XLRE": "60"}
SSGA_URL = ("https://www.ssga.com/us/en/intermediary/etfs/library-content/products/fund-data/etfs/us/"
            "holdings-daily-us-en-{fund}.xlsx")
NOTICE = "Sector membership without a contact: SPDR sector funds' holdings (State Street Global Advisors), approximate"

# Finnhub's industry -> the GICS sector most of its stocks are in (our own crosswalk; checked against the GICS of
# the S&P 400 and 600: see the README)
FINNHUB_SECTOR = {
    "Energy": "10",
    "Metals & Mining": "15", "Chemicals": "15", "Packaging": "15",
    "Machinery": "20", "Electrical Equipment": "20", "Aerospace & Defense": "20", "Construction": "20",
    "Professional Services": "20", "Building": "20", "Road & Rail": "20", "Commercial Services & Supplies": "20",
    "Trading Companies & Distributors": "20", "Airlines": "20", "Logistics & Transportation": "20",
    "Industrial Conglomerates": "20", "Marine": "20",
    "Retail": "25", "Hotels, Restaurants & Leisure": "25", "Textiles, Apparel & Luxury Goods": "25",
    "Automobiles": "25", "Diversified Consumer Services": "25", "Auto Components": "25", "Leisure Products": "25",
    "Distributors": "25",
    "Consumer products": "30", "Food Products": "30", "Beverages": "30", "Tobacco": "30",
    "Biotechnology": "35", "Health Care": "35", "Pharmaceuticals": "35", "Life Sciences Tools & Services": "35",
    "Financial Services": "40", "Banking": "40", "Insurance": "40",
    "Technology": "45", "Semiconductors": "45", "Communications": "45",
    "Media": "50", "Telecommunication": "50",
    "Utilities": "55",
    "Real Estate": "60",
}
# What a contact would add, measured once on cached data (no request): the 1,500 stocks of 2 Dec 2026 classified
# without one and with GICS from Wikipedia (its S&P lists, then the peers' vote and Finnhub's industry for the rest).
# [share of stocks, share of dollars traded] (aggregates only: no company's classification).
CONTACT_DIFF = {
    "measured": "2026-12-02", "stocks": 1500,
    "with_contact": {"sector": [0.997, 0.999], "industry_group": [0.989, 0.997], "industry": [0.821, 0.915],
                     "sub_industry": [0.819, 0.915], "from_the_sp_lists": [0.699, 0.796]},
    "without_contact": {"sector": [0.998, 1.0], "sector_from_the_funds": [0.334, 0.710]},
    "sector_agreement_with_gics": [0.962, 0.991],
    "finnhub_groups_in_one_gics_industry": [0.740, 0.728],
}
CONTACT_DIFF_TEXT = ("Measured on 2 Dec 2026 (1,500 stocks): these sectors match GICS for 96% of the stocks (99% of the "
                     "dollars); a contact would add GICS's industry groups, industries and sub-industries (to the "
                     "sub-industry for 82% of the stocks, 92% of the dollars).")
INDUSTRIES = sorted(FINNHUB_SECTOR)                   # (each one's group code: its sector, then 10 + its index)


def industry_code(sector: str, industry: str | None) -> str:
    """A stock's group code below its sector: the sector's two digits and its Finnhub industry's (99: one the
    crosswalk does not know, or none)."""
    j = INDUSTRIES.index(industry) + 10 if industry in FINNHUB_SECTOR else 99
    return f"{sector}{j:02d}"


def parse_xlsx(data: bytes) -> list[str]:
    """The tickers of a fund's holdings file (the sheet's 'Ticker' column, under its header row)."""
    ns = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"
    z = zipfile.ZipFile(io.BytesIO(data))
    shared = []
    if "xl/sharedStrings.xml" in z.namelist():
        for si in ET.fromstring(z.read("xl/sharedStrings.xml")).iter(ns + "si"):
            shared.append("".join(t.text or "" for t in si.iter(ns + "t")))
    sheets = sorted(n for n in z.namelist() if re.fullmatch(r"xl/worksheets/sheet\d+\.xml", n))
    if not sheets:
        return []
    rows = []
    for row in ET.fromstring(z.read(sheets[0])).iter(ns + "row"):
        vals = []
        for c in row.iter(ns + "c"):
            v, t = c.find(ns + "v"), c.get("t")
            if t == "s" and v is not None:
                vals.append(shared[int(v.text)])
            elif t == "inlineStr":
                vals.append("".join(x.text or "" for x in c.iter(ns + "t")))
            else:
                vals.append(v.text if v is not None else "")
        rows.append(vals)
    head = next((i for i, r in enumerate(rows) if any((x or "").strip().lower() == "ticker" for x in r)), None)
    if head is None:
        return []
    col = [(x or "").strip().lower() for x in rows[head]].index("ticker")
    out = []
    for r in rows[head + 1:]:
        t = (r[col] if col < len(r) else "") or ""
        t = t.strip().upper()
        if re.fullmatch(r"[A-Z][A-Z0-9.\-]{0,7}", t):           # (not the cash lines: 'CASH_USD', '-')
            out.append(t.replace("-", "."))
    return out


async def fetch_members(session, user_agent: str = "moneyflow/1.0") -> dict[str, str]:
    """{symbol: sector code} from the 11 funds' holdings files (11 requests). Raises on a failed download."""
    import aiohttp
    out: dict[str, str] = {}
    for fund, code in SSGA_FUNDS.items():
        async with session.get(SSGA_URL.format(fund=fund.lower()), headers={"User-Agent": user_agent},
                               timeout=aiohttp.ClientTimeout(total=30)) as r:
            r.raise_for_status()
            data = await r.read()
        tickers = parse_xlsx(data)
        if not tickers:
            raise ValueError(f"{fund}: no tickers in its holdings file")
        for t in tickers:
            out.setdefault(t, code)
    return out


def taxonomy(symbols: list[str], members: dict[str, str], profiles: dict[str, dict]) -> dict:
    """The taxonomy without GICS (taxonomy.py's shape): the 11 sectors, below each its Finnhub industries; each stock
    in its SPDR fund's sector (exact at the sector) or, else, its industry's sector by the crosswalk (approximate),
    in its industry's group (approximate)."""
    tree = dict(SECTOR_NAMES)
    stocks = {}
    for s in symbols:
        ind = ((profiles.get(s) or {}).get("industry") or None)
        sec = members.get(s) or FINNHUB_SECTOR.get(ind or "")
        if not sec:
            continue
        code = industry_code(sec, ind)
        tree.setdefault(code, ind if ind in FINNHUB_SECTOR else "Other")
        stocks[s] = {"code": code, "source": "ssga" if s in members else "finnhub_sector", "index": None,
                     "approx": True, "sector_exact": s in members}
    return {"tree": tree, "stocks": stocks, "fallback": True,
            "quality": {"ssga": sum(1 for v in stocks.values() if v["source"] == "ssga"),
                        "finnhub_sector": sum(1 for v in stocks.values() if v["source"] == "finnhub_sector")}}
