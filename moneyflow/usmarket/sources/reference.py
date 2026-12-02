"""Reference data the US view fetches at runtime (keyless): Nasdaq Trader's symbol directory. Nothing fetched
here is committed: it lives in the git-ignored data folder."""
from __future__ import annotations

NASDAQ_TRADER = "https://www.nasdaqtrader.com/dynamic/SymDir/"
USER_AGENT = "moneyflow/1.0"


async def directory(session, timeout: float = 30.0) -> tuple[str, str]:
    """The two directory files' text: (nasdaqlisted.txt, otherlisted.txt)."""
    import aiohttp
    out = []
    for name in ("nasdaqlisted.txt", "otherlisted.txt"):
        async with session.get(NASDAQ_TRADER + name, headers={"User-Agent": USER_AGENT},
                               timeout=aiohttp.ClientTimeout(total=timeout)) as r:
            r.raise_for_status()
            out.append(await r.text())
    return out[0], out[1]
