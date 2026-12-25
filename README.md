# Money Flow Map

A real-time, **heuristic** read of where money is moving across markets right now: stocks, bonds,
the dollar, gold, silver, oil, Bitcoin, Ether and stablecoins, plus whichever **single large-cap
stock** is moving most unusually at that moment (if any). It runs as **one
lightweight Python process** that listens to free, low-latency public data feeds. It serves the
read as a **local JSON API** (REST, WebSocket, SSE, webhooks) for other apps, plus an
**optional dashboard**.

![dashboard](docs/dashboard.jpg)

> **Heuristic, not fact.** Prices are public; *flows between assets are inferred* from
> simultaneous opposite moves. Nobody can see where each dollar actually goes. Nothing here is
> advice, and nothing here can place an order: it uses market data only.

---

## Contents
1. [Quick start](#1-quick-start)
2. [What it shows](#2-what-it-shows)
3. [How the flows are computed](#3-how-the-flows-are-computed)
    - [The US stocks view](#310-the-us-stocks-view)
4. [Sources, measured latency, terms](#4-sources-measured-latency-terms)
5. [Keys and configuration](#5-keys-and-configuration)
6. [Connecting other apps (API)](#6-connecting-other-apps-api)
7. [The dashboard](#7-the-dashboard)
8. [Performance](#8-performance)
9. [Recovery after sleep or network loss](#9-recovery-after-sleep-or-network-loss)
10. [Tests and tools](#10-tests-and-tools)
11. [Limits: what is real-time and what is not](#11-limits-what-is-real-time-and-what-is-not)
    - [Known limitations](#known-limitations)
12. [Project layout](#12-project-layout)
13. [License](#13-license)

---

## 1. Quick start

```powershell
.\start.ps1
```
Or double-click **`start.bat`**. This finds Python 3.11+, installs `aiohttp` only if it is
missing, starts the service and opens the dashboard at <http://127.0.0.1:8765/>. Stop it with
Ctrl+C or by closing the window.

**It does not keep running in the background.** It stops by itself **5 minutes after the last
dashboard tab (or app) disconnects**, and also 5 minutes after a start if nobody opens it. A page
refresh is fine; the 5 minutes are there for that. Stopping is clean: the feeds stop, the port is
freed, the history cache is saved, open dashboard tabs and apps are told the service is going away,
and the process exits, within 2 s of Ctrl+C with a tab or an app connected (the port is free
during the save, so `start.bat` works again at once; a second Ctrl+C meanwhile waits for the save).
Closing the window, logging off or shutting Windows down saves the cache first, then Windows ends
the process (Windows allows a closing window about 4.5 s; the save takes about half a second, and
1-1.5 s with every core busy: see section 9). The log says why ("no dashboard
tab or app connected for 5 minutes: stopping"). Nothing restarts it: there is no scheduled task, startup
entry, service or watchdog. Start it again with `start.bat` when you want it.

- An app using the API keeps it alive: an open WebSocket/SSE stream, or any request (or webhook
  delivery) within the 5 minutes.
- A dashboard tab that is only minimized or in the background still counts as a viewer, so close
  the tab (or the browser) to let it stop.
- To keep it always on: `.\start.ps1 -StayRunning`, `python -m moneyflow run --stay-running`, or
  `idle_shutdown_minutes = 0` under `[server]` in `moneyflow.local.toml`. Another delay:
  `idle_shutdown_minutes = 15` or `--idle-minutes 15`.
- A webhook-only setup (nothing reads the API) should use the always-on option. Webhooks fire only
  on events, so the service could otherwise stop between them.

```powershell
.\start.ps1 -NoDashboard        # API only (headless)
.\start.ps1 -StayRunning        # do not stop when unused
python -m moneyflow run --no-dashboard --port 8800
python -m moneyflow read --tf 1h # print the current read in the terminal
python -m moneyflow keys         # which API keys were found (values are never shown)
python tools/selftest.py         # check a RUNNING service end to end (about 270 checks)
python -m moneyflow check        # measure every source's latency (with the service stopped)
```

What to expect:
- **First start:** about 20-30 s to download 35 days of 5-minute history (measured: 22 s, and 26 s on 25 Nov).
  Binance's request budget is shared by every program on your internet connection. If others use
  it in the same minute, the service pauses until the next minute rather than use more than half of
  it, and the log says so (one first start next to a second copy took 81 s).
- **Later starts:** about 7-25 s, because history is cached in `data/` and only the missing tail is downloaded (measured: 7-21 s).
- **While loading:** nodes show **WARMING UP** until their volatility history is in.

Requirements: Windows (also works on macOS/Linux), Python 3.11+ (developed on 3.13),
`aiohttp`. `orjson` and `psutil` are used when installed. `tzdata` provides the time zones on
Windows. Everything is in `requirements.txt`.

---

## 2. What it shows

| Element | Meaning |
|---|---|
| **Node** (sphere) | An asset. **Green glow = inflow** (bid), **red = outflow** (offered), grey = no clear move. Glow strength grows with the size of the move. |
| **σ** under a node | The window's move divided by that asset's **typical move for the same window** (its z-score). +2σ is an unusually strong rise for *that* asset; it lets bonds, coins and indices be compared. |
| **%** under a node | The plain percent change over the window. |
| **Sparkline** | The path of the move over the window. |
| **Badge** (e.g. `BNC-F* 144ms · 0.4s`) | The data source, its **median latency** (exchange timestamp to receipt) and the **age of its newest data**. Green = live, amber = delayed, grey = market closed, red = stale. `*` = a proxy (e.g. a perpetual standing in for the ETF). |
| **Curved edge with moving dots** | An **inferred** flow from an outflow asset to an inflow asset in the same window. Thicker means stronger. Hover over an asset to see its arrows, or, if it has none, why not (for example "it moved −0.4σ, inside ±0.5σ, too small to count"). |
| **Notable stock** (right of the map) | The large-cap US stock whose move is most unusual in the window, with why it was picked (section 3.8). It changes with the window and the moment; when no stock clears the threshold the spot shows "none stands out now". |
| **The Fed** (centre) | Days to the next FOMC rate decision. |
| **1H / TODAY / 1W / 1M** | The window: the last 60 minutes; since **17:00 New York** yesterday (the global trading-day roll of FX and futures, for every asset; the US regular session closes at 16:00); the last 7 days; the last 30 days (section 3.9). |
| **Risk-on / risk-off meter** | A −100…+100 composite of documented components (section 3). |
| **FEAR · VIX** | The VIX level. It is licensed and **15 minutes delayed**, and is labelled so. Beside it is a live 24/7 proxy, the UVXY perpetual. |
| **DOLLAR · DXY** | The ICE Dollar Index formula, computed live from six FX pairs. |
| **US 10Y YIELD** | FRED's daily close, with the date shown, plus the live TLT move as a hint. |
| **BTC LEVERAGE** | Bitcoin perpetual funding (per year) and the change in open interest over the window. |
| **Next Fed rate decision** | A countdown, shown in New York time and in your local time (this PC's time zone, or `local_timezone` in the config), plus the next high-impact releases. |
| **What the flow says** | Rule-based sentences. Each sentence carries the id of the rule that produced it (hover to see it). |
| **Strongest flows** | The top inferred edges with weight and correlation ρ. |
| **News wire** | Headlines from several feeds, newest first. Each shows its source and how long ago it was published. |
| **Status strip** | Every connector with its state, median latency and message rate. |
| **Footer** | Connection state, and "This program stops by itself 5 min after the last viewer leaves" (section 1). If the page loses the service for good it says the service may have stopped and to start it again with `start.bat`. |

Every asset reports one of these statuses:

| Status | Meaning |
|---|---|
| `live` | Receiving live data. |
| `delayed` | The source is delayed by design (the VIX level). |
| `closed` | Its market is shut. For an ETF: its regular session, the only one the map reads (an extended or night price is a separate, display-only reading: section 4.1). |
| `stale` | Its market is open but the feed has been silent too long: 2 min for most feeds, 10 min for IEX ETFs, which can go minutes between trades on that one exchange. A price loaded from the history cache also counts as stale until the first live message arrives. |
| `warming_up` | Not enough history for σ. A brand-new listing carries `history_from` instead. |
| `no_data` | Nothing received. |

**Delayed, cached or closed data is never shown as live.**

---

## 3. How the flows are computed

All maths is in `moneyflow/stats.py`, `moneyflow/flow.py` and `moneyflow/narrative.py`, and it is
unit-tested.

### 3.1 Price series
Every instrument keeps fixed-memory ring buffers:
- 1-minute closes for 1 day;
- 5-minute closes for 35 days;
- 5-minute traded volume, including the taker-buy part where the venue reports it.

The live price updates every tick. A step's `live` flag records whether that instrument's market
was open. History is seeded at start-up from REST and cached on disk.

### 3.2 The z-score (σ)
`z = log return over the window / σ`, where σ is the asset's **own typical move for that same kind
of window, on the days its market trades**:

| Window | σ estimated from |
|---|---|
| 1H | **Same clock hour**: RMS of the 60-minute moves ending within 30 minutes of this clock time on each of the previous 20 trading days (10 days for crypto), grouped by day. The pre-market hour is judged against past pre-market hours, the opening hour against past opening hours. An hour belongs to the session of its midpoint: at 17:00 the hour 16:00-17:00 is Friday's closing hour, not Saturday's. Only hours when the market was open count. Fallback (fewer than 30 such moves, e.g. a recent listing): every 60-minute move of the last 10 days. |
| TODAY | **Same-clock σ**: RMS, over the previous 20 trading days (30 days for crypto), of the move from that day's 17:00 New York roll to the *same clock time*. At 10:00 New York it compares with 10:00 on previous days, so overnight gaps and intraday volatility patterns are handled for every asset class. In the first hour after the roll, the yardstick is the typical move of that first hour; otherwise right after 17:00 every past window would be shorter than one 5-minute step and σ would read 0. In the first 5 minutes of a session, a past day's move is read from that day's opening 5-minute step (the step before it holds the previous close: σ read 0 and z was missing until 9:35, for every ETF); 1W's start the same way. Fallback (fewer than 8 such days, e.g. a recent listing): daily realized variance from 5-minute returns, scaled to the elapsed part of the day. |
| 1W | RMS of the daily (roll-to-roll) moves on the trading days of the last 30 days, × √k, where k is the number of trading sessions in the window: 5 in a normal week, 4 in Thanksgiving week (z would otherwise be 11% too small), 7 for crypto. Sessions cut by the window's ends count by the share of their 24 hours inside. |
| 1M | RMS of the daily moves of about the last year (daily closes, section 3.9), × √k, k the trading sessions in the 30 days: 30 for crypto, 22 on weekdays, 19.7-22 for NYSE days. Fallback (fewer than 30 daily moves: a recent listing, the stablecoin share): the last 30 days' roll-to-roll moves × √k, as 1W. |

- **Trading days only.** Each series has a `calendar`:
  - `all`: crypto and the stablecoin share, every day;
  - `weekdays`: the dollar and FX, gold, silver, oil and copper (Monday to Friday sessions);
  - `us_equity`: NYSE trading days, for the indices, bonds, the VIX proxy and the notable stock.

  A trading day is the session that ends at 17:00 New York, so Sunday evening's open counts as
  Monday. The Binance perpetuals trade around the clock, but on weekends and holidays the index
  under them hardly moves. Counting those quiet hours as "typical" made σ too small, so every
  weekday move looked bigger than it was. The S&P 500's TODAY σ was 0.45% with weekends counted;
  on trading days only it is 0.53%, in line with the cash index's own weekday range (0.51-0.62%).
- **One one-off day does not set the yardstick.** If a single day's moves are more than twice the
  size of any other day's (an earnings gap, a crash day), that day counts as the next-largest one.
  SHOP's −18.3% earnings gap had more than doubled its TODAY σ (3.47% instead of 1.44%), so a −2.5σ
  morning read −1.1σ. Several big days are all kept: that is the asset's real volatility.
- **The notable-stock screen uses the same functions**, on hourly bars (section 3.8); a stock the
  map already reads is ranked on the map's own numbers.
- **RMS, not standard deviation:** the mean of short-horizon returns is about 0, and estimating it adds noise.
- **No information is not a zero move:** a market that was **shut for the whole window** gets a missing z. HYG at 3 a.m. has no "1H" move.

### 3.3 Volume confirmation (where volume exists)
- **Relative volume:** volume in the window ÷ the median volume of the same window on the previous 20 trading days. For 1W it is the previous 4 weeks; for 1M the year's earlier 30-day stretches, from daily bars (section 3.9).
- **Net taker flow (USD):** taker-buy quote volume − taker-sell quote volume, from Binance 1-minute klines. It shows how much aggressive buying versus selling hit the book.
- **IEX volume** (Alpaca) is a *sample*, about 2-3% of US volume, so only relative volume is used from it.

### 3.4 Flow edges (inferred)
For every pair with **A offered** (`z_A ≤ −θ`) and **B bid** (`z_B ≥ +θ`) in the same window:

```
weight(A→B) = sqrt(|z_A| · z_B) · (1 − ρ_AB) / 2
```
- `ρ_AB` is the correlation of A's and B's step returns **inside the window**: 1-minute steps for 1H, 5-minute for TODAY, hourly for 1W.
- A rotation looks like one asset sold while the other is bought, step by step (ρ → −1). That keeps the full weight.
- Assets that merely moved together (ρ → +1) get **no edge**.
- Unknown ρ counts as 0 (factor 0.5).
- So does the stablecoin share against BTC and ETH. The share is computed from their prices, so its correlation with them (about −1) is arithmetic, not evidence of a rotation. Such an edge shows no ρ.
- **Which edges are drawn.** First, every asset that has a qualifying edge (weight ≥ 0.3) keeps its single strongest one. Then the strongest of the rest are added, up to 16 in all and 5 per asset. Until 25 Nov 2026 the caps applied to everything, so an asset sold into the same haven as five stronger sellers lost its only arrow. That was often gold (section 10).
- Defaults: θ = 0.5σ, minimum weight 0.3, at most 16 edges and 5 per asset beyond each asset's strongest.

**An asset without an arrow** is always explained (hover over it on the map, or `no_edge` in the API):

| Code | Plain words |
|---|---|
| `neutral` | It moved less than θ (±0.5σ): too small to count as money moving in or out. |
| `no_counterpart` | It was sold (or bought), but nothing on the map moved the other way by θ or more. |
| `co_moved` | Its best partner moved in step with it (ρ > 0): moving together is not a rotation, so the weight stays under 0.3. |
| `too_weak` | Its strongest possible edge weighs under 0.3. |
| `closed`, `warming_up`, `no_data`, `not_live` | No usable move in this window (market shut all window, too little history, no data, or stale data). |

The strongest edge is the "strongest flow". It is a statement about *simultaneous opposite
moves*, not about where any particular dollar went.

### 3.5 Risk-on / risk-off composite (−100…+100)
Each component is in σ units, clipped to ±4. Weights are in the config (`[risk]`):

| Component | Formula | Weight |
|---|---|---|
| Stocks vs Treasuries | z(S&P 500) − z(TLT) | 0.25 |
| Fear | −z(UVXY perpetual, live VIX proxy) | 0.20 |
| Crypto | mean(z(BTC), z(ETH)) | 0.15 |
| Credit | z(HYG) − z(IEF) | 0.10 |
| Dollar | −z(DXY) | 0.10 |
| Stablecoin share | −z(stablecoin share of crypto) | 0.10 |
| Gold (haven demand) | −z(gold) | 0.05 |
| Tech leadership | z(Nasdaq 100) − z(S&P 500) | 0.05 |

- `S` = the weighted mean of the available components. `score = round(100 · tanh(S / 1.5))`.
- Labels, the same on both sides: ≤ −60 RISK-OFF, −59…−20 leaning risk-off, −19…+19 mixed, +20…+59
  leaning risk-on, ≥ +60 RISK-ON (the score is a whole number). The gauge's colour and the narrative's
  risk line use the same bounds (−60 read leaning while +60 read RISK-ON, and −20 read MIXED in the
  risk-off red).
- Missing inputs, such as HYG/IEF outside US hours, drop out and the weights are renormalised. `coverage` reports the live share of weight.
- Because z-scores remove scale, a leveraged or futures-based proxy (UVXY ≈ 1.5× short-term VIX futures) gives a z close to that of what it tracks.

### 3.6 Special series
- **US Dollar (DXY).** `50.14348112 · EURUSD^−0.576 · USDJPY^0.136 · GBPUSD^−0.119 · USDCAD^0.091 · USDSEK^0.042 · USDCHF^0.036`, computed on every OANDA tick from Finnhub.
  - **Validated live:** over 16 minutes and 323 timestamp-matched quotes, the computed value minus ICE's DXY (via Yahoo, 10 min delayed) was **mean +0.0007, sd 0.0024, max 0.011**, at a DXY of about 103.9.
  - The history comes from ICE's DXY itself; a gap in the legs (an outage) is filled from Yahoo's
    quotes of the six pairs, and the dollar over it from them (section 9).
- **Stablecoins (cash in crypto).** The share of total crypto market cap held in USD stablecoins:
  `S / (S + NS₀ · B(t)/B₀)`.
  - `S` is the supply from DefiLlama. `NS₀` is the non-stable cap from CoinGecko.
  - `B` is a cap-weighted basket of live Binance prices (BTC, ETH, BNB, SOL, XRP).
  - The share moves **mechanically** when crypto prices fall, even with no new money. So the hover and narrative also show the **supply change** (mints − burns), which is the real "new cash" signal.
- **US Bonds (TLT).** A *stitched* series. While US markets are open it uses TLT on IEX. Outside them it uses the TMF perpetual's index ÷ 3 (TMF is 3× TLT). At the open it snaps back to the real price, so the opening gap is real.
  - **Without an Alpaca key** there is no live TLT. The service then downloads TLT's 5-minute (60 days) and 1-minute (2 days) bars from Yahoo's chart API at start-up, so the proxy is anchored on TLT's real last close. From then on the node follows TMF ÷ 3 around the clock, and the hover says so.
  - The 1-minute series (one day) and the 5-minute series (35 days) are kept consistent: the 1-minute chain starts from the 5-minute value at a 5-minute boundary, and a gap in the proxy's data never drops its move.

### 3.7 "What the flow says"
These are deterministic rules in `narrative.py`; each bullet carries its rule id. Examples:
- **Bonds bid while stocks fall** (z ≥ 1 vs ≤ −1): "classic safety trade".
- **Stocks and bonds both sold**: "Treasuries are not working as a haven".
- **Dollar bid while stocks fall.**
- **Gold sold with stocks and crypto**: "broad liquidation".
- **Fear spike**: VIX proxy ≥ 2σ.
- **Stablecoin share up while crypto is down**: "crypto traders moving to cash", qualified by the supply change.
- **Ether lagging Bitcoin.**
- **Open interest vs price**: deleveraging, new shorts, new longs or short covering.
- **Negative funding.**
- **Oil shocks.**
- **Tech lagging.**
- **Notable stock**: the stock in the slot, its move and how unusual it is.
- **Plus:** the risk regime, the Fed countdown, the next US high-impact release, and caveats about proxies and closed markets.

### 3.8 The notable-stock slot
The fixed nodes are asset classes. A single stock is not one: on the reference map "Anthropic" was
simply the stock that stood out at that moment. So one slot (`[stocks] slots`, 0 to 5) shows **the
large-cap stock whose move is most unusual in the window**, and only when one clears the rule. It
can be a different stock in 1H, TODAY, 1W and 1M (section 3.9), and it can be empty.

- **Universe.** The configured large caps (138 S&P 100 and Nasdaq-100 names plus big ADRs, editable
  in `[stocks] universe`) that have a Binance 24/7 TradFi perpetual: **78 of them** on 25 Nov 2026.
  The API lists the other 60 (`stocks.not_listed`: MA, PG, PEP, CVX, ...). The perpetual is what
  makes the chosen stock readable around the clock, like the Nasdaq-100 and S&P 500 nodes, with no key.
- **The screen** runs every 5 minutes and is cheap. Its prices are **Binance's index of each stock**,
  the same price the stock's node reads, not the perpetual's last trade. A thin perpetual's last
  trade can sit well off the index: MDB's sat 0.6% above it at the 17:00 roll on 25 Nov.
  - one bulk request returns every index price (all 817 perpetuals, weight 10, about 25 KB compressed);
  - each stock's hourly index closes and its perpetual's hourly volume are fetched once (31 days,
    weight 5 each) and topped up hourly (weight 1 each);
  - the scans' prices are kept for the last hour and a bit, by time. Whenever they do not reach
    back to a 1H window's start (after a start, a wake, or a gap in the scans), each such stock's
    last 70 minutes of 5-minute index closes are downloaded (weight 1 each), so a 1H move starts
    from a real price, not from a line between two hourly closes. If that download fails it is
    tried again after 5, 10, ... 30 minutes; within the hour the scans cover it anyway.
  - For each window and stock:

    ```
    r     = ln(price now / price at the window start)
    σ     = the map's own estimator (section 3.2) on hourly bars, over the previous 20 NYSE trading
            days: 1H the same clock hour; TODAY the same time since 17:00 New York; 1W the daily
            moves of the last 30 days × √(sessions in the window); 1M the same daily moves ×
            √(sessions in the 30 days). A one-off day is capped.
            Read the way the node reads it at this minute: for each of the node's window ends
            (now ± 30 min for 1H), the variance is interpolated between the whole hours either side.
    z     = r / σ
    rvol  = the window's quote volume / the median of the same on previous trading days (1M: none)
    score = |z| · √clip(rvol, 0.5, 4)      (unusual volume strengthens a move, thin volume weakens it)
    ```
  - **Rule:** a stock qualifies with **|z| ≥ 2 and score ≥ 2.5**; the highest scores fill the slots.
    The API shows the five best candidates in every case, picked or not (`stocks.candidates`).
- **The chosen stock becomes a full node.** Its 35-day history and its live 1-second index price
  are loaded within seconds of the pick. Its z on the map uses the same estimator as the screen,
  on 5-minute data, and its reason text (map, hover, panel, "what the flow says") quotes the node's
  own numbers. The screen's numbers, which chose it, stay in the API (`slot.screen`). A stock no
  longer picked keeps its live feed for 2 hours (`keep_s`) in case it comes back, then it is dropped.
- **From the next screen on, a stock the map shows is ranked on the map's own numbers** (its move,
  σ and volume ratio from 5-minute data; `screen.from` = `map`): the current picks, once their
  history has no gap left by a sleep or an outage. Hourly bars cannot place where in
  an hour the variance came (the 09:30 open sits inside the 09:00-10:00 bar), so for the other
  stocks the screen's σ differs from what a node would read: within ±10% as a median at every
  clock time tested, but 0.74 to 1.21 times on single days (section 10). For the pick itself, from
  the next screen on (within 5 minutes), they are the same numbers.
- **Map and screen agree** (25 Nov 2026, during US hours, a copy without keys). The first screen
  (15:55 UTC) used hourly bars; from the next one on (16:01 UTC), the picks were ranked on the
  map's own numbers:

  | Window, stock | First screen: screen / map | Next screen: screen / map |
  |---|---|---|
  | 1H, HD | +2.90σ / +2.59σ | +2.316σ / +2.321σ |
  | TODAY, AMZN | −2.21σ / −2.20σ | −2.224σ / −2.221σ |
  | 1W, PDD | +2.48σ / +2.47σ | +2.421σ / +2.422σ |

  Before the σ round (section 10), SHOP read −1.06σ on the map against −2.95σ on the screen.
- **A 1H move can fade between two screens** (they run every 5 minutes). When the node's own move
  has shrunk below 3/4 of the move the screen picked (or turned around) **and** its |z| is under the
  rule, the slot says so instead of calling it the most unusual move, for example "NKE −0.30% in the
  last hour (−0.9σ) on 2.7× its usual volume. At the screen 2 min ago it was the most unusual move
  among 75 large caps (−0.77%, −2.4σ); the move has eased since." That holds (no flicker at the
  threshold) until the next screen, or until the move is fully back: as big as the screen's, the
  same way, with |z| over the rule. Meanwhile "What the flow says" leaves the stock out (API:
  `slot.eased`). A move that did not shrink is never "eased", even if the node's σ puts its z a
  little under the rule.
- **At 17:00 New York** TODAY starts again: the old session's TODAY pick is cleared (its move is
  gone) and the screen runs again at once.
- **A pick whose history fails to download** (no network) is retried after 30 s, doubling to
  15 min (at once when a feed recovers), for as long as it is picked, instead of "loading" for good.
- **A stock dropped lately whose live feed is still kept** (2 h) is ranked on the map's own
  numbers again when it is among the five best: on hourly bars alone a borderline one went in and
  out of the slot at every screen with unchanged prices.
- **After a wake**, a shown pick whose history still has the sleep's gap is held, not dropped on
  hourly bars alone, until its back-fill is done; then it is judged again on the map's numbers.
- **A scan that began before 17:00 New York** and ended after it does not bring back the old
  session's TODAY pick; the screen runs again within seconds.
- **Seen live on 25 Nov 2026 (pre-market, with the first σ estimator):**
  - TODAY: **DELL**, −9.2% since 17:00 New York on 4.1× its usual volume (screen −2.9σ, map −3.3σ),
    after a 12.4% fall in Tuesday's session (Alpaca), an arrow into bonds, the dollar and stablecoins;
  - 1H: **WMT** (−3.0σ for that pre-market hour, 6.7× volume);
  - 1W: none (best: ZS +18% but only +1.4σ, its weekly swings being large).

### 3.9 The monthly view (1M)
**1M is the last 30 days, rolling:** the move from the price 30 days back (the 5-minute grid holds
35 days) to the live price, like 1W's over 7 days.

**Its σ comes from a year of daily closes.** From 35 days of 5-minute closes a month's yardstick
would rest on about 20 daily moves (an ETF's), a month of samples for a month's move. So each
instrument also keeps about a year of daily closes (`series.Daily`, complete days only), and σ_1M is
the robust RMS of their daily moves (one one-off day capped, as everywhere) × √k, where k is the
number of trading sessions in the 30 days: 30 for crypto, 22 on weekdays, 19.7 to 22 for NYSE days
(holidays left out; sessions cut by the window's ends count by their share), the same rule as 1W's
√5. With fewer than 30 daily moves (a recent listing; the stablecoin share, which has no daily
source) it falls back to the last 30 days' roll-to-roll moves from the 5-minute grid × √k, as 1W.

| Node | Daily closes from |
|---|---|
| Bitcoin, Ether, the basket coins | Binance spot, 1-day klines (with their volume) |
| Gold, silver, oil, copper | the futures on Yahoo (GC=F, SI=F, CL=F, HG=F): the perpetuals were listed in 2025-26, so they have only months of their own (gold since 10 Dec 2025, oil since 31 Mar 2026), and Binance has no copper pair |
| Nasdaq-100, S&P 500, the VIX proxy | QQQ, SPY, UVXY: Alpaca's daily bars with a key, Yahoo's without (the SPY and QQQ perpetuals have their own since 3 Apr 2026, UVXY's since 11 Jun 2026) |
| Bonds, HYG, IEF, the reference ETFs | the ETF itself (TLT for the bonds node), from Alpaca or Yahoo |
| The dollar | ICE's DXY (Yahoo DX-Y.NYB), its history as for the other windows |
| A picked stock | its ticker's daily bars (Alpaca) |

- **Light.** One small request per instrument 20 s after the start (the 5-minute history goes
  first; all ETFs in one Alpaca request), then a check every 30 minutes that downloads again only
  what is about a day old (20 hours), from three days before its newest close. No extra streams.
  They are kept in one file, `data/cache/daily.json` (95 KB in a keyless run), written after each
  download, so a restart downloads nothing new and the final save has none of it to write. A stock
  picked for the slot gets its year at once: from that file, then the days since (one request).
  Left to the half-hourly check, a 1M pick was judged on the 30-day fallback for up to half an hour
  after each pick (its saved year was never read back), and when its year came it could drop out of
  the slot, to be picked again 2 hours later.
- **1M ranks a stock on its year of daily closes**, as its node reads 1M. A stock that stands out on
  hourly bars alone is not shown: its year is fetched at once (`daily.json` first, then one request;
  not its 35-day history, nor its live feed) and the 1M screen runs again as soon as it is in;
  meanwhile the slot says it is being checked. A recent listing with less than a year is ranked on
  what there is. (A pick made on hourly bars before its year was known showed for up to 5 minutes:
  in the review's case one whose year said z +1.86, under the rule of 2.)
- **Measured on real data** (27 Nov 2026, keyless: Binance, Yahoo): σ_1M against the RMS of the
  year's actual 30-day moves, from the same daily closes:

  | | σ_1M | RMS of the 30-day moves | yearly volatility |
  |---|---|---|---|
  | S&P 500 (SPY) | 4.41% | 3.97% | 14.9% |
  | Nasdaq-100 (QQQ) | 6.98% | 6.50% | 23.3% |
  | Bitcoin | 13.52% | 15.61% | 44.2% |
  | Ether | 18.93% | 22.02% | 60.5% |
  | Dollar (ICE DXY) | 1.56% | 1.56% | 5.2% |
  | Gold (GC=F) | 9.01% | 7.71% | 29.1% |
  | Silver (SI=F) | 19.44% | 17.34% | 69.7% |
  | Oil (CL=F) | 18.67% | 18.72% | 57.8% |
  | Bonds (TLT) | 2.94% | 2.65% | 10.0% |
  | HYG / IEF | 1.26% / 1.58% | 1.13% / 1.48% | 4.3% / 5.4% |
  | VIX proxy (UVXY) | 33.14% | 22.94% | 99.0% |

  σ_1M came within 12% of the actual 30-day moves for the indices, the bonds, the dollar, silver
  and oil; it ran 17% above them for gold, 13-14% below for Bitcoin and Ether (trending months), and
  44% above for UVXY (it decays and swings back). A year holds only 12 separate months, so the
  right-hand column is rough itself.
- **Volume:** the last 30 complete days against the median of the year's earlier 30-day stretches,
  from the daily bars, and only where they are the instrument's own (the S&P 500 perpetual's are
  SPY's, another market's volume: no ratio). The taker split comes from the 5-minute volume.
- **The notable stock:** screened on its 31 days of hourly bars: the move from 30 days back, σ the
  daily moves of those bars × √k as above (fewer than 10: none), and no volume ratio (no earlier
  month in the bars). A stock the map reads is ranked on the node's own numbers, as in every window,
  and one whose year is known (picked before in this run) on that year's σ: on hourly bars alone, a
  stock its node had dropped came back to the slot every 2 hours.
- **What the flow says** speaks of "this month", and quotes the stablecoin supply's change over
  30 days.
- **The risk meter and an asset without arrows** follow the same rules as in the other windows, on
  the 1M moves and z's: same components and weights, the same ±0.5σ threshold for an arrow, and a
  market shut for the whole window has no move (none is, over 30 days).
- **Cost:** a fourth window in every snapshot. With caches as in use (σ worked out every 5 minutes
  for 1M, its volume every 10), a snapshot a second took 5 ms instead of 4 as a median (9 ms
  instead of 8 on average); one with every cache cold, 0.20-0.31 s instead of 0.17-0.18 s.
- **API:** `tf=1m` wherever a window is taken (`/api/snapshot?tf=1m`, `/ws`, `/sse`, `tf=all`
  gives all four), and the JSON schema lists it.

---

### 3.10 The US stocks view

A tab of its own, **US STOCKS**, beside the map (and an API for other apps, section 6): where dollars
traded in US stocks and which way they leaned, from the market down to 11 sectors, 25 industry groups,
74 industries, 163 sub-industries and single stocks. **Off until you turn it on** (`[us_market] enabled
= true`, section 5); once on, it runs only after its first use in a run (the tab, or an app asking it),
then for the rest of that run. The map's history, saves and live prices are untouched: the view has its own
requests, budget and cache folder, and of the map's Alpaca stream it uses only what the map leaves free (the
sector funds, below). The dashboard pauses the map's updates while the tab shows.

- **What the map shows.** The money flow map's own view: a level's groups are circles on a ring around its
  own figures (its name, net dollars and σ, dollars traded). Size: dollars traded in the window. Colour:
  **flow z**, how unusual the window's net buying pressure is against the same clock window of the previous
  sessions (green: more buying than usual for that group, red: more selling, grey within ±0.5σ), the glow the
  stronger the more unusual; a stock has no z
  of its own, so its colour is the side of its net buying pressure (|φ| 0.4% or more) and its label says its
  net dollars. The 15 largest (11 on a phone) are drawn and the rest summed in one "others" circle (the table lists
  each; an Unclassified or "other" group under 0.5% of the level's dollars is left to the table);
  each circle keeps its place while the level shows (a newcomer takes the place of one that left). Click to
  drill down (a level with a single group is skipped); the breadcrumb, Back or Escape goes up. Beside it, the
  group's own figures and the market's; below, a table: the net dollars, flow z,
  dollars traded and their ratio to usual (rvol), the change in its share of the market's dollars, the
  return (weighted and equal), its z, advancers and decliners, and the stocks that carry the net.
- **Net buying pressure is an estimate.** Every trade has a buyer and a seller: nothing here is cash
  entering or leaving. Each stock's 5-minute buckets are split by bulk-volume classification: net =
  0.2 × dollars × (2Φ(r/σ5) − 1), r the bucket's return against the last close of the same session within 30
  minutes (an overnight gap is never booked as flow), σ5 the stock's usual 5-minute move (its daily σ over √78,
  by a time-of-day profile), the 0.2 measured (next point); the closing-auction bucket (16:00-16:05) counts as
  traded, not as pressure. φ is the net as a share of the dollars traded.
- **Green and down?** The net reads the moves while the session trades; a return also counts the jump between two
  sessions. From 18 to 23 December 2026 eight large chip stocks lost 4 to 17% in the gaps and gained 6 to 10% while
  they traded: green or grey, with returns down to -10%. Over that week a coloured stock had the side of its
  trading-hours move 71% of the time, and of its whole return 63%. The page says so beside the ring.
- **How good the estimate is.** It was set against the tape: 199 whole sessions of single stocks (19 dates,
  23 Nov to 22 Dec 2026, 16.9 million trades), each trade signed by the quote it met (above the midpoint
  bought, below it sold: itself an estimate, right for most trades). An error is the typical distance from the
  trades' net, in % of the dollars traded; "without" is the classification alone, without the 0.2; the ranges
  resample whole sessions:

  | Over | Correlation | Same direction | The trades' net per $1 without (95%) | Error without | Error now | Error of a plain zero |
  |---|---|---|---|---|---|---|
  | 5 minutes | 0.38 | 66% | $0.23 (0.22 to 0.25) | 41.9% | 25.3% | 27.2% |
  | an hour | 0.30 | 62% | $0.22 (0.18 to 0.25) | 18.0% | 11.9% | 12.5% |
  | a session | 0.18 | 56% | $0.12 (0.05 to 0.22) | 10.9% | 6.7% | 6.8% |

  So the classification alone overstates: a plain zero would have been nearer the trades' net. The 0.2 is the size
  nearest to them over each span: $1 shown is about $1 of their net on average over minutes to an hour, and about
  60 cents over a whole session. Even so a single figure is only a little nearer than zero: **the net dollars
  are a weak estimate**. They say where prices moved on volume, not who traded. A stock's direction is right about
  two times in three over 5 minutes, and six in ten over an hour or a whole session (a coin toss has five).
  Eight other formulas from the same bars (the close's place in the range, one-minute moves and others), all nine
  fitted together, and a σ learned per stock and time of day did hardly better: a correlation of 0.36 at most over
  5 minutes, against 0.33 on the same windows; six other ways to add up an hour or a session did no better. Dollars
  traded, returns, rvol and breadth are not estimates of this kind.
  `python -m moneyflow.usmarket tape` measures it again on other stocks and sessions, and adds to its own sample.
- **How good a sector's colour is.** A second sample: 12 stocks each of five sectors (the largest of Energy, Health
  Care, Utilities and Financials, mid-sized ones of Technology), each 12 as one group with its flow z worked out as
  the view does (90 sector-sessions of 27 sessions, 1,094 stock-sessions, 105 million trades). "Right" is a
  coloured circle (flow z beyond ±0.5) on the trades' side, against that sector's own average (280 coloured hours,
  48 coloured sessions; ranges resample days):

  | Over | Correlation, a sector's net | One stock's net | A coloured circle is right | By the price move's z instead |
  |---|---|---|---|---|
  | 5 minutes | 0.47 (0.44 to 0.50) | 0.37 (0.37 to 0.38) | 78% (76 to 79) | 78% (76 to 80) |
  | an hour | 0.34 (0.26 to 0.41) | 0.25 (0.22 to 0.28) | 69% (64 to 73) | 69% (64 to 74) |
  | a session | 0.44 (0.29 to 0.61) | 0.22 (0.15 to 0.28) | 71% (60 to 82) | 61% (47 to 78) |

  So a coloured circle is right about 7 times in 10, over an hour or a whole day; over a day a sector's net holds up
  better than one stock's. The price move alone does about as well: the colour says which way prices moved on volume,
  and how unusual that is for the group. Three limits:
  - Green is more buying than usual for that group, not more bought than sold: the trades of both samples net 2-4%
    of the dollars to the sell side on average, signed by the quotes or by the last price change alike.
  - It describes, it does not forecast. A group's flow z over an hour or a day said nothing about its return over
    the next hour (19 sessions) or the next day (202 days, the same formula on daily bars), less the market's: rank
    correlations of -0.01 and +0.01 for the sectors, +0.03 and 0.00 for the groups below them, every 95% range
    holding 0. Nor did the trades themselves: the signed net of these 60 stocks (23 sessions) said nothing about
    their next 5 minutes, half hour, hour or session either.
  - It is weaker outside regular hours. The same stocks before the open and after the close (22 sessions, 3.2 million
    trades), and the busiest stocks of 13 nights (7 to 23 December: 98% of the nights' dollars, 12.2 million trades),
    each trade's side told twice: by the quote it met and by the last price change. By day the two agree (a correlation
    of 0.91 between a sector's two nets over a session); at night they do not, since spreads are 2 to 6 times wider and
    most trades print between the bid and the ask, where nothing shows who bought. The page says so on EXT and NIGHT.

    | Window | The two ways agree | A coloured circle is right, by the one / by the other |
    |---|---|---|
    | an hour before the open | 0.66 | 75% (69 to 81) / 79% (73 to 85) |
    | the whole pre-market | 0.83 | 75% (60 to 88) / 73% (56 to 89) |
    | an hour after the close | 0.51 | 66% (59 to 74) / 69% (61 to 79) |
    | the whole post-market | 0.37 | 59% (43 to 76) / 59% (39 to 76) |
    | EXT, both added up | 0.60 | 58% (43 to 78) / 49% (35 to 65) |
    | an hour of the night | 0.05 | 61% (56 to 66) / 75% (71 to 79) |
    | a whole night | -0.09 | 48% (36 to 61) / 62% (47 to 74) |
- **Windows.** TODAY follows the US trade date: REG (09:30 to the close, the auction included), EXT
  (pre- and post-market) or ALL (04:00-20:00). Outside its hours a window shows its last session, marked
  final, with the next open in your time ("LAST SESSION · Tue 1 Dec · regular · final · next session Wed
  19:30 your time"); before 09:30, REG shows the last regular session, read from its day file. TODAY's
  return is from the previous regular close (never from a pre-market print). 1H: the last hour (with the
  session shut, its last hour), its return from the last price before it (in the regular session's first hour,
  from the previous close). **1W and 1M** add whole regular sessions: those whose trade date falls in
  the last 7 or 30 days (a normal week is 5, Thanksgiving's 4, a month about 21), today's once it has
  opened (EXT and ALL are off for them). Dollars, net, φ and breadth add the sessions up; the return runs
  from the close before the first session. Their flow z divides the window's φ by the sessions' daily φ
  RMS ÷ √sessions: an iid approximation, which persistent flow makes understate σ (it says so). rvol
  compares the earlier blocks of as many sessions, each cut at the same clock time on its last (1M: a year
  of daily bars, completed sessions); z divides by the daily returns' RMS × √sessions (1M: a year's).
- **Beside the ring**: what the colours mean, with the longer notes folded under it (how to read the map and how
  far to trust it; how the sectors were placed); the group's own figures with the market's, its members at a 52-week high and low
  and the share above their 50- and 200-day averages (as of the last session, from the daily bars), and on
  TODAY a strip of today's 5-minute net buying pressure under today's line against its usual range (the
  same clock's p10-p90 over the past sessions).
- **Finding your way**: `/` searches stocks and groups by symbol or name (a stock opens its sub-industry, its
  row marked); Escape goes up a level; the arrow keys move between the circles and Enter opens one. Hovering a
  circle fetches its next level ahead. A light theme for both views (THEME; both rings and the risk meter
  keep the map's dark card, in its colours). On a phone, the ring above the table, and a tap opens a circle's
  figures in a sheet from the bottom (no sideways scrolling at 375 px). The map's side column has a US STOCKS
  card: the view's figures while it runs (reading it would start it), else a link.
- **NIGHT: the night session** (23/5, 21:00-04:00 New York from trade date 7 Dec 2026; 07:00-14:00 in Pakistan
  in winter). The night in progress, from about 21:21, when its first 5 minutes are confirmed; else the last
  one, final ("LAST NIGHT · Tue 22 Dec · 21:00-04:00 · final · next night Thu 07:00 your time"). The chip has a
  dot while one trades. TODAY is the whole night, 1H its last hour; 1W and 1M stay regular sessions.
  - Confirmed prices only (SIP, 16-21 minutes late): IEX, the live lane's source, is shut at night, so nothing
    is estimated, on either lane.
  - A book of its own (84 five-minute buckets), its own files (`data/cache/us/nights/`) and baselines: rvol
    from 3 nights and flow z from 8, over the same clock window (no price z, so no arrows). The day's figures,
    history and exports hold no night prints. Its return runs from the day session's last price (up to 20:00).
  - **Thin**: on four nights of December 2026 $3.1-4.6 billion traded, in 553-637 of the 1,502 stocks, the ten
    largest 67-69% of it: a group's figures are often one stock's (its largest member's share says so).
  - **The colours are a weak guess at night** (the table above): look at the dollars and the returns first.
  - **A night's move lasts to the open, and says no more.** On 13 nights, 351 stocks each: at 9:35 a stock's night move
    was on average still there (0.96 of it, 0.82 to 1.12), and the rest of the session went the same way 49% of the time
    (41 to 56). The night's net said nothing about it either.
  - The chip comes on by itself once this plan's data has shown a night's trades (`unverified` until then, in
    the API's `night`); `[us_market] night = "off"` switches it off. The funds' table is the day's only.
- **Sector ETF activity (trading, not fund flow)**, below the market's sectors (TODAY and 1H): XLK, XLF, XLV,
  XLE, XLP, XLI, XLY, XLU, XLC, XLB, XLRE, SMH, KRE, XBI, IGV, XOP, XRT and GDX read as the stocks are (dollars,
  net buying pressure, flow z, rvol, return), in the stocks' own requests, with their own history (1-2
  requests a session). A fund's trading is not its creations and redemptions; never added into the stock
  groups; leveraged and inverse funds left out.
  - **Their net is from their own trades**, not from their bars as the stocks' is. A fund's price follows what it holds,
    whoever trades the fund: its bars say which way its sector went, not who bought the fund. Set against every trade
    signed by the quote it met (56 fund sessions, 15 to 22 December 2026), the bars' net had the right side 59% of the
    time over 5 minutes, 58% over an hour and 39% over a session (a coin toss has 50). So the view asks for the funds'
    single trades (SIP, about 170 requests and 25 MB a session, 16-21 minutes late as the bars are) and counts each as
    bought above the last different price, as sold below it: the right side 83%, 84% and 89% of the time.
  - The newest minutes, and the hours before the open and after the close, are the bars' estimate still; the table says to
    when the trades reach (`net_through`). The flow z is against the same trades of the last 10 sessions, asked for once
    (it shows from 8 on). `[us_market] fund_trades = false` switches it off: the bars' net again.
  - While you watch the live estimate in the regular session, their single trades come too, over the map's own Alpaca
    stream (IEX) on the channels its symbols leave free (the free plan has 30, the map takes 12, the funds 18): the
    table then runs to the second and says so. Its newest price was 16 s old instead of 58 s (the median of 7 sessions)
    and 0.01 instead of 0.02 percentage points from the market's (4 funds, 2 sessions): fresher, not another picture, the
    dollars and the net being IEX's 8% scaled up as before until SIP is in. The map's symbols come first and never wait; without
    free channels, or while the stream reconnects, the table moves with the minutes. `[us_market] fund_stream = false`
    switches it off.
- **Rotation arrows** between the circles of a level (the 11 sectors, or a group's children), as the map draws
  its own (red at the source to green at the destination, wider with the weight on one scale for every window, the
  map's moving dots when MOTION is on, between the circles and never over their names; each led clear of the other
  circles, their labels and the centre; an arrow to a group summed in
  "others" is listed beside the ring, not drawn) (section 3.4's rule, unchanged): from groups that fell against
  their parent to groups that rose
  against it, each group's move in its own σ (`rel_z`: its return less the parent's, over that excess's
  typical move in the same window), weighted by how oppositely they moved step by step (5-minute steps for
  TODAY and 1H, 30-minute for 1W, whole sessions for 1M); at most 8, 3 a group. **Solid** when net buying
  pressure agrees (the source's net negative, the destination's positive), **dashed** when only prices say
  so. Left out: Unclassified and "other" groups, a group whose top stock carries over 80% of its dollars,
  one priced under 80% of its weight. A circle without an arrow says why, and a level without any says it beside the
  ring (most often: the groups moved together). The yardstick fits every window: over a year the sectors' moves
  against the market came to 0.97 to 1.00 of it (RMS) for a day, a week and a month. On 94% of days the week up to
  then held both a sector that rose and one that fell by 0.5σ (on 90% the day itself). Inferred, never observed. Set
  against the five sectors' signed trades (above), an arrow drawn by this rule pointed the right way (the
  destination's net, against its own average, above the source's) 65% of the time over an hour (82 arrows on
  18 days; 50 to 78): a solid one 69% (53 to 88), a dashed one 59% (30 to 78), hardly better than a coin toss;
  over half a session 76% (34 arrows; 57 to 89). Arrows do not forecast: the day after one, the destination
  beat the source 50% of the time between sectors (1,196 arrows on 189 days) and 49% between industry groups
  (3,511).
- **Two data lanes, over Alpaca's REST** (never a second stream: the key allows one, the map's).
  *Confirmed*: SIP 5-minute bars, every venue, 16-21 minutes late (the free plan's embargo), asked a
  bucket at a time and re-read twice for late prints; its first call catches today up from 04:00.
  *Live estimate* (while you watch, the regular session's newest minutes): IEX 1-minute bars every minute,
  scaled up by each stock's own IEX share learned from the confirmed bars (shrunk to the market's, itself to
  5.5%) and by how today runs from it: the last hour's confirmed dollars over what IEX said of them, by sector
  (that hour is asked for once when the tab opens), IEX's rising share in the hour before the close allowed for.
  Before the open and after the close there is none: IEX has 0.15% and 0.01% of the dollars then (about 5% in the
  session; 19 sessions), so EXT is confirmed data on either lane. In the first 20 minutes of the session ALL
  leaves out the pre-market's last minutes, not confirmed yet, and so do its baselines. The estimate is
  labelled **LIVE est.**, shaded, replaced bucket by bucket by the confirmed data. Its first round (the tab
  opened, or back after a break) asks from where the confirmed data end, so the 16-21 minutes in between are
  estimated too; each round asks from its last minute on, and a round that failed is asked again. A failed
  request leaves its buckets unknown, never zero. Its error is measured as the screen shows it: each bucket
  the live lane held whole, the market's (and each sector's) estimate against its SIP dollars once they
  arrive (the status line and `freshness.nowcast_median_err_pct`). **Its colours hold up:** the net of the newest
  20 minutes has the side the confirmed data give it later 96% of the time for the market, 93% for a sector, 89% for
  an industry group and 77 to 89% for a stock (the more it trades, the more often); in 1H, whose last 20 minutes are
  live, 98%, 95%, 93% and 87 to 92% (3 sessions). The opening and closing crosses are left
  out of what it learns (IEX takes no part in them), and the closing auction's bucket is not estimated:
  **auction pending** until SIP has it (about 16:21; `window.auction_pending`).
- **Each lane is read against the buckets its data cover.** A window runs to where its lane's data reach
  (`window.end`): the confirmed lane's to the SIP edge (EXT's on either lane), the live lane's to its last
  minute (the bucket in progress counted in part), and every baseline (rvol, flow z, sigma) over the same
  buckets. 1H is the last 12 buckets of those data; under the regular session it starts at 09:30 at the
  earliest, and it is final once the closing auction's bucket is confirmed.
- **Splits**: Alpaca's corporate actions, once a trade date (a request). A day file keeps the prices its bars
  had when they were fetched, and is read on today's scale: a split whose ex-date came after the fetch divides
  the stock's prices by its ratio (`fetched_ts` in the file). A split stock's year of daily bars is fetched
  again (a request), and a Finnhub share count from before it is scaled by it (the cap weights). Runtime only
  (`data/cache/us/splits.json`).
- **The universe**: the top 1,500 stocks by dollars traded (the median of their last 20 completed
  sessions, from Nasdaq Trader's daily symbol directory: common stocks and ADRs) plus the S&P 500, checked
  weekly outside the US day session (a stock leaves only after two checks below 1.25 × 1,500).
- **Classification**: GICS from Wikipedia's S&P 500/400/600 lists and its GICS article's code tree
  (fetched at runtime, a few calls a week, validated, kept in `data/cache/us/` only: never committed).
  The rest is **Unclassified**, always shown with its share; `data/us/overrides.csv` (`symbol,code`) puts
  any stock where you want. GICS® is a registered trademark of MSCI Inc. and S&P Global; Wikipedia's
  text is CC BY-SA. Wikimedia asks automated clients for an identifying User-Agent with a contact: the
  view sends one naming itself and its library, and `[us_market] contact` adds yours (never filled in
  automatically). A refused fetch is tried again after 10 minutes (an hour once one has worked; once a day
  without a contact); a new classification re-groups today's figures without asking again. The pages'
  revisions are asked first: they are downloaded again only when one changed.
- **Without a contact** (or while Wikipedia refuses): **approximate sectors**. The S&P 500's members get
  their GICS sector from the SPDR sector funds' daily holdings (State Street Global Advisors' public files,
  11 small downloads a week, runtime only: `data/cache/us/ssga.json`); every other stock its Finnhub
  industry's sector through the view's own crosswalk (`moneyflow/usmarket/sectors.py`; the profiles are
  fetched from the start, biggest stocks first, the sectors filling in as they come); below each sector,
  its stocks grouped by their Finnhub industry. The tab says so, with what a contact is for: an email
  address or a web page of yours, sent only to Wikipedia, in the User-Agent of the view's few requests a
  week. **No contact is the setting in use** (the user's choice, 3 Dec 2026).
- **What a contact would add** (measured on cached data, no request: the 1,500 stocks of 2 Dec 2026, shares
  of stocks / of dollars traded; also in `/status` as `taxonomy.with_contact`):

  | | Without a contact | With GICS from Wikipedia |
  |---|---|---|
  | Sector | 99.8% / 100% (from the SPDR funds 33% / 71%, the rest Finnhub's industry) | 99.7% / 99.9% |
  | Industry group, industry, sub-industry | none (Finnhub's industries instead: 74% of their stocks in one GICS industry) | 98.9% / 99.7%, 82.1% / 91.5%, 81.9% / 91.5% (the S&P lists alone: 69.9% / 79.6%) |
  | The sector against GICS (1,048 S&P members) | 96.2% / 99.1% the same (the funds' members 100%, the crosswalk 92.7% / 91.4%) | (GICS itself) |
- **Approximate labels** (with `FINNHUB_KEY`): the stocks the S&P lists leave out (about 450 of the 1,500)
  are placed by Finnhub's peers of each (the deepest level at which 3 or more labelled peers agree by 60%,
  used only at the levels a weekly leave-one-out test on 150 S&P members passes at 80%), else by Finnhub's
  own industry through a crosswalk learned from the labelled stocks; marked **approx.**, their share of the
  dollars shown. An ADR's Finnhub profile is its home listing's (TSM's is 2330.TW: Taiwanese peers, TWD), so
  it is placed by its industry only. Its own budget (30 calls a minute of Finnhub's 60, the key in a header,
  never in a URL), after history: about 2,100 calls on a first run (about 70 minutes, beside the rest), then
  a month's cache (new stocks weekly); a call that times out or meets a 5xx is asked again twice (10 s, then
  30 s later) before the task waits its hour. Data provided by Finnhub; runtime only (`data/cache/us/finnhub.json`).
- **SEC industry codes** (off; an option): with `[us_market] sec_user_agent` set (your contact, sent to
  sec.gov as its fair-access policy asks) and `"sec_sic"` added to `classification`, the stocks no other rung
  places get a sector from their filings' SIC code (a committed SIC to sector table; marked approx.; 5
  requests a second, a month's cache).
- **Cap weights**: a group's return weighs its members by market cap (Finnhub's shares × the previous close)
  where the profile is the stock's own US listing in USD (two classes of one company share its cap by dollars
  traded); others by dollars traded × the median cap per dollar. Each group says which (`weights`) and how
  much of its weight is a real cap (`cap_coverage`; "cap" from 90%). Without Finnhub: dollars traded.
- **History and baselines**: the last 22 regular sessions of SIP 5-minute bars (they hold any 1M window),
  newest first, fetched **behind** today's data (the budget serves the live lane, then the confirmed one,
  then history), one file a session in `data/cache/us/days/` (3.5 MB each), re-grouped with the current
  classification; after history, a year of SIP daily bars (`data/cache/us/daily.bin`, whole weekly, then
  topped up with each session) for 1M's rvol and σ (their volume holds the night's since 7 Dec: 1M's rvol
  reads under 1% high for the market, up to about 4% for a stock like NVDA, until the blocks before it have
  aged out) and for the past sessions' **official closes**: a 5-minute bar holds the closing cross among other
  trades, so a session is read with the daily bars' close in its last regular bucket (the same evening: asked for
  about 35 minutes after the close; until then that bucket's first print). **An early close** (13:00) is compared
  with its like: its auction with the other days' auctions, its after-hours with as long after their close, its last
  hour with their last hour; and an afternoon leaves out a past session that was over by then. A week with one in
  it is compared with ordinary weeks: about 0.9x usual when all else is as usual. rvol and the usual share need 3
  sessions, flow z and the price z 8; until then they read "warming up" and the status line counts the sessions
  in. A day the view did not follow to its end is never written as a session: history fetches its regular
  session instead. After the stocks' sessions come the funds' (1-2
  requests a session) and the **nights** (up to 22, 2-3 requests each), then the **extended hours** of the
  newest 10 sessions (`[us_market] history_ext_hours`, on: their pre- and post-market merged into each day
  file, about 9 requests a session; a day the view follows to 20:00 keeps its whole day anyway), then
  **IEX priors**: the newest 3 sessions' IEX 5-minute bars against SIP's, so each stock's and each sector
  fund's IEX share is its own from the first live minute (kept across restarts; on a first run, what was
  estimated before they are in is estimated again by them). EXT and ALL then get rvol
  and flow z against the same clock window of those sessions (no price z: extended-hours prices are
  indicative; flow z only where 70% of the sessions traded within 30 minutes of the same time). Each stage
  starts on its own work, history complete or not.
- **Budget**: its own, 40 Alpaca requests a minute at most (of the key's 200), nothing before the map's
  history is in, a 429 pausing only this module, keys it saw refused asked again after 10 minutes. While
  you watch: one or two requests a minute for the live lane and a few every 5 minutes for the confirmed
  one. **A first run is about 1,500 requests, about 40 minutes at 40 a minute** (measured live): the view is usable after
  about 2 minutes (today first), rvol after about 4, z after about 12, 1W and 1M once history is in; a
  later start takes seconds, and in market hours the download of today's bars so far (33 requests at 13:00).
  The sector funds' trades (section above) come behind all of it: their last 10 sessions once, about 1,700 requests
  and 250 MB more (worked out from four sessions' trades, not timed), then about 170 requests a session.
- **Beside the map**: all of its CPU work (its reads, the lanes' updates, the tables, Alpaca's pages) runs in a
  worker thread of its own, never on the map's event loop, one short job at a time (a history session each: a read
  waits for the one under way); its tasks stop with the map. Measured at full size
  offline (1,500 stocks, 22 sessions, 298 groups; the map's engine with 35 days in every instrument, its
  snapshot computed each second): the map's tick was at most 22 ms late alone, 91 ms (p99 72 ms) during the
  view's first run and 29 ms with the lanes and the tab's reads. Memory: the view adds about 115 MB once
  ready (its history tables 37 MB in float32 blocks, today's book 6 MB) and peaks about 195 MB above the map
  during a first run.
- **Measured live** (2 Dec 2026, the keys' Basic plan, a first run before the open): the symbol directory
  gave 5,868 common stocks and ADRs; the 1,500 chosen trade a median $160M a day (the smallest $42.8M);
  ranking them took 19 requests. **Alpaca's pages hold 10,000 one-minute bars**, so a 5-minute request
  returns about 2,100 bars a page: a regular session of 1,500 stocks is 54-55 requests (30 on an early
  close), about 80 s at 40 a minute, and its day file 3.5 MB. History fills behind today's data: rvol after
  about 4 minutes, z after about 12, all 22 sessions in about 30 minutes on a first run (a session a day
  after that). Before the open the view was ready in 100 s: today's pre-market (2 requests) and the last
  session (54). Tue 1 Dec: $680B traded by the 1,500 (net +$2.0B, φ +0.3%, rvol 0.93; 859 up, 635
  down); the closing-auction bucket held 17-20% of a session's dollars (37% on 30 Nov, a month-end index
  rebalance) and the last hour 36-39%, which is why the auction counts as traded, not as pressure.
- **1W and 1M, measured live** (Wed 2 Dec 2026, 10:40 New York; 22 sessions of history and a year of daily bars
  from scratch: 768 requests in 19 minutes at 40 a minute, the confirmed lane running between them): 1W (4
  sessions, Thanksgiving's Friday to today) $2.0 trillion traded by the 1,500, net +$5.4B (flow z +0.68), rvol
  0.82 against the 5 blocks of 4 sessions before it, return +6.9% (z +1.1); 1M (21 sessions) $14.3 trillion,
  net −$25B (flow z −0.99), rvol 1.12 from the daily bars, return −3.5% (z −0.49). History's daily index
  returns matched the daily bars' within 0.1-0.6 points a session, through a month of moves from −6.7% to
  +7.2% a day.

## 4. Sources, measured latency, terms

### 4.1 What feeds each node

| Node | Real-time source (default) | Reference / fallback | Hours |
|---|---|---|---|
| Nasdaq 100 | Binance **QQQUSDT** perpetual, *index price* (Binance's fair price of QQQ, 1 s) | QQQ on Alpaca IEX | 24/7 (weekends = perp price discovery) |
| S&P 500 | Binance **SPYUSDT** perpetual, index | SPY on IEX | 24/7 |
| Notable stock (slot) | Binance **TradFi perpetual** of the picked stock, index (e.g. DELLUSDT) | | 24/7 |
| Gold | Binance **XAUUSDT** perpetual, index | GLD (IEX), PAXG (Binance spot) | 24/7 |
| Silver | Binance **XAGUSDT**, index | SLV | 24/7 |
| Crude oil (WTI) | Binance **CLUSDT**, index | USO | 24/7 |
| US Bonds (TLT) | **TLT on Alpaca IEX** (mid quote) in US hours | TMF perpetual index ÷ 3 otherwise | stitched 24/7 |
| US Dollar (DXY) | **Computed** from 6 OANDA FX pairs (Finnhub websocket) | UUP on IEX | FX hours (Sun 17:00 – Fri 17:00 NY) |
| Bitcoin, Ethereum | Binance spot trades (BTCUSDT, ETHUSDT) | Coinbase BTC-USD / ETH-USD (the "Coinbase premium") | 24/7 |
| Stablecoins | Computed: DefiLlama supply ÷ CoinGecko market cap, moved by live Binance prices | | 24/7 |
| VIX tile | Cboe delayed quote and Yahoo quote (both **15 min delayed**) | live proxy: Binance **UVXYUSDT** perpetual | VIX hours |
| Credit (risk input) | HYG and IEF on IEX | | US regular hours |

**US equity sessions and the night session (23/5).** From trade date **7 Dec 2026** (Sunday 6 Dec,
21:00 New York) Nasdaq, NYSE Arca, Cboe EDGX, MEMX and 24X add a **night session, 21:00-04:00** on
Sunday to Thursday nights before a trading day; the SIPs run Sunday 21:00 to Friday 20:00 with a
**20:00-21:00 pause** Monday to Thursday, and the **trade date rolls at 20:00** (21:30 on Sunday belongs
to Monday). There is no night session on a holiday's eve, and after a holiday it opens at 21:00 on the
holiday itself; on an early-close day (13:00) the late session ends at 17:00. One calendar in
`clock.py` says which of six sessions a moment is in (`pre`, `regular`, `post`, `overnight`, `pause`,
`closed`), and its trade date. The launch is still conditional: `us_23x5_first_trade_date` (section 5)
moves it, or turns the night session off.
- **What it changes: the labels.** The footer shows the session (e.g. "overnight (trade date 2026-12-08)"),
  the narrative's caveat says "US stock market in its overnight session", and the bonds source "TLT
  outside its regular session (overnight session)". The API adds `market.us_session`; `market.us_equities`
  keeps its day-session meaning (the night reads `closed` there).
- **What it does not change: the numbers.** An ETF's regular session stays the only input to σ, z,
  TODAY, 1H, 1W, 1M, the arrows, the risk meter, the narrative and the stock screen. Its pre-, post-market
  and night prints are an **extended reading**: display only, against the regular close the windows
  measure from, with its session, age, prints and the feed's coverage, labelled "indicative, thin". It
  is never live: **IEX (the default feed) trades 08:00-17:00 only, nothing at night**, nor do NYSE, NYSE
  American, NYSE National, Cboe BZX, BYX or EDGA. With the paid SIP feed the night's prints reach the
  extended reading, and its night volume is kept out of the volume, whose baselines have none. Only a feed
  that covers those hours gives a reading, and it names that feed (a download's bars their own, a live
  print the stream's): **without a live Alpaca feed** (no key, the keys refused, Alpaca off) there is
  none, as Yahoo's history is the regular session (its last point is the 16:00 closing auction, not an
  after-hours trade), and the tooltip says so ("no extended-hours reading: no live Alpaca feed"). The
  perpetuals (NDX, SPX, the stock slot) keep their 24/7 index and their σ: whether their night moves
  change once the exchanges trade at night is to be measured after the launch, not assumed.

Context sources:
- **FRED:** DGS10, DGS2 and the HY spread (daily).
- **federalreserve.gov:** the FOMC calendar.
- **Forex Factory weekly export:** scheduled US releases.
- **Binance REST:** open interest.
- **Headlines:**
  - Alpaca news stream (real-time, filtered to the map's tickers and macro themes).
  - Finnhub news.
  - RSS: FinancialJuice, FT, Bloomberg, CNBC, FXStreet, CoinDesk, Cointelegraph, The Block and the Fed's press releases.

**Why perpetuals for indices and commodities?** In November 2026 Binance lists "TradFi
perpetuals" that trade around the clock. Measured on 24 Nov 2026:

| Perpetual | 24h turnover |
|---|---|
| QQQUSDT | $1.2B |
| XAUUSDT | $3.0B |
| ANTUSDT | $1.1B |
| CLUSDT | $0.7B |
| SPYUSDT | $0.34B |

On Saturday 21 November QQQUSDT still traded $192M and XAUUSDT $684M. Their index price keeps
moving at weekends and re-prices when CME futures reopen on Sunday evening. They are therefore the
best free 24/7, low-latency proxy for these markets. During US hours the hover shows the basis
against the real ETF on IEX.

How closely does the index track the real ETF? Measured against IEX trades on 24 Nov 2026:

| When | QQQ | SPY | ANT |
|---|---|---|---|
| First 3 minutes after the open (median) | +11 bp | +13 bp | +16 bp |
| 09:50 New York | −0.4 to +4.5 bp | about +6 bp | −2 to +19 bp |

At the open the index lagged a falling market. ANT, a new listing, is the noisiest. So **%
changes from the perpetuals can differ from the ETF's own by about 0.1% around the open**.

### 4.2 Measured latency
Latency is **receive time − the exchange's own timestamp**, measured on this PC (home connection,
Pakistan) with the clock corrected by NTP. Measured on 24 Nov 2026; marketing claims were not used.
> The PC clock ran **0.95-0.99 s fast**. Uncorrected, every source would look about 1 s slower.
> The service measures this offset itself (SNTP) and corrects all ages. It asks four servers and
> uses a reply only from a synchronised server answering its own request. Replies within a day win
> over any that correct by more; a correction over a day counts only when no reply is within a day,
> and then only where another server agrees (a PC clock days off is corrected; a lone reply 1024
> weeks off is not, nor two that agree on it beside a good one). Of the replies that agree (within
> 0.5 s of their median), the shortest round trip wins. Every sync also asks an independent time over
> HTTPS, at the same moment: Binance's server time (`api.binance.com/api/v3/time`, its market-data
> API, no key, a host the app asks anyway; milliseconds, else the answer's Date header, also that of
> an error answer). NTP's offset is followed only within that time's uncertainty (half the round trip
> plus 0.25 s; plus 0.5 s for a Date header) plus one second of it: one box that intercepts NTP and
> answers for every server with the same wrong time (days off, all agreeing) was followed, and set
> the clock days off. Then, or when NTP has no usable answer (UDP blocked), the HTTPS time sets the
> offset itself if it is precise (within 0.75 s) or the offset in use is further off than it can
> tell. A sync waits at most 2 s for it, alongside NTP. Without it (offline, the host blocked) NTP is
> taken as before, and checked at the next sync (every 30 minutes and after a wake). `/api/health`
> shows the last check under `clock.time_check`. A server's "kiss-of-death" (zero timestamps, when many copies start at once) once set the clock 127
> years back; a failed or doubtful sync now leaves the offset in use. The downloads leave out a bar
> still open by this corrected clock, not by the PC's own (two days behind, they dropped the last two
> days of closed bars as open; ahead, they kept an open one), and so does the stablecoin supply's
> 60-day cut. The clock's helpers that format or convert a time take one out of range (not a
> number, before 1970, after 3000) as the nearest end instead of raising.

| Source (what is used) | Median | p90 | Rate | Notes |
|---|---|---|---|---|
| Binance spot trades (BTC, ETH) | **89-126 ms** | ~140 ms | 13-17/s per coin | 95 ms in the first probe |
| Binance futures, liquid trades (BTC, XAU) | **95 ms** | 170-245 ms | 15-44/s | `/market/stream` path |
| Binance futures, TradFi perp trades | 110-245 ms | 245 ms | 1-6/s | pushed in 250 ms batches |
| Binance futures index/mark price (`markPrice@1s`) | **130-156 ms** | ~165 ms | 1/s per symbol | the price used for TradFi nodes |
| Alpaca IEX (quotes / trades), pre-market | **~110 ms** | ~113 ms | SPY quotes 11/s | |
| Alpaca IEX, US regular session (14:34 UTC) | **132-139 ms** | ~145 ms | TLT 52/s, IEF 27/s, HYG 17/s quotes at the open | every ETF symbol |
| Binance spot during the US session | **~106 ms** | ~108 ms | BTC 50/s, ETH 36/s | |
| Binance futures index/mark, US session | **144-154 ms** | ~160 ms | 1/s per symbol | |
| Finnhub OANDA FX, US session | **336-400 ms** | 536-632 ms | 1.5-3/s per pair | busier than pre-market |
| Evening check, 15:15 UTC (20:15 Pakistan) | Binance 215-230 ms, IEX ~120 ms, FX ~420 ms | | | from the running service's own badges |

Network latency varies through the day on a home connection: Binance's median doubled between
13:30 and 15:15 UTC. The dashboard shows each source's *current* median latency, so read the
table as typical ranges.
| Finnhub OANDA FX (6 pairs) | **260-345 ms** | 380-505 ms | 1-2/s per pair | DXY inputs |
| Coinbase full ticker | 120 ms | 130 ms | 19/s (BTC) | the service uses the batched channel, which updates every ~5 s by design |
| Hyperliquid trades (optional) | 300-450 ms | ~530 ms | | not used by default |
| Yahoo streamer FX (rejected) | 0.9-1.1 s | ~2 s | | unofficial |
| Yahoo `^VIX` | **902 s (15 min)** | | | licensing delay |
| Yahoo `DX-Y.NYB` (ICE DXY) | **602 s (10 min)** | | | used only for the DXY *history* |
| Cboe delayed VIX JSON | 15 min | | | shows the prior close until 09:30 New York |

| Polled source | Freshness when fetched | Poll interval |
|---|---|---|
| CoinGecko `/global` | data 5-7 min old | 5 min |
| DefiLlama stablecoins | live total; history daily | 60 min |
| FRED DGS10 | on 24 Nov the latest close was 20 Nov (1-2 business days) | 6 h |
| FinancialJuice RSS | newest headline 1-2 min old | 3 min |
| CNBC RSS | ~6 min | 3 min |
| Finnhub general news | 15-45 min | 2.5 min |
| Alpaca news stream | real-time | stream |

Run `python -m moneyflow check --seconds 120` to measure again. It writes a JSON report to `data/`.

### 4.3 Tested and rejected (and why)

| Candidate | Result |
|---|---|
| **Kraken** websocket (real FX pairs) | This network's DNS **refuses** `ws.kraken.com` / `api.kraken.com` ("Query refused"). Not usable here. |
| **Binance futures, legacy `/stream` path** | Connects but **delivers nothing** (Nov 2026). `/market/stream` (and `/public/stream` for book data) work. |
| **Hyperliquid HIP-3** `xyz:DXY`, `xyz:VIX` | Listed but **zero volume and open interest**: frozen prices. The index perps (`xyz:XYZ100`, `xyz:SP500`) are liquid. The connector is included as an optional fallback, off by default. |
| **VIX real-time** | The index is licensed. Every free quote found (Cboe, Yahoo) is 15 min delayed. The tile shows the delayed level, labelled with its age, and the live UVXY perpetual as the real-time direction. |
| **Yahoo streaming** | Unofficial. FX about 1 s (Finnhub is 3-4× faster). Not used for live prices; the chart API is used only for history (DXY, and TLT/HYG/IEF when there is no Alpaca key), 1M's daily closes (the dollar, the gold, silver, oil and copper futures, and the ETFs when there is no Alpaca key) and a second delayed VIX quote. `[connectors.yahoo] enabled = false` turns all of it off: those nodes then take 1M's σ from their 5-minute grid. |
| **JBlanked** (key present) | Every calendar endpoint answers **HTTP 401 "requires credits"** with this key. Not used. |
| **Finnhub** economic calendar and FX candles | HTTP 403 on the free plan. |
| **Spot BTC/ETH ETF flows** | Farside's pages answered this program's HTTP client with a **Cloudflare bot challenge** (403). Bot checks are respected, not worked around, so the connector is off. DefiLlama's ETF routes are 404; SoSoValue needs a key; CoinGlass is paid. No ETF flows by default. |
| **MT5 / Exness** | MetaTrader 5 is installed on this PC, but the other projects only hold Exness *web-terminal indicators* (no data connector). A live MT5 feed would need the terminal running, which is heavy, and it gives broker CFD quotes. Not used; it could be added as a connector. |
| **Binance spot EURUSDT** for FX | Only EUR exists (no GBP/JPY/CAD/SEK/CHF). Not enough for the DXY. |

### 4.4 Terms and rate limits (summary)
- **Binance**
  - Public market data needs no key.
  - REST weight limits: 6,000/min (spot) and 2,400/min (futures). The service watches the used-weight header and pauses at 50%.
  - Up to 1,024 streams per websocket; Binance closes each connection every 24 h, and the service reconnects.
  - The notable-stock screen adds about 280 weight an hour (one bulk index-price call every 5 min at weight 10, plus two small hourly-bar requests per stock an hour), and about 860 once at start-up (two 31-day requests per stock at weight 5, and one small 5-minute request each), after the map's own history has loaded; about 80 again after a wake. A picked stock joins the open stream with `SUBSCRIBE`, without reconnecting (measured).
  - Market data only. API Terms of Use: <https://www.binance.com/en/terms>
- **Alpaca Basic (free)**
  - Real-time IEX feed; **one** connection per stream type; 200 REST calls/min.
  - The stream takes 30 channels: a symbol's trades are one, its quotes another, minute bars none; one more is refused
    (error 405) and the others stay (measured 25 Dec 2026). The map uses 12 (11 ETFs' trades, TLT's quotes).
  - For personal, non-redistributed use.
  - If another app holds the stream (error 406), the service retries every 5 min and polls the latest trades over REST meanwhile.
- **Finnhub free**
  - 60 REST calls/min, 50 websocket symbols, attribution "Data provided by Finnhub".
  - Uses 6 symbols and 1 news call per 150 s.
- **CoinGecko public API:** 5-30 calls/min. Uses 1 per 5 min. Attribution: "Data provided by CoinGecko".
- **DefiLlama:** free, no key. Uses 1 call per hour, plus history twice a day.
- **FRED:** 120 calls/min per key. Uses 3 calls per 6 h.
- **The US stocks view (when on):** Alpaca REST only, at most 40 requests a minute (its own budget, of the
  key's 200; a year of daily bars weekly, about 40, then 2 a session); Wikipedia's MediaWiki API a few calls a week (revision ids first); Nasdaq Trader's symbol
  directory (two files) weekly. Derived figures only are served: no raw bars or trades.
- **Cboe delayed quotes and Yahoo:** delayed data for personal use. Yahoo's API is unofficial, so it is used sparingly: VIX once a minute while VIX is calculated, DXY history at start, the FX pairs' 1-minute quotes over a gap in the dollar's legs (at most every 5 minutes while Finnhub is down) and, with a Finnhub key, once for the pairs it has not quoted 15 s after the start's download, 1M's daily closes once a day (4 symbols, or 10 without an Alpaca key or while Alpaca's REST refuses the keys) and, in those two cases, two history requests per ETF at start; with REST refused, the same two over a gap in the ETFs' minutes too (their stream down or stalled), at most every 5 minutes (and at a reconnect of the stream, which asks REST again once). `[connectors.yahoo] enabled = false` stops every one of them.
- **federalreserve.gov:** public domain. Polled once a day, also across restarts and wakes (within a
  day of the last fetch the cache is used; it was fetched at every start and after every wake).
- **Forex Factory weekly export:** polled every 2 h.
- **RSS:** publishers' public feeds. Each is polled every 3 min with ETag / If-Modified-Since. Headlines link back to the publisher.

---

## 5. Keys and configuration

Keys are optional; each one unlocks one source:

| Key | Unlocks | Without it |
|---|---|---|
| `ALPACA_KEY_ID`, `ALPACA_SECRET` | TLT/HYG/IEF and the ETF reference quotes; the real-time news stream | Bonds follow the TMF proxy around the clock, anchored on TLT's real close (Yahoo history at start-up); credit drops out of the risk meter |
| `FINNHUB_KEY` | the live DXY, Finnhub news | No live dollar: the node shows ICE's DXY from Yahoo (about 10 minutes late) as of the start, marked stale |
| `FRED_API_KEY` | the 10Y yield tile and curve | No 10Y tile |

Put them in a git-ignored `.env` (copy `.env.example`), **or** point the config at an existing
`.env` instead of copying:

```toml
# moneyflow.local.toml (git-ignored)
[keys]
env_files = [".env", "../my-other-project/.env"]

[us_market]                       # the US stocks view (section 3.10): off by default
enabled = true
contact = ""                      # optional: your contact for Wikimedia's User-Agent (never filled in for you)
history_ext_hours = true          # the newest 10 sessions' pre- and post-market (EXT and ALL baselines)
night = "auto"                    # the night session (NIGHT), once this plan's data has shown it; "off": never
# sec_user_agent = "Name email"   # the SEC option (with "sec_sic" in classification): sent to sec.gov

[general]
local_timezone = "Asia/Karachi"   # the second clock; "" (the default) = this PC's own zone
us_23x5_first_trade_date = "2026-12-07"   # the US night session's first trade date (default); a later
                                          # date if the launch slips, "" for no night session
```
A `local_timezone` that is not in the tz database (e.g. "Asia/Islamabad"; Pakistan's is Asia/Karachi)
stops the start with a config error, like the other mistakes; it used to pass, and then every snapshot
failed (the API answered 500, the dashboard stayed empty).

Only the four key names above are read from those files. Other secrets in them, such as e-mail
passwords or exchange trading keys, are never loaded. Values are never printed, logged, cached or
served:
- `python -m moneyflow keys` shows only *set / missing*;
- every log line and every error string goes through a redaction filter;
- a test checks that no key appears in any API response.

**Configuration** is TOML:
- `moneyflow/default.toml` documents every option.
- Override it in `moneyflow.toml`, or in `moneyflow.local.toml` (git-ignored) for this PC.
- `[[series]]` entries merge by `id`. To add an asset (for example the disabled `copper`, `iwm`
  or `openai` series), set `enabled = true`, or add a new entry with a `source` and `symbol`.
- Each series' `calendar` (`all`, `weekdays` or `us_equity`) sets the days its σ is measured on
  (section 3.2). The default follows its trading hours.
- Connectors are switched in `[connectors.*]`.
- Auto-stop is set in `[server] idle_shutdown_minutes` (default 5; 0 = keep running), or per start
  with `--stay-running` / `--idle-minutes N` (`start.ps1 -StayRunning`).
- The notable-stock slot is set in `[stocks]`: `slots` (0 switches it off, up to 5), `z_min` and
  `score_min` (the rule), `scan_interval_s`, `keep_s`, `positions` (where each slot sits on the
  map) and `universe` (your own list of tickers replaces the default one).

```toml
[[series]]
id = "copper"
enabled = true

[connectors.hyperliquid]
enabled = true

[stocks]
slots = 2          # show up to two notable stocks
z_min = 2.5        # and only really unusual moves
```

---

## 6. Connecting other apps (API)

The service listens on `http://127.0.0.1:8765` (localhost only). Everything is read-only JSON.

| Endpoint | Returns |
|---|---|
| `GET /api/snapshot?tf=today` | Everything for one window (`1h`, `today`, `1w`, `1m`), or `tf=all` for all four |
| `GET /api/nodes?tf=1h` · `/api/nodes/{id}` | Assets (`bonds usd gold silver oil ndx spx btc eth stables`, plus `stock1` when a stock is picked; aux: `vix_proxy hyg ief`) |
| `GET /api/edges?tf=` · `/api/risk?tf=` · `/api/narrative?tf=` · `/api/tiles?tf=` | Parts of the read |
| `GET /api/history/{id}?grid=5m&hours=24` | Stored closes of one series (5m: 35 days, 1m: 1 day), each `[step end time, close, market open 1/0]`, for drawing your own charts. `stock1` gives the stock now in that slot (`&tf=` picks the window, default `today`) |
| `GET /api/news?limit=30` · `/api/fed` · `/api/events` | Headlines, next FOMC decision, scheduled releases |
| `GET /api/sources` · `/api/health` | Connector states and latency; process CPU/RAM, clock offset; `idle`: open streams, seconds idle and seconds until auto-stop |
| `GET /api/schema` | The JSON Schema (`moneyflow/schema/snapshot.schema.json`) |
| `WS /ws?tf=today` | A `{"type":"snapshot","tf":..,"data":{..}}` message every second. Send `{"tf":"1h"}` to switch. |
| `GET /sse?tf=today` | The same messages as Server-Sent Events (`event: snapshot`) |
| Webhooks | POSTs on `regime_change`, `strongest_flow_change`, `extreme_move` (|z| ≥ 3), optional `snapshot` |

Examples:

```powershell
Invoke-RestMethod "http://127.0.0.1:8765/api/risk?tf=1h"
(Invoke-RestMethod "http://127.0.0.1:8765/api/snapshot?tf=today").narrative.text
curl.exe -N "http://127.0.0.1:8765/sse?tf=today"
```

```python
from moneyflow.client import MoneyFlowClient          # standard library only
c = MoneyFlowClient()                                   # http://127.0.0.1:8765
snap = c.snapshot("today")
print(snap["risk"]["label"], snap["risk"]["score"])
for e in snap["edges"][:3]:
    print(e["from"], "->", e["to"], e["weight"])
```
See `examples/client.py` (REST and `--stream`) and `examples/webhook_receiver.py`.
`client.stream()` reconnects by itself (1 s doubling to 30 s) if the service restarts.

```js
const ws = new WebSocket("ws://127.0.0.1:8765/ws?tf=today");
ws.onmessage = (m) => { const s = JSON.parse(m.data).data; console.log(s.risk.label, s.edges[0]); };
```

**Snapshot shape** (abridged; the full schema is in `/api/schema`):

```json
{"schema": "moneyflow.snapshot/1", "generated_at": "2026-11-24T14:13:34.340Z", "timeframe": "today",
 "window": {"start": "...", "end": "...", "label": "since 17:00 New York Mon 23 Nov"},
 "nodes": [{"id": "ndx", "label": "Nasdaq 100", "price": 638.67, "change_pct": -2.10, "z": -2.01,
            "sigma_pct": 1.06, "sigma_method": "same-clock", "sigma_days": "NYSE trading days",
            "direction": "outflow", "status": "live", "age_s": 0.15, "latency_ms": 121,
            "source": {"id": "binance_fut", "name": "Binance USD-M perpetual", "symbol": "QQQUSDT", "proxy": true},
            "volume": {"rvol": 1.92, "net_taker": -15307890, "taker_buy_ratio": 0.48},
            "reference": [{"symbol": "QQQ", "source": "alpaca", "price": 635.76, "status": "closed",
                           "extended": {"symbol": "QQQ", "session": "post", "kind": "trade", "price": 636.41,
                                        "change_pct_vs_regular_close": 0.102, "age_s": 312, "prints": 14,
                                        "indicative": true, "label": "indicative, thin", "feed": "iex",
                                        "coverage": "IEX only: 08:00-09:30 and 16:00-17:00 New York, nothing at night"},
                           "extended_note": null}],
            "spark": [-0.04, 0.03, "..."], "no_edge": null},
           {"id": "oil", "label": "Crude Oil (WTI)", "z": -0.4, "...": "...",
            "no_edge": {"code": "neutral", "text": "No arrow: it moved -0.4σ, inside ±0.5σ, too small to count as money moving in or out."}},
           {"id": "stock1", "label": "DELL (notable stock)", "short": "DELL", "z": -3.29, "change_pct": -9.22, "...": "...",
            "slot": {"index": 1, "symbol": "DELL", "perpetual": "DELLUSDT", "universe": 78, "screened": 77,
                     "rank": 1, "eased": false,
                     "why": "DELL -9.22% today (-3.3σ) on 4.1× its usual volume: the most unusual move among 77 large caps.",
                     "screen": {"z": -2.92, "rvol": 4.06, "score": 5.85, "from": "hourly bars"}}}],
 "edges": [{"from": "spx", "to": "stables", "weight": 1.53, "share": 0.18, "corr": -0.65}],
 "stocks": {"slots": 1, "universe": 78, "screened": 77, "rule": {"z_min": 2.0, "score_min": 2.5},
            "picks": [{"slot": 1, "symbol": "DELL", "why": "(in the node's own numbers)",
                       "screen": {"z": -2.92, "change_pct": -8.95, "rvol": 4.06, "score": 5.85, "from": "hourly bars"}}],
            "candidates": [{"symbol": "DELL", "screen": {"...": "..."}}, {"symbol": "MDB", "screen": {"...": "..."}}],
            "not_listed": ["MA", "PG", "..."],
            "note": "..."},
 "risk": {"score": -83, "label": "RISK-OFF", "coverage": 1.0, "components": ["..."]},
 "narrative": [{"id": "bonds_bid_safety", "text": "Bonds are bid (yields falling) while stocks fall: a classic safety trade.", "level": "down"}],
 "tiles": {"vix": {"level": 29.59, "status": "delayed"}, "dxy": {"level": 103.86}, "us10y": {"value": 4.92, "date": "2026-11-20"}},
 "fed": {"decision_at": "2026-12-09T19:00:00.000Z", "countdown": "15d 04h 55m", "when_ny": "Wed, Dec 9, 2:00 PM New York"},
 "news": [{"title": "...", "source": "FinancialJuice", "age_s": 105, "tags": ["FED"]}],
 "sources": [{"id": "binance_spot", "state": "connected", "latency_ms_median": 89.6, "msgs_per_s": 13.4}],
 "meta": {"heuristic": true, "clock": {"offset_ms": -983}}}
```
`market` holds `us_equities` (the US day session: `pre`, `regular`, `post` or `closed`, the night reading
`closed`) and `us_session`: `{"session": "overnight", "trade_date": "2026-12-08", "next_regular_open":
"2026-12-08T14:30:00.000Z", "night_sessions_from": "2026-12-07"}`, the six sessions of section 4.1 with the
trade date (20:00 roll) while trading. An ETF's `extended` (on its reference row; on HYG, IEF and the bonds
node for TLT) is its newest pre-, post-market or night print while its regular session is shut, against
its regular close: display only, `indicative` always true, `null` when there is none. Both are additive:
the schema stays `moneyflow.snapshot/1`.

**Webhooks** (`moneyflow.toml`):
```toml
[webhooks]
targets = [{ url = "http://127.0.0.1:9000/hook", events = ["regime_change", "extreme_move"] }]
min_interval_s = 60
```
The US stocks view adds three events, sent only to targets that list them (confirmed data only; envelope
`moneyflow.webhook/1` with `data_schema: moneyflow.us/1`): `us_rotation_change` (the strongest flow-confirmed
sector arrow of weight 1 or more changes; at most every 15 minutes), `us_extreme_flow` (a sector or industry at
|flow z| 3 or more with rvol 2 or more; once a group a day) and `us_session_summary` (16:25 New York: the
market, the three strongest in and out, the arrows). A target that names one starts the view's confirmed lane
with the map, so the events come in a run nobody opens the tab or the API in. A rotation change inside the 15
minutes is sent once they are up if it lasts; each event carries its notices.

**The US stocks view's API** (when it is on; `moneyflow.us/1`, schema at `/api/v1/us/schema`, frozen: v1
changes are additive only; GET and a WebSocket, so the token, the Host allow-list and CORS apply as above):

| Endpoint | What |
|---|---|
| `GET /api/v1/us` | the index and capabilities (not a use: it does not turn the view on) |
| `GET /api/v1/us/status` | its state, lanes, freshness, budget, history's progress, refused symbols, errors |
| `GET /api/v1/us/snapshot?tf=today\|1h\|1w\|1m&level=sector\|industry_group\|industry\|sub_industry\|stock\|next&parent=us:mkt&session=reg\|ext\|all\|night&lane=confirmed\|live&sort=&limit=` | the groups (or stocks) of a level under a parent, with the parent's own figures (`parent_group`) and its `path` (1W and 1M: `session=reg`); `level=next`: what a click on the parent opens, its groups past any only child, or its stocks; `edges=relative\|absolute\|flow\|none` the rotation arrows (`edges`, and `no_edge` with each reason) |
| `GET /api/v1/us/movers?tf=&by=flow_z\|net\|rvol\|z&level=&n=` | a level's extremes on both sides (`top`, `bottom`); without `by`: by flow z, and by net for the stocks of TODAY and 1H (a stock has a flow z over 1W and 1M only) |
| `GET /api/v1/us/groups/{id}` · `/groups/{id}/stocks` · `/stocks/{symbol}` | one group and its children · its stocks (100 unless `limit=`, at most 500; `rows_total` and `truncated` say when the list is cut) · one stock |
| `GET /api/v1/us/taxonomy?depth=1..4` | the tree |
| `GET /api/v1/us/history/{id}?res=1d\|5m` | a derived series of a group: its sessions (the index chained from 100) or today's buckets; rows `[t, index, gross_usd, net_usd, confirmed]`, and for 5m `band_lo, band_hi` too (the past sessions' p10 and p90 at the same clock; `columns` names them); `session_points`: how many rows the whole session has (79; 43 when it closes at 13:00) |
| `GET /api/v1/us/export/{date}?format=json\|csv\|jsonl` | a session's group summary (one history holds, or today's once its day is over: from about 20:20 New York, 17:20 after an early close) |
| `GET /api/v1/us/search?q=&limit=` | stocks (by symbol and name) and groups (by name), each with its path |
| `GET /api/v1/us/sse?topic=snapshot\|group\|movers\|status&…` | a topic as Server-Sent Events (the event named after it), when it changes, at most every 5 s; while its data are not in (warming up, history still coming), an `unavailable` event `{"code", "message"}` with the reason, once a reason; an unknown id: 404 before the stream (a group gone mid-stream: a `not_found` event, then the end). `&funds=1` on a `lane=live` snapshot of the market (TODAY, 1H): between two snapshots also `funds` events, its `etf_activity` as the funds trade, at most every 2 s (`through`: how far it reaches) |
| `GET /api/v1/us/ws` (WebSocket) | `{"op":"subscribe","id":"s1","topic":"snapshot","tf":"today","level":"sector",…}` (the same parameters; `topic=group` takes `"group": <id>`) and `{"op":"unsubscribe","id":"s1"}`; `hello` first, then `{"type": <topic>, "sub", "gen", "data"}` when its data change, at most every 5 s (while they are not in, `{"type": "unavailable", "sub", "error"}` with the reason, once a reason); `fields` as a list or a comma-separated string; a socket that does not read for 5 s is closed (reconnect); at most 8 subscriptions a socket and 32 sockets, 64 KB a message |

`fields=core` (the main figures of each row) or `fields=net_usd,flow_z,...` trims the rows; `format=csv` gives
the rows (snapshot, a group's stocks, movers) as CSV. Each session the history holds is also appended once to
`data/cache/us/exports/groups_daily.csv` (its manifest `moneyflow.us.export/1` beside it names the sessions and
the size of their nets): group-level derived figures only. From Python, `MoneyFlowClient(...).us` (standard
library; `stream()` needs aiohttp):
`snapshot`, `group`, `stocks`, `stock`, `movers`, `history`, `export`, `poll` (ETag: `(changed, data)`) and
`stream` (the WebSocket, reconnecting by itself); `examples/us_client.py` reads it over REST, `--stream` and
`--files`.

Ids are opaque: `us:mkt`, `us:sec:<code>` (`us:sec:00` Unclassified), `us:igp:`, `us:ind:`, `us:sub:`,
"other" pseudo-groups ending in `x`, `us:stk:<SYM>`. The API answers **confirmed** data unless asked
`lane=live`, each read to where its lane's data reach (`window.end`; `window.auction_pending` while the
closing auction's bucket waits for SIP on the live lane). Answers carry an ETag (`If-None-Match` gives 304);
400 lists the allowed values, 404 an
unknown id, 503 `us_market_unavailable` while it warms up (or loads the last session) or when it failed.
Every payload carries its notices (estimate wording, the GICS® and Wikipedia attribution, Alpaca's
personal-use terms).

**Sharing on your LAN** is off by default. It needs both `server.host = "0.0.0.0"` and a
`server.token`; the config refuses one without the other. Requests whose Host header is not
localhost are refused, which protects against DNS rebinding.

---

## 7. The dashboard

A single page in `moneyflow/static/`: plain HTML, CSS and JavaScript, no framework, and **no
external requests** (no CDNs, no web fonts).

**Rendering**
- The network is drawn into an off-screen canvas **only when data changes** (once a second).
- The visible canvas copies it and draws the moving particles at **≤ 30 fps**.
- Animation **stops while the tab is hidden**, when MOTION is switched off, or when Windows asks
  for reduced motion. The news wire pauses too.

**Interaction**
- Hover a node (or **tap** it on a touch screen) to see its price, source, data age and latency, plus a larger chart of the move.
- On a **phone** the map re-flows into two columns with shorter labels and compact badges. The legend moves below the map.
- The news wire shows headlines immediately and loops seamlessly. New headlines join at the end of a
  loop, so it never jumps back; with MOTION OFF or the OS asking for reduced motion (the wire stands
  still) they are shown at once, and a moving wire held under the mouse shows them after two loops at
  most. Each headline's age is counted from when it was published and kept current every 15 s. (A still
  wire kept the page load's headlines, ages frozen, for as long as it was open: "60s ago" on a 2-hour-old
  headline.)
- The hover card also shows:
  - the move and σ in all four windows, and the typical 1σ move;
  - relative volume and net taker flow;
  - funding and open interest;
  - the reference quotes with their basis;
  - the stablecoin supply change and the DXY's FX legs.
- The status strip shows every connector. The footer shows the PC clock correction, market hours,
  and the service's own CPU and RAM.
- The window choice and the motion setting are remembered in the browser.

**The page's own cost.** The page measures itself: type `__mfPerf.report()` in the browser
console. On 24 Nov 2026 it measured:

| Work | Time |
|---|---|
| One animation frame (blit + about 100 particles) | 0.25 ms |
| Redrawing the network when data arrives (once a second) | 1.4 ms |
| Updating the panel (once a second) | 1.1 ms |
| Parsing each ~87 KB update | 1.0 ms |

At the 30 fps cap that is about **11 ms of script per second, roughly 1% of one core**, plus the
browser's own compositing, which the page cannot see. With MOTION off it is about 3.5 ms/s. A
hidden tab only parses updates and draws nothing.

---

## 8. Performance

Measured on this laptop (Intel i7-10510U, 4 cores / 8 threads, 16 GB, Windows 10, Python 3.13)
with all default sources live:

CPU is given two ways: % of one logical core (Task Manager's *Details* tab) and % of the whole
machine (its *Processes* tab, 8 logical cores).

| Run (24 Nov 2026, US session) | CPU, one core: mean / median / p95 | CPU, whole machine | RAM (working set) | Private |
|---|---|---|---|---|
| **Headless, final config** (8 min) | **2.5% / 1.6% / 6.2%** | **0.31%** | **75-83 MB** | 62-67 MB |
| **+ 1 WebSocket client** (8 min; the load of one open dashboard: a full ~87 KB snapshot every second) | **3.7% / 3.1% / 7.8%** | **0.46%** | 78-82 MB | 61-65 MB |
| Headless, first config, first hour after the open (10 min; also streamed IEF/HYG bid/ask, since dropped) | 3.9% / 3.1% / 9.3% | 0.49% | 75-79 MB | 60-63 MB |
| **With the notable-stock slot** (25 Nov, pre-market, 10 min; 2 picked stocks live, 1 dashboard open) | **2.65%** / — / 6.2% | **0.33%** | 81-87 MB | — |

The large-cap screen costs no measurable CPU (one bulk request every 5 minutes, about 25 KB compressed, and a small hourly top-up) and about 5 MB of memory.

- **25-minute soak** (after the verification fixes, with the dashboard tab connected): 50 samples, 30 s apart.
  - Memory flat: 75.6 MB at the start, 74.2 MB at the end, 78.6 MB at most.
  - CPU averaged 3.6% of one core (at most 7.5%).
  - Every asset was live in every sample, with zero source errors.
- **Start to ready:** 9-21 s from the history cache.
- **Threads:** 18.
- **Peaks:** occasional single-second peaks of 12-22% of one core come from the periodic jobs:
  - parsing RSS (9 feeds every 3 min);
  - DefiLlama's 0.6 MB stablecoin list (hourly);
  - re-estimating σ (once a minute);
  - saving the history cache (every 10 min).
- **Load at the US open:** about 180 messages/s across all feeds. Binance BTC/ETH trades alone
  were ~90/s. `trade_stream = false` under `[connectors.binance_spot]` drops them in exchange for
  BTC/ETH prices up to ~2 s old.
- **Browser side:** see section 7 (measured in the page).

Why it is light:
- **One asyncio process.** No busy loops: every wait has a timeout.
- **Light streams.** Binance futures use 1 s index prices and 1-minute klines rather than every
  trade, Coinbase uses its 5-second batch channel, and Alpaca news is filtered.
- **Cached computation.** σ is recomputed once a minute, correlations every 10-30 s, volume
  baselines every 30-120 s.
- **Snapshots only when wanted.** They are built for the 1-second push only when a client is
  connected, otherwise on request.
- **Fixed memory.** Ring buffers of about 0.2 MB per instrument.
- **History cached on disk.**

Measure it yourself:
```powershell
python tools/measure_resources.py --minutes 10              # headless
python tools/measure_resources.py --minutes 10 --clients 1  # with one dashboard/WebSocket client
```

---

## 9. Recovery after sleep or network loss

- **Dropped or silent feeds.**
  - Every websocket reconnects with exponential back-off and jitter: 1 s doubling to 60 s, reset after a healthy minute.
  - A feed that goes silent beyond its idle limit counts as dead. That catches half-open TCP connections after Wi-Fi loss.
    - The limit is 45 s for Binance futures and 60 s for Binance spot. For FX it is 2 min and for IEX 10 min while their market is open.
    - It is an hour while their market is closed: silence is normal then.
  - aiohttp heartbeat pings check the peer.
- **Sleep or hibernation.**
  - A watchdog notices the wall clock jumping (more than 25 s in a 5 s tick).
  - It then clears the DNS cache, re-syncs the clock by NTP and **kicks every connector** into an immediate reconnect.
  - Then it **back-fills the missing history** from the exchanges (below).
- **What a sleep or a network outage leaves behind.**
  - A step counts as data only if its feed covered it: a message, or the feed's own heartbeat (a
    quiet market on a live feed is fine). A step that passed while the PC slept or the network was
    down is **empty**: no price, not live. It is never the last price carried forward as if it
    traded, which made σ too low and the history differ from the exchange (the 25 Nov night).
    Computed series (the dollar, bonds, the stablecoin share) are live only where their inputs are.
  - The first tick after a sleep takes nothing heard since the wake as covering the time asleep.
    After a wake every overdue timer fires at once, and when the Alpaca REST fallback's round came
    first (in about 1 of 100 to 120 simulated wakes with the stream up, the review found) the whole
    time asleep counted as covered: an ETF that had traded held its pre-sleep price there, flagged
    live, with no gap (1H +0.43% where the truth was 0; after a night asleep, TODAY +0.61% the next
    morning). A round of the fallback that asks counts as the ETFs' feed heard; one that stands by
    (the stream up, the market shut, the stream connecting or refused) counts as far as the network
    is known up: the newest message of any stream, or a trade answer of its own (other pollers' data
    can come from their cache). The fifteenth round counted no standby round: with the stream refused
    (406: another copy holds the key's one stream) or unreachable nothing then told of the feed
    outside a session, so a session slept over was carried, not back-filled, and a trading day with
    no trade at all (an unscheduled closure, IEX silent) ran a back-fill about every 67 s. The
    sixteenth counted every one as now: a round in the half-minute before a dropped connection is
    noticed covered the next minute, and one across 16:00 the 15:59 minute and the night after it,
    at the price from before the outage. A stream connected but silent for a minute in a session (no
    trade or quote: a reconnect's login is none) is asked about every 20 s, as a dropped one (one
    request a round): a stalled stream's minutes get real prices, and on a day nothing trades the old
    trades are a real answer all the same. Asked once a minute, as when standing by beside a stream
    that delivers, and stood by for a round at each of its reconnects (its idle limit, every 10
    minutes), a stalled stream's minutes each held the trade of the minute before, flagged live: in
    the review's 25-minute stall 25 of 25 wrong; now 1, its first, which ends before the minute's
    silence is noticed (about 3 requests a minute meanwhile).
  - That holds before an ETF's first trade of the run too, once its feed has reported (any message:
    the stream's login counts). Started on a weekend or before the open, with the PC then asleep (or
    the network down) over one or more sessions, an ETF had those sessions carried from the cache's
    close: not live, but with no gap, so they were never back-filled; 1H read the night's move as
    the hour's, and after days away TODAY the whole move since the cache. An ETF with no feed at
    all (no Alpaca key: its history comes from Yahoo) has its sessions carried from its last close,
    as before.
  - After a session minute an ETF's feed missed, its close is unknown, and so are the shut steps after
    it (not live, no gap: the session's gap is what gets downloaded), until a session print or a
    download that covers the gap fills them with the close (also one that comes after the gap was
    given up). They held the price from before the gap, and when the back-fill's answer had no bar for
    the ETF (an Alpaca anomaly, then given up after that one attempt) they stayed: TODAY read the move since the gap began, status live, until 17:00 New York
    (+0.96% where the truth was -0.04%). A cache's empty shut steps are filled with the session's
    close when it is loaded, but not across an empty session step.
  - A **back-fill** downloads the empty steps. After a failure (DNS down after waking, no network)
    it retries after 30 s, doubling to 15 min, and 10 s after a feed delivers again (time for the
    feeds to settle; also when that happens during a download, on the first live price after a
    start whose download failed, and before an ETF's first trade when its stream reports in a
    session again). While the network is down (nothing heard since an attempt began: no stream's
    message, no poll answered) it asks nothing until a feed is heard again, then at once: on the
    back-off every attempt failed at once all along an outage (a start offline from 9:15 to 16:30 New
    York: 59 Alpaca requests, 2 now, also in the default config). A poll round with no answer counts
    for nothing: RSS's round in which every feed failed is a failed round (it ended the wait every 3
    minutes in the default config, 80 attempts in a 4-hour outage where 1 is enough, and showed RSS
    green), and the stock screen's rounds waiting for the map's history ask nothing. Once the feeds
    deliver again, the back-off starts again from
    30 s (grown over an outage, an answer just after it that missed one ETF waited up to 15 minutes
    for the next). It
    stops only when nothing is missing, or when three answers in a row had no data for a gap: the
    exchange has none there (given up at the first, an answer that missed one ETF once left its
    session unknown for good). A gap that appeared during a download was not asked for, so it is the
    next attempt's; a gap older than the history starts at its oldest step. It runs
    in the background: it never holds up the auto-stop, and it stops with the app. Its state is
    under `/api/health` (`backfill`).
  - It downloads only the instruments with gaps, each from its own gap (after a sleep of many
    hours, from its newest value, not 35 days back). The dollar's six FX legs have no history of
    their own: a gap in them is downloaded from Yahoo's quotes of the same six pairs (EURUSD=X ...:
    1-minute bars over the gap only, one request a pair, the 5-minute closes from them), and the dollar
    over the gap is computed from its legs again. While a leg's feed stays down (Finnhub refusing this
    copy, or its stream down with the network up), every minute is a gap: it is refilled from Yahoo's
    quotes at most every 5 minutes (one request a pair), never over a minute the feed covered again
    (Yahoo's newest bar can still be forming), and a back-fill that refilled only the FX legs writes no
    file (their files are not read at a start; the journal each minute carries their steps). It was a
    back-fill and a full rewrite of every cache file each minute: in an hour refused, 59 back-fills,
    64 full saves and 354 Yahoo requests; now 12, none beyond the 10-minute saves, and 72. After a
    start, with a Finnhub key, each leg still without a price 15 s after the start's download
    (Finnhub's first ticks normally price them by then; at once while Finnhub refuses this copy) takes
    the last hour of Yahoo's quotes of its pair, every leg at once (not over FX's shut hours): with
    Finnhub refusing this copy from its start the legs had no price, nothing was asked, and the dollar
    kept the start's ICE value all day. It is not part of the start's download: six requests in a row
    there held "history ready" back at every start (with Yahoo slow, +11.0 s and +14.0 s instead of
    +9.0 s; now +9.0 s). Without a key the legs never tick: priced once, they were carried all run,
    the dollar's grids a flat line (231 of 235 minutes wrong, 1H +0.00% with z 0, stale instead of
    warming up); now they keep no price, and the dollar shows ICE's. Before, a gap in the dollar
    re-downloaded ICE's DXY (Yahoo), 60 days
    each time, about 10 minutes late: a short Finnhub outage's minutes were given up at once as "no
    exchange data" (unknown for good), and with Finnhub refused while the network was up (a second
    copy holding its one stream) every new minute started a back-fill of its own: 60 an hour, each
    with ICE's 60 days and a full cache save. ICE's DXY is still the dollar's history at the start,
    and the back-fill's when Yahoo's FX quotes fail or the gap runs over FX's shut hours (5 sessions
    for a recent gap): the part of the gap past its last bar then waits for a later answer, asked once
    ICE (as late as it was) has the gap's start, or on the back-off while another instrument waits
    too; ICE stopping short of the gap (a holiday of its own while FX trades) is given up after three
    answers. The stale-close rule
    above holds for every market with shut hours, the FX legs too: one that slept over Friday's
    17:00 close holds an older price than the close all weekend, so its shut steps after the gap are
    unknown. While FX is shut and a leg is stale, the dollar's price is its own close (ICE's, once
    downloaded), held over the shut hours, instead of the formula on the legs' stale prices, until
    they print again on Sunday at 17:00. In the review's case (the legs stale from Friday 15:00, ICE
    0.3% higher at the close) the price read -0.30% against ICE's all weekend: TODAY -0.30% after a
    wake on Saturday at 1:00 (true 0), and 1W and 1M 0.30% off whenever the wake; now 0.00% and ICE's
    close. An attempt that got
    nothing does no more work; one that did rebuilds only the computed series it fed, each from its
    inputs' gap, and writes the cache off the event loop (each attempt used to stall the app for a
    second or more).
  - The time the app was off counts as a gap too, from the first moment its market was open (an
    ETF whose market stayed shut has nothing to download), in the 1-minute grid as well (a cache
    older than the day that grid holds leaves it empty; from its first open minute there too: at a
    closed one, a Sunday or 2:00, the download never covered it and every such start fetched each
    ETF again for nothing). If the first download at a start fails,
    the retry still fetches it, and meanwhile the cache's last close is not carried as data (it
    stood in as TODAY's start price for a whole session, and after 30-48 hours off TODAY read +44%
    and 1H +94%).
  - An instrument's price is the newest it knows: the cache's last data (not the close carried after
    it), a live price, or a downloaded bar newer than either. A sleep or an outage over an ETF's
    close used to leave the pre-outage price (live data had come, and after the close nothing else
    corrects it): the back-fill wrote the close into the history, the roll carried the old price over
    the night and weekend, and Monday's TODAY read +1.0% on an unchanged ETF. Without a key, an ETF's
    Yahoo history is carried on through the hours its market was shut since its last bar (not over
    open ones: a delayed feed's minutes are unknown).
  - **An ETF's history is its regular session**, as its live series is: Alpaca's IEX bars include
    pre- and post-market prints, which are kept aside (the latest as the extended reading, like a live one)
    while the session's close is carried over those hours. Stored as closes, Friday evening's
    prints were carried all weekend and became Monday's TODAY reference (0.46% off in this PC's
    cache, with the price on the session). A cache written before this (format version 2 or older)
    is rewritten when loaded: each step outside the session takes the session's close (unknown
    before the first session step a grid holds; there a price is read from the 5-minute grid).
  - IEX has bars only for minutes that traded, so no bar between where a download began and its
    first bar means no trade: the last close is carried there, and no gap is left. The same holds
    for an answer with no bar at all for an ETF (a weekend, a holiday, a start before its first
    print) over shut hours, and over open ones up to the ETF's own limit: twice the longest stretch
    of 5-minute session steps without a trade (no traded volume, the close unchanged) in its last 35
    days, 15 minutes at least. A price that held while it traded is not such a stretch (six equal
    closes gave HYG 50 minutes, though it traded in five of them), nor is the app's own "no trade"
    fill of an empty answer, which is not live (counted, each one raised the limit: SPY's from 15 to
    20 and 30 minutes over two). On this PC's cache: SPY, QQQ, IWM, GLD, TLT, HYG 15 minutes; SLV
    20; VIXY 30; IEF 40; USO 50; UUP 210 (it often prints nothing on IEX for 50 minutes after the
    open). So an answer without SPY over a 30-minute outage (the review's case) is taken for the
    venue's gap: those minutes stay unknown and are fetched again (then given up as "no exchange
    data"), not filled with the last price as if nothing had traded. Unless the venue says otherwise:
    for an ETF with no session bar in an answer that spans session time, Alpaca's latest trade of
    it is asked (one request for all such ETFs, with a key; none at night or on a weekend), and a
    stretch from after that trade had no trade, whatever its length. An ETF whose close changed
    every 5 minutes lately (a limit of 15 minutes) and that first prints at 10:00 got a hole for
    9:30-9:50 at a 9:50 start, one more download and "no exchange data"; in the review's runs (5
    thin ETFs; starts at 9:50 on a Monday and the Friday after Thanksgiving, and 10:30 with the first
    print at 10:45) each had 25 to 65 unknown 1-minute steps since 9:30, now none, with 3 requests
    instead of 4. SPY missing from an answer while the venue's latest trade of it is recent is still
    the venue's gap. Other symbols' bars in the same answer were considered as the signal, but they
    cannot tell a thin ETF that did not trade from a liquid one whose bars the venue lost. A thin ETF's first trade after
    9:30 left a gap (fetched again, then given up), also with the start before that trade; a cache
    saved on a Saturday left the weekend empty until Monday's first bar, and with no bar at all
    since, the time off stayed empty (every ETF's TODAY unknown all day). A cache can hold such an
    empty night or weekend: filled with the session's close when loaded.
  - A back-fill's 1-minute download is one day long; the 5-minute one reaches back to the gap. So
    after a download the 1-minute grid's shut hours before its first bar take the 5-minute grid's
    close: after a wake in a session a day or more after an ETF's close (a weekend, a holiday) they
    kept the pre-sleep price, and TODAY read the move to the close slept over all session. The
    1-minute download begins on a 5-minute boundary: begun inside a 5-minute step (a day before a
    start at 10:01:30, so at 10:02:30), its carry up to the first bar came from the 5-minute grid's
    close before that step, and a quiet ETF's print in the step's first minutes was missed (10:02 to
    10:06 read the 10:00 price, not the 10:01 print).
  - Empty steps in the cache (a past outage) are downloaded at the next start. A cache written
    before this fix (format version 1) can hold a sleep's flat stretch flagged live, so its whole
    range is downloaded again once. So is an ETF's cache of format 4 or older: it can hold sessions
    slept over before the ETF's first trade of a run, carried from the close before (not live, no
    gap, never fetched). That download is a gap at the cache's first value, which nothing in the data
    shows: the gaps a download has yet to fill are saved with the cache, and one older than the
    history starts at its oldest step. A first start whose downloads failed for a few minutes (the
    network down for 6, an Alpaca error for 40 s) dropped it as older than the history, and one
    stopped before they succeeded saved the cache in the new format: either way the one-time download
    was lost for good, and a week later 1W read SPY +1.13%, HYG +0.73%, IEF -0.27% (true 0).
  - A picked stock whose history failed to download, and a kick a connector got while busy, are
    not left to their back-off either: a recovered feed retries the stock at once, and the kick
    ends the connector's next wait.
  - With no dashboard open, it stops by itself within 5 minutes of the PC waking (auto-stop,
    section 1). An open dashboard reconnects within that time and keeps it running.
- **Pollers** back off on errors (10 s doubling to 15 min) and recover by themselves.
- **Rate limits:** a `429 Too Many Requests` answer makes that source wait at least 5 minutes (or its `Retry-After`) before asking again.
- **Restarts reuse fresh data:** the slow sources are cached in `data/cache/`, so frequent restarts stay far from the sources' limits:
  - market cap 10 min, stablecoin supply 1 h, FRED 6 h, calendar 2 h;
  - the FOMC calendar is also cached.
- **No network at start-up:** history is retried as soon as the network is heard from again (a stream's message or a poll's answer; until then nothing is asked, four hours at most), and every 1 min (then 2, 4 … up to 15 min) while the network is up, until every instrument has it: its whole window, not only the minutes since the start.
- **A first download cut short** (the app stopped during it, the network down, a crash): each
  instrument's cache records how far back its downloads reached (`"from"` in its file). A window no
  download covered is downloaded from its start (35 days back), at the next start and by the retries
  above, not from the newest value: minutes of live or carried data are not its history (each start
  used to download from them, and the 35 days never came). A market with nothing older (a new
  listing) is covered by that download all the same: it is not asked again. A cache written before
  this did not record it: its first value is taken as its reach (for an ETF, with the shut hours
  before it).
- **A market that opens before its feed was heard** (started offline before the open): its session
  steps are gaps, downloaded once the network is back. They were carried at the pre-open price and,
  the downloads starting from the newest value, kept for 35 days (1W read SPY +1.000% a week later,
  true +0.613%). For an ETF with an Alpaca key (its session can be downloaded, and its REST fallback
  tells a refused stream from the network down), and for an FX leg with a Finnhub key and Yahoo on
  (filled from Yahoo's quotes of the pair, below). An ETF without a key is carried, as before, and so
  is an FX leg with Yahoo off. A Finnhub refusing this copy (another copy holds the key's one stream)
  is a feed that does not deliver: its legs' minutes are gaps, refilled from Yahoo's quotes every 5
  minutes.
- **Another app holds Alpaca's single stream:** the free plan allows one, and Alpaca refuses the second with code 406. The service waits 5 min between retries and meanwhile polls the latest IEX trades over REST every 20 s while the network is up. With the network down (nothing heard for 30 s: no stream's message, no poll answered) a failed round backs off, 10 s doubling to 15 min, and the wait ends as soon as anything is heard again: in a 4-hour outage 22 requests instead of 713, and the ETFs' first price 2.1 s after the network's return (9.9 s before).
  - It waits for Alpaca's login answer before subscribing, so a refusal is never mistaken for bad keys.
  - The fallback's status says what it is doing ("standby (stream connected)", "standby (US market
    closed)", "polling (stream down)"); it was cleared right after each round, so the sources panel
    showed nothing.
- **Alpaca refuses the keys** (HTTP 401 or 403 from its REST API, 402 at the stream's login): the
  first refusal marks them, and from then on the ETFs are read as without a key: history from
  Yahoo, their steps carried, not covered by the stream's or the fallback's messages (an error
  message used to count as coverage), and nothing asks Alpaca again (every start-up retry and
  back-fill asked and failed, 32 requests over a morning in the review's run). The sources panel
  says why ("Alpaca refused the keys: ETFs are read without a key (Yahoo history, no live prints)").
  A later login that succeeds (a hiccup on Alpaca's side, the keys renewed) reads the ETFs with the
  key again (they stayed keyless until a restart), and the session minutes carried meanwhile are a
  gap from the first one since the refusal, downloaded with the key. A refusal of Alpaca's REST API
  after a login the stream accepted refuses REST only (a REST-only permission or feed problem, an
  incident on its REST side): the ETFs' history and daily closes come from Yahoo, the stream keeps its
  prints, and the REST fallback asks nothing; each later accepted login asks REST again once.
  Meanwhile the ETFs' feed is their stream alone: down, refused (406) or stalled (silent over a
  minute in a session, as the REST path asks after that), its minutes are gaps, refilled from Yahoo
  at most every 5 minutes. The fallback's standby counted other streams' messages as theirs: over a
  dropped stream the last print was carried into every minute, flagged live, never back-filled, and
  so cached (a 30-minute 406 drop: 30 of 30 minutes wrong, flagged live; now 30 right, refilled 6
  times, 120 Yahoo requests over the drop and 20 when the stream came back).
  Refusing the stream too, the back-fill at such a login read the ETFs as without a key again 15 s
  later, stale until the close. Refused before any accepted login, the keys are refused everywhere,
  as above.
  What the ETFs had heard of their feed before the refusal is forgotten: the refusal comes a round
  trip after the first tick, and with that feed time every session minute became a gap, back-filled
  from Yahoo each minute all session (20 requests and a full cache save each time, about 390 a day).
  - Tested live: the bonds node stayed **live** through the REST fallback, at a data age of about 20 s.
- **Finnhub also allows one stream per key.** A second copy of this service, or another app using the same key, takes the slot, and Finnhub refuses the first with HTTP 429 (seen live on 24 Nov 2026).
  - Any websocket refused with 429 waits at least 2 minutes before retrying instead of hammering, and its status says why.
  - **Run one copy at a time;** other apps should read this service's API rather than open their own Finnhub or Alpaca streams.
- **Closing the window or Ctrl+C / Ctrl+Break:** a graceful stop that saves the history cache. Tested: exit code 0 in 1.2 s, cache written.
  - The feeds stop first, then the port is freed, then the cache is saved (the log says how long it
    took), and then open dashboard tabs and SSE apps are closed ("going away") and the server shuts
    down. The save is the stop's slow part: about half a second, 1-1.5 s with every core busy, since
    it writes 8 files at once (one at a time it took about a second, and 4-13 s on a busy PC in the
    reviews' runs; earlier it took twice that: no rounding of every value now, a slice of each ring
    buffer, `orjson` when installed).
  - Measured with the real `serve()` (33 instruments) and a tab or an SSE app connected: the save
    starts at once and the process ends 0.5-1.6 s after Ctrl+C. Before, the save waited for the
    open streams (41 s for a tab, 122 s for an SSE app, the process lingering as long), and a second
    Ctrl+C meanwhile, or Ctrl+Break then Ctrl+C, ended it with nothing saved.
  - **A second Ctrl+C during the save** is noted ("still saving the history cache...") and the stop
    goes on; once the save is done Ctrl+C acts again. It used to cut the save short (11-27 of 33
    files written in this round's runs, the server's shutdown skipped).
  - **Closing the console window:** Windows ends the process about 5 s after the window closes,
    whatever runs. The process was gone within 0.03 s with nothing saved: the C runtime's handler
    for that event returns at once. A handler of its own now starts the stop and holds the process
    until the cache is saved, first on this path: saved in 0.4-1.0 s, then Windows ends the process
    (its exit code is then 0xC000013A). Tested by closing the console window (WM_CLOSE, what its X
    button sends), through `start.bat` too, and during a stop already under way (after Ctrl+C,
    Ctrl+Break or the auto-stop: that save used to be skipped).
  - **The console is written from a thread of its own.** A console window with a text selection (a
    click in it with QuickEdit on, Windows' default, or Edit > Mark) holds every write to it until the
    selection ends: a log line written meanwhile froze the whole service (the API did not answer),
    and a window closed in that state saved nothing. The service now runs on, and the lines appear
    once the selection ends. At a stop under a selection the process waits up to 2 s for them and
    then ends normally (the log file has every line); it used to end in "Fatal Python error" once the
    selection ended. The log file also says when a window close started the stop ("the console
    window is closing: saving the history cache first...").
  - **The limit:** Windows ends the process about 4.5 s after the close, saved or not. The close
    writes only what changed since the last full save, to the journal (below): one small file
    write, 0.03-0.14 s, and 0.12-0.30 s with every core busy (8 processes spinning), where writing
    every file (33 instruments, 12 MB, 8 at once) took 1.0-1.2 s and 1.6-2.2 s in the same runs
    (this PC was running tests meanwhile; 0.43-0.53 s on an idle one). Only an instrument without a
    file of this format yet is written whole (the first close after updating, or one picked during
    the first download). The full saves every 10 minutes stay one file at a time, in a worker thread:
    nothing waits for them.
  - **Logging off or shutting Windows down** ended it without the final save: Windows does not call
    the console handler in this process then (`user32.dll` is loaded by its imports, so it counts
    as a windowed program), and such a program hears of a session's end as window messages. A
    hidden window of its own, on a thread of its own, now gets them: `WM_QUERYENDSESSION` (may the
    session end?) is answered yes and changes nothing, since another program can still cancel it;
    `WM_ENDSESSION` (it ends: Windows ends the process once the message returns) starts the stop,
    which saves the cache first, and returns once it is saved, giving "Saving the history cache" as
    the reason Windows shows if that takes long (30 s at most). Tested on the real app (keyless, 23
    instruments) by sending its windows the messages Windows sends at a logoff, then ending the
    process as Windows does: 23 of 23 files saved before the message returned, 0.13 s after it was
    sent (0.94 s with every core busy); the log says "Windows is ending the session (logoff or
    shutdown): saving the history cache first...". Before, the process had no window of its own to
    tell: nothing was saved. Also tested through Windows' Restart Manager, the API that ends running
    programs the way a logoff or a shutdown does: a test copy (classed as a console program) heard
    the session's end, saved (0.9 s, on a PC running three copies and tests) and stopped, 1.8 s after
    the request.
- **History** is saved to `data/cache/` every 10 minutes and after each download, every instrument's
  file. Each minute, what changed since (the steps closed, their gaps, how far back the downloads
  reach) is appended to a journal, `journal.<process id>.jsonl`, one line flushed to the disk: a
  forced end (the process killed, a crash, a power cut) loses about the last minute, not the 10 since
  the last full save (a test copy killed hard: its newest steps 33 s and 59 s old, where 223 s before;
  about 270 KB and 0.3 s of CPU an hour). Each file has a generation, and each journal entry names
  the one it was made against: the next start reads each file, then the journal's entries made
  against it (an older file's entries, or a line cut short, are skipped). A full save of every
  instrument makes every entry older than the files: the journals are removed, those of copies that
  have ended too (also one with a stock this run does not have: picked again, a stock downloads from
  its newest cached value; kept, such journals stayed up to 40 days and were read again at every full
  save and every pick's load). A running copy's journal is its own. When Windows keeps refusing to
  replace one file (read-only, or held open without delete sharing), that instrument's entries are
  kept, merged into one in this process's journal (3 hours of a refusal: 2 KB, where every minute's
  line of every instrument had piled up: 331 KB), and its data comes back at the next start. An
  instrument with minutes but no 5-minute step yet gets a file too. At a close (a window close, Ctrl+C, a logoff),
  what changed goes to the journal (above). The files are written in a worker thread, from the list of instruments taken on the event loop (which picks
  and drops stocks meanwhile: reading its live list from the thread failed), one save at a time. An
  error in a housekeeping round is logged and the next round runs (one failed save had ended wake
  detection, back-fills and saves for the rest of the run). Each process writes its own temporary
  files: a copy started while another still saves (the port is freed first) cannot write into its.
  Windows refuses to replace a file another process has open (a copy loading the cache at its start):
  the replace is retried for up to 0.75 s, then its temporary file is removed. A temporary file no
  save writes any more (its process ended, or ten minutes old) is removed at the next start.
- **Tests:** `tests/test_reconnect.py` checks:
  - reconnection after server drops, after silence and after a `kick()`;
  - poller back-off;
  - the resume path;
  - that the sleep gap is re-downloaded, not left flat, through the production path (housekeeping
    sees the wall clock jump and the wake starts the back-fill). That bug was caught here: the
    1-second tick had already filled the gap with the pre-sleep price;
  - a wake with DNS failing for the first two tries: the gap ends filled with the exchange's prices,
    and no step is left carried as live (it was empty, not live, meanwhile);
  - an outage while awake, back-filled once the feed is back; a recovered feed waking the back-off
    once, not every 5 s; a gap the exchange has no data for given up, not retried forever;
  - a quiet market on a live feed staying live (the heartbeat); and (`tests/test_series.py`) a
    computed series not live while an input was down (the bonds, and any computed series);
  - an old cache with a flat night flagged live, downloaded again; and (`tests/test_idle.py`) the
    auto-stop firing on time while a back-fill keeps failing;
  - the dollar re-downloaded from ICE when its FX legs have a gap (TODAY starts again); a failed
    first download keeping the time off as a gap (none for an ETF over a weekend); a long sleep
    downloaded from each instrument's own gap; an attempt that got nothing neither saving nor
    rebuilding; the wake and housekeeping entry points; a gap found mid-download fetched next; a
    recovery during a download, or a kick while busy, not lost; an ETF covered by its REST
    poller's heartbeat;
  - the cache written in a worker thread while stocks are picked and dropped, two saves taking
    turns, housekeeping going on after an error; a newer gap of the same instrument fetched, not
    given up; the minutes after a failed start unknown, also after more than a day off; the first
    live price waking the back-fill; the downloaded close as the price (an ETF from Alpaca and from
    Yahoo, the dollar, a perpetual), never a bar still open or a pre/post-market one; the cache's
    price dated at its last data; Yahoo's history carried over shut hours only;
  - an ETF's pre- and post-market bars kept aside (TODAY, 1H and 1W unchanged on an unchanged ETF,
    also with a cache saved on a Saturday), an older cache rewritten to its session closes, a thin
    ETF's late first trade covering its gap; the 1-minute gap from its first open minute and no
    back-fill after the start-up download; without a key, TODAY's start all weekend; one wake of
    the back-fill per recovery, not per live price; housekeeping's save in a worker thread; the
    port freed before the final save, and two processes saving the same file at once;
  - a download with no bar at all carrying the close (a Saturday cache, a start before a thin ETF's
    first trade), an older cache's empty night filled, a format-1 cache rewritten like a format-2 one;
    a sleep over the close: the back-fill's newer close replacing the stale live price and what the
    roll carried of it; the first five minutes of a session; a refused replace retried and stale
    temporary files removed; and (`tests/test_idle.py`) the stop with a tab and an SSE app connected
    (the port free during the save, the save first and at once, the streams told to go away) and
    the console-close handler saving first;
  - a logoff or a shutdown (the hidden window: a query changes nothing, a cancelled end nothing, the
    end returns only once the cache is saved, through the real `serve()` too); the final save's
    files written several at once, in the order the next start reads them; refused Alpaca keys (one
    request, then the ETFs as without a key); the downloads' bars closed by the corrected clock; an
    FX leg's unknown weekend after a gap over Friday's close and the dollar on ICE's close over it;
    the venue's latest trade for an answer without a bar (and none asked over a night);
  - a first download cut short, downloaded from the window's start at the next start (also from a
    cache written before the downloads' reach was recorded: its first value, and for an ETF the
    shut hours before it); one that failed, retried from there in the same run; a new listing not
    asked again; the ETFs' downloads (Alpaca, Yahoo) and a picked stock's recording their reach; an
    ETF's session before its feed was heard downloaded once the network is back, at 11:00 and after
    the close (the night after it the session's close), none without a key nor for an FX leg; a
    later login clearing a refusal of the keys;
  - a gap given up after three answers without its data, not the first; a session downloaded after
    its gap was given up making the night after it known; the back-off starting again when the feeds
    come back; a later login downloading the minutes carried while the keys were refused; an FX gap
    past ICE's last bar waiting for ICE (and on the back-off when another instrument waits too), filled
    as ICE moves on, and given up when ICE stops; a recent FX gap asking ICE for 5 sessions;
  - the back-fill and the start-up retries waiting for the network, not their back-off (a stream's
    old message or a poller's cached value not taken for the network); an FX leg before Finnhub is
    heard a gap, filled from Yahoo's quotes of its pair over the gap only, and the dollar from its
    legs (carried while Finnhub refuses the stream, or with Yahoo off; not asked over FX's shut hours);
    NTP checked against Binance's HTTPS time (an interceptor not followed, a PC clock days off still
    corrected, as before without it, a lone reply ignored) in `tests/test_clock.py`; a 1M candidate
    waiting for its year and every pick confirmed on its node's numbers before it is shown in
    `tests/test_stocks.py`; the journal: a close writing what changed since the last full save, each
    minute's entry, a torn line or an older file's entries skipped, a full save removing it, a
    forced end losing about a minute;
  - a REST refusal after the stream's login refusing REST only; a poll round with no answer not taken
    for the network (RSS with every feed failing, the stock screen waiting); the Alpaca fallback
    backing off while the network is down and asking at once when it is heard; ended runs' journals
    with their picks removed, a refused file's entries merged, an instrument without a 5-minute step
    getting a file; an FX gap while Finnhub stays down refilled every 5 minutes without a file write,
    a copy refused from its start filled from Yahoo, no Yahoo at a start over FX's shut hours; the
    risk labels symmetric at their bounds and the narrative's level with them (`tests/test_flow.py`,
    `tests/test_narrative.py`); a `local_timezone` that is not a zone stopping the start and the FOMC
    page once a day (`tests/test_fed_news_config.py`); WebSocket input that is not an object ignored;
  - with REST refused only the ETFs' own stream telling of them (down, stalled or alive), their gaps
    refilled from Yahoo every 5 minutes; the FX legs priced at a start only with a Finnhub key, after
    the grace for Finnhub's first ticks (at once when it refuses this copy), every leg at once and not
    holding the start's download back.

**Sleep, tested live** (24 Nov 2026, US session). The running service was **frozen for 150 s**
(process suspended, which is what it experiences during sleep), then resumed:

| When | What happened |
|---|---|
| On resume | The log says `wall clock jumped 151s (sleep/hibernate?): resyncing and reconnecting`. The clock is re-synced by NTP and every stream reconnects. |
| 2 s later | Nodes honestly show **STALE**, with data ages of 126-133 s. |
| 20 s later | The gap's history was downloaded (the log line then read `history gap since 15:07:21Z refilled`; it now reads `history gap since ... back-filled (wake, attempt 1)`). |
| 40 s later | Every stream has reconnected (2 connects each) and all 11 nodes are **LIVE** with data ages of 0.1-5 s. |

The same test was repeated **in place on the running service** after the verification fixes.
It detected a 154 s jump and all six streams reconnected. **All 11 assets were live again 12 s
after waking**, and the gap's history was back-filled 15 s after.

**Sleep with DNS down, tested live** (25 Nov 2026, the 25 Nov morning reproduced on test copies
without keys). Inside each copy the resolver was made to fail, as getaddrinfo did that morning. The
process was then frozen for 12 minutes, which is what a sleep looks like to the app, and DNS stayed
down for 2.5 minutes after waking:

| | Before this fix (commit 66ace16) | Now |
|---|---|---|
| The sleep's 1-minute steps (16:48-16:57 UTC) | 10 of 10 held the pre-sleep price (58,270.01), flagged live, while Binance moved from 58,241.66 to 58,377.32 | empty while DNS was down, then 10 of 10 equal to Binance's |
| Back-fill | one try 10 s after waking, failed, never again | 3 tries failed while DNS was down; the 4th, 73 s after DNS came back, filled the gap |
| `tools/verify_against_exchange.py` (35 days × 6 series) | 6 mismatches: the 25 Nov night still flat in the cache (27-49 steps per series) | all 10,078 steps of all six series equal Binance's (the old cache was downloaded again once), and so do σ and z |

A real network cut needs admin rights and would cut your own connection, so the DNS outage was
simulated inside the test copy. The websocket drops it causes are covered by the drop and silence
tests and by the Finnhub relay test (section 10).
Closing the console window was tested too (above): the cache is saved first. So is a logoff or a
shutdown.

---

## 10. Tests and tools

```powershell
python -m pytest              # unit, API, reconnect and offline-replay tests (no network needed)
```
- **Unit tests:**
  - key loading and redaction;
  - New York trading-day roll across DST, NYSE holidays and early closes, FX and VIX hours;
  - the ring buffers;
  - the stitched bonds series: the 1- and 5-minute series agreeing, gaps in the proxy, and bonds without an Alpaca key in US hours;
  - σ estimators on exact synthetic series: trading days only (a quiet weekend or Thanksgiving does not shrink an index's σ), the same clock hour (a quiet pre-open hour is not judged by the opening hour), an hour belonging to the session of its midpoint, √(sessions in the window) for 1W (4 in Thanksgiving week), one one-off day capped through the real 1H, TODAY and 1W estimators (and as one day even when all five 1H windows see it), and the stock screen and the node giving the same σ;
  - every stream connector's **real** reconnect loop through a session that ends and one that fails, no connector attribute hiding a method of its class, and a crashed connector being logged and restarted (`tests/test_reconnect.py`);
  - edge weights (including series built from each other), which edges are kept, the plain-language reason for every asset without an arrow, and the risk composite;
  - **every node, gold and the stock slot included, as the strongest outflow and the strongest inflow, in all four windows**, through the real engine (`tests/test_every_node.py`: 88 forced cases);
  - auto-stop: the idle timer (a tab connects, disconnects, a refresh within the delay, two viewers, API polling, a webhook delivery, the opt-out, never opened), and the real `serve()` stopping by itself and freeing its port, or staying up while an app streams (`tests/test_idle.py`);
  - the notable-stock screen on exact synthetic hourly bars (σ, volume ratio, score, the rule, "may be none"), index prices rather than last trades, 5-minute start prices after a start, a stock the map reads ranked on the map's own numbers, "eased" only when the move itself faded (and held until the next screen), the universe filter, and the slot as a full node (snapshot, schema, narrative, history id);
  - narrative rules (including the reference screenshot's read);
  - Fed calendar parsing;
  - RSS/Atom and news de-duplication;
  - config merging and validation;
  - the US stocks view (`tests/test_us_*.py`) on a synthetic market (made-up symbols, codes and prices: no
    provider data or GICS assignments): buckets and BVC, the gap and auction rules, the tree and its sums,
    the book's states, a window's reads and baselines, its windows on the calendar (the last session
    before the open), the lanes' order and the budget's priorities, history and its day files, the API, and
    the map running when the view fails.
- **API:** REST endpoints validated against the JSON Schema, WebSocket and SSE streams, the Host
  guard and token, headless mode, and no keys in any response.
- **Offline replay:** `tests/data/replay_sample.jsonl.gz` holds real frames recorded on 24 Nov 2026
  around the US open, replayed through the real connector parsers, the engine and the snapshot
  builder. The test checks prices, the DXY formula, latency and the schema. The recording is raw
  provider data, which their terms do not allow republishing, so it is not in this repository:
  record your own with `tools/record.py` (the replay test skips without one).
- **Tools:**
  - `tools/selftest.py`: checks a **running** service end to end.
  - `tools/record.py`: record live frames for replay.
  - `tools/check_latency.py` (= `python -m moneyflow check`): latency and freshness report.
  - `tools/measure_resources.py`: CPU and RAM report.
  - `tools/replay_flows.py`: replays the flow map over the cached history (offline) and reports how often each asset had an arrow in each window, and when it had none, which rule left it out.
  - `python -m moneyflow.usmarket serve [--port 8766]` (an option): the US view on its own, in its own
    process and page (`/us.html`), behind the map's request guard (factored out, unchanged). Run one or the
    other: each asks Alpaca for its own, and the key's 200 requests a minute are shared.
  - `tools/us_validate_flow.py <recording>`: the view's BVC against the tick rule, bucket by bucket, on the IEX
    trades of a recording made with `tools/record.py` (the map's ETFs): the two nets' correlation and how
    often their signs agree. Offline.
  - `python -m moneyflow.usmarket tape [--stocks 24]`: the US view's net buying pressure against the trades
    themselves (section 3.10), on a sample of its own history: whole sessions of single stocks, each trade signed by
    the quote it met. Read-only, REST only, 60 requests a minute at most (about 20 a stock and session); it keeps
    sums only, in `data/cache/us/tape.jsonl`.
  - `python -m moneyflow.usmarket probe`: checks once what the Alpaca keys' plan gives the US stocks
    view (`[us_market]`, section 3.10) and saves it to
    `data/cache/us/capabilities.json`. It is read-only and REST only (never a websocket: the key allows
    one stream connection, the map's), about a dozen requests, and prints no key. On 2 Dec 2026 (Basic
    plan): the symbol directory gave 5,868 common stocks and ADRs; one request of 760 symbols' 1-minute
    bars is a 3,622-character URL, answered with the rate-limit headers (200 a minute); SIP data ending
    14 minutes ago is refused (403, "recent SIP data") and 16 minutes ago answered; most-actives,
    delayed-SIP snapshots and corporate actions answer on this plan; a stock's closing auction lands in
    its 16:00 1-minute bar (AAPL: 79% of 15:55-16:10). After 7 Dec it also checks the night session's
    data (SIP, BOATS, overnight quotes) and whether a daily bar's volume covers the night.

**What `tools/selftest.py` checks:**
- every endpoint and error code, and the JSON Schema for every window;
- the US stocks view, when it is running (or with `--us`, which starts it: a first run's history downloads for
  about half an hour): each window's snapshot against its schema, the sectors adding up to the market, the
  rotation arrows joining real groups (every other group with its reason), its status and errors;
- each asset's status, data age, z and σ;
- that every edge runs from an outflow to an inflow;
- the risk range, the Fed date, news de-duplication, and that connectors are up;
- latency, CORS, the Host guard, and the WebSocket and SSE streams;
- **prices against independent sources:**
  - Binance REST (BTC, ETH, the index prices);
  - Yahoo's ICE DXY and VIX;
  - CoinGecko's stablecoin share;
  - Alpaca's latest TLT trade and the SPY basis.

**Second test round (24-25 Nov 2026):**
- **Independent recomputation** (`tools/verify_against_exchange.py [--url ...]`, which recomputes the README 3.2 formulas on its own) for BTC, ETH, Nasdaq 100, S&P 500, gold and oil, from 35 days of raw Binance 5-minute data:
  - stored history matched 10,079 steps (worst 0.0125%, on the still-forming latest step);
  - a 2-hour restart gap had been back-filled with real data;
  - σ (1H, TODAY, 1W), z-scores and % changes are identical to the recomputation;
  - the strongest edge's correlation matched (0.110 vs 0.109).
- **Derived series on real data:**
  - stitched bonds match TLT's 5-minute closes in US hours (max 0.006%);
  - overnight, each of 715 steps equals the TMF index move ÷ 3 exactly;
  - the computed DXY stayed within 0.012 of ICE's;
  - the stablecoin share stayed within ~0.5% (relative) of the share implied by CoinGecko's fresh totals, which lag 2.5-7.5 min.
- **Load:**
  - 20 WebSocket and 10 SSE clients plus 40 REST requests/s for a minute: 1,845/1,845 requests OK (p50 1.6 ms, p95 9.6 ms);
  - every client got its 1/s update, and CPU stayed at 4-11% of one core;
  - 5 minutes of streamed messages (299, validated for all three windows): 0 schema failures, 0 duplicates, max gap 1.3 s.
- **Security:**
  - path-traversal attempts are all 404, with nothing leaked;
  - foreign Host headers are refused;
  - write methods get 405;
  - malformed (not JSON, or JSON that is not an object), binary and oversized WebSocket input neither crashes nor blocks anything (valid JSON that was not an object raised and dropped the connection), and a stalled client doesn't stall others;
  - no key appears in any response.
- **More recovery and calendar tests:**
  - the network down for a while, then back;
  - a dead webhook target;
  - a start with no data at all;
  - Thanksgiving (US shut, FX and crypto live), a Saturday (FX shut) and the 13:00 early close;
  - a real daily roll replayed from the cache;
  - token mode in the browser.
- **Live market transitions, 24 Nov 2026:**
  - **US close (21:00 UTC):** within 20 s bonds switched from TLT to TMF ÷ 3 and carried on from TLT's last price with no jump. HYG/IEF and the ETF reference quotes went to "closed", and the caveats appeared.
  - **Daily roll (17:00 New York, 22:00 UTC):** TODAY switched to "since 17:00 New York Tue 24 Nov" by 22:00:02, with z-scores for all 11 assets throughout (σ > 0, nothing "warming up"). A copy with keys and one without agreed on bonds after the roll (+0.027% vs +0.026%, same σ).
  - The dollar went "stale" for about 4 minutes after 17:00 New York, when FX quotes pause for the daily rollover. That is correct.
- **Optional parts tested live:**
  - the Hyperliquid connector, whose Nasdaq-100 perp read z −1.08 against −1.13 from Binance's QQQ contract;
  - the copper, Russell 2000 and OpenAI nodes;
  - `start.bat` (normal start, and a busy port).
- **Dashboard:**
  - phone, tablet and desktop layouts;
  - memory flat over hundreds of forced re-renders;
  - 0.9% of one core at the full 30 fps.
- **Fixed in this round:**
  - **TODAY's σ read 0 for ~5 minutes after every daily roll** (17:00 New York, 22:00 UTC in winter), blanking the z-scores. It was found by replaying a real roll from the history cache;
  - **quiet markets would have caused reconnect storms:** IEX is silent overnight and at weekends, and FX from Friday to Sunday, so the streams would have reconnected every 2-10 minutes. While their market is closed the silence limit is now an hour, and the heartbeat still checks the link. Finnhub pings every 60 s, measured;
  - the dashboard now says when a token is missing or wrong, instead of "stream lost";
  - Finnhub (one stream per key) refused a second copy with HTTP 429 and the service retried every few seconds; 429 refusals now wait ≥ 2 min;
  - the Host check was case-sensitive;
  - `client.stream()` now reconnects after a restart;
  - labels and badges now make room for same-row neighbours on tablets;
  - **bonds' TODAY move differed by 0.1% between two copies of the service.** Found by running one with keys and one without, side by side. The one-day 1-minute bonds series restarted from TLT's raw close at the start of its window, dropping the proxy's moves since the close. It now starts from the 5-minute series, at a 5-minute boundary where the proxy's own close is known, and a gap in the proxy's data no longer drops a move. The two series now agree within 0.0002% outside US hours (in US hours both are TLT's real bars);
  - **without an Alpaca key the bonds node was blank.** It now takes TLT's history from Yahoo's chart API and follows the TMF proxy from TLT's real close. With and without keys, the TODAY baselines agreed within 0.013% and the moves within 0.007 points;
  - **...and in US hours it would have stayed frozen at that close.** A price carried forward from history counted as "trading" during market hours, so the bonds series kept TLT's old close instead of following its proxy. A carried price now counts as trading only once live data has arrived;
  - **"Bitcoin → Stablecoins, ρ −1.00" was drawn as the strongest kind of rotation.** The stablecoin share is computed from Bitcoin's and Ether's prices, so that correlation is arithmetic. It now counts as unknown (section 3.4), which halves such an edge's weight;
  - **for up to a minute after the daily roll, σ from the previous day was still served** (cached), so z-scores were about 6× too small (Bitcoin's σ read 2.46% instead of 0.43% until 22:00:47). Seen in the live roll; everything cached is now dropped when the trading day changes;
  - after a restart in the 17:00 New York lull the dollar read "stale" for 11 minutes with no reason given. One FX pair had not ticked yet; the Finnhub source now names such pairs.

**Verification pass on 24 Nov 2026, during US hours.**

- **Self-test:** 268 of 268 checks passed.
- **Failure scenarios, run live:**

  | Scenario | Result |
  |---|---|
  | Busy port | Clear message, exit 1 |
  | `check` while the service runs | Refuses with an explanation |
  | Second instance (Alpaca stream refused) | REST fallback kept bonds live |
  | No API keys at all | Runs on the keyless sources, says why each key-based one is off |
  | Process frozen 150 s (sleep) | Recovered within 40 s |
  | Ctrl+Break | Graceful stop |
  | 25-minute soak | See section 8 |
- **Bugs this pass found and fixed, each now covered by a test:**
  - Cached history could count as "live".
  - A refused Alpaca login was taken for bad keys, which delayed retries by an hour.
  - REST-polled prices were counted as network latency.
  - The stablecoin share could start empty for 10 minutes.
  - Webhooks fired a false regime change at start-up.
  - A new listing showed "warming up" without saying why.
  - Thin IEX ETFs went stale every few minutes.
  - The phone layout overlapped.
  - The news wire jumped back on every headline.

**Third round (25 Nov 2026): "why is Anthropic always on the map, and why does gold never get an arrow?"**
- **Anthropic** was a fixed node, yet it was only the stock that stood out on the reference map. It
  is replaced by the notable-stock slot (section 3.8). On its first live screen (pre-market) it
  picked DELL for TODAY, −9.2% on 4.1× volume, cross-checked against Alpaca (DELL closed Tuesday
  −12.4%) and Binance's REST index (within 0.01%). It picked WMT for 1H, and nothing for 1W.
- **Gold, the evidence.** The flow map was replayed over the cached history with the dashboard's
  own engine (every 15 minutes for 24 h, every hour for 7 days):

  | Gold has an arrow | 1H (24 h) | TODAY (24 h) | TODAY (7 d) | 1W (7 d) |
  |---|---|---|---|---|
  | Before the fix | 37% | 47% | 46% | 100% |
  | After | 42% | 61% | 51% | 100% |

  - The data path was sound: gold's price matched Binance's REST index, and its z-score and status
    were normal.
  - Most arrow-less moments are **legitimate**: gold moved less than ±0.5σ (34 of 38 in TODAY over 24 h).
  - **A selection flaw** removed the rest. With 5 arrows per asset, the havens (bonds, stablecoins,
    the dollar) filled up with stronger sellers, and gold (often the weakest seller) lost its only
    arrow: 9 of 51 arrow-less TODAY moments in 24 h. Every clearly sold or bought asset now keeps its
    strongest arrow, as on the reference map, where bonds and stablecoins each take 6-7 arrows.
  - **Drawing**: the arrows were drawn (pixel-checked on the canvas), but a typical one was 2 px wide
    at half opacity. They are now thicker and brighter. On phones, arrows between neighbours in a
    column were hidden under the spheres and labels; they now bow clear of them.
  - Hovering an asset now lists its arrows or says exactly why it has none (section 3.4). On
    25 Nov 11:35 UTC gold had arrows in all three windows (1H: the window's strongest, gold → stablecoins).
  - `tests/test_every_node.py` proves every node, gold and the stock slot included, can be the
    strongest outflow and inflow in each window.
- **Also found and fixed in this round:**
  - the stock screen's weekly σ included the current day, which is the move being measured;
  - the hover mixed up two stocks when the slot held different ones in different windows;
  - the phone layout kept stale positions when the slot appeared on switching windows;
  - a newly picked stock appeared as "no data" for the few seconds its history was loading
    (seen when the pick switched from DELL to SHOP). It is now shown once its data is in, and
    meanwhile listed as `loading`;
  - **after a Finnhub server error (HTTP 502 on reconnecting) Finnhub refused all six FX pairs
    ("Invalid symbol") and kept the connection up with pings alone, so the dollar went stale for
    good** (seen live at 12:30 UTC, still stale 11 min later). While refused pairs stay silent the
    service now reconnects after 60 s, backing off to 15 min.

**Auto-stop, tested live on 25 Nov 2026.** A 1-minute delay was used unless noted. The service was
watched through the process list and open ports only, because a request would itself count as use.

| Scenario | What happened |
|---|---|
| Started, never opened (default 5 min; a copy without keys) | Started 12:03:46 UTC. At 12:08:49: "not opened for 5 minutes: stopping"; cache saved; exited at 12:08:50, code 0. |
| Dashboard opened, kept open, then closed | Opened 12:09:45 and still running 100 s later. Tab closed 12:11:41. At 12:12:43: "no dashboard tab or app connected for 1 minute: stopping"; exited at 12:12:45, code 0; port free 65 s after the close. |
| An app streaming the API for 150 s | 148 snapshots received; the service stayed up throughout, long past the delay. The app left at 12:15:47; the service stopped at 12:16:52 and exited at 12:16:54, code 0. |
| `--stay-running` (given together with `--idle-minutes 1`) | Still running 100 s after start with nobody connected ("auto-stop off"). |
| A hidden tab left open (port 8765, default 5 min) | The test browser kept a hidden dashboard tab open, so the service rightly stayed up. That tab was closed at 12:43:16. At 12:48:20: "no dashboard tab or app connected for 5 minutes: stopping"; exited at 12:48:24, code 0. The browser's idle keep-alive connections did not count. |
| Afterwards | No Python process left on the PC, no port listening. No scheduled task (of 196), Startup-folder item, Run/RunOnce registry entry or Windows service refers to the app. |

**Fourth round (25 Nov 2026): σ calibration, "the map and the stock screen disagree".** The map
showed SHOP at −1.1σ for TODAY while the stock screen ranked it at −2.9σ. There were two causes:
- **Two estimators.** The screen used 20 days of same-clock moves. The node used 30 calendar days
  (TODAY) and every 60-minute move of 10 days (1H). Both counted SHOP's −18.3% earnings day,
  which more than doubled the node's σ.
- **Weekends counted as trading.** The Binance perpetuals trade 24/7, so σ for the S&P 500, the
  Nasdaq 100, gold and the stocks included weekend and holiday hours, when the market under them
  hardly moves. That made σ too small.

One estimator now serves both (section 3.2): trading days only, the same clock hour for 1H, a cap
on a single one-off day. The slot's reason text quotes the node's numbers. The table shows the
same frozen data (25 Nov 13:04 UTC, 08:04 New York, before the US open) through the old and the
new code:

| z, before → after | 1H | TODAY | 1W |
|---|---|---|---|
| S&P 500 | −0.10 → −0.16 | −4.04 → −3.40 (σ 0.45% → 0.53%) | −1.07 → −1.04 |
| Nasdaq 100 | +0.17 → +0.26 | −3.17 → −2.66 (σ 0.90% → 1.07%) | −1.12 → −1.11 |
| Gold | +1.62 → +2.04 | −1.01 → −0.85 | −1.38 → −1.43 |
| SHOP on the map | −0.29 → −0.39 | **−1.06 → −2.53** (σ 3.47% → 1.44%) | −1.19 → −1.18 |
| SHOP on the screen | −1.08 → −0.60 | −2.95 → −2.47 | −1.38 → −1.16 |
| Bitcoin (every day counts) | +0.19 → +0.34 | −1.72 → −1.72 | −1.36 → −1.33 |

- **Live**, on a copy without keys: the map and the screen agree in all three windows (section 3.8,
  14:12 UTC). The reason text, the hover and the panel all quote the node's numbers, and the hover
  names the days σ is measured on ("same-clock on NYSE trading days (20)"; API: `sigma_days`).
- **Three more causes turned up while checking live**, and each is fixed:
  - **Last trade against index.** The screen priced stocks by the perpetual's last trade; the
    node uses Binance's index of the stock. MDB's perpetual traded about $1,000 in the hour to the
    17:00 roll. Its last trade sat 0.6% above the index then and 0.4% below at 09:00 New York, so the
    screen saw −5.3% where the map saw −4.4%. The screen now reads index prices too (one bulk
    request at weight 10 instead of 2).
  - **The screen's σ lagged by up to an hour.** Hourly bars give σ at whole hours only, so at 08:59
    New York the screen still used 08:00's σ. That left out a market-wide jump on Monday 23 Nov
    between 08:55 and 09:00: S&P futures +1.3% and gold +1.1% on Yahoo (ES=F, GC=F), Bitcoin +4%. The
    node counted it from 09:00, and PANW read −2.5σ on the screen against −2.0σ on the map. Between
    whole hours the screen now interpolates σ from the hours either side.
  - **A 1H move can fade in the minutes between two screens.** NKE read −2.35σ at the 13:52:40
    screen and −0.88σ on the map 2½ minutes later. The σ agreed (0.33% and 0.34%) but the move did
    not (−0.77% against −0.30%), because of the minutes and, then, the last-trade price. The slot
    now says when a move has eased since the screen picked it (section 3.8).
- **σ can step at a clock time.** A same-clock yardstick counts every past day's moves up to this
  clock time, so that Monday jump raised TODAY's σ for the S&P 500 from 0.64% at 08:43 New York to
  0.76% at 09:00. It is real volatility, not a fault.
- **The gold-arrow replay, again.** The engine ran over the same frozen history, once with the old
  code and once with the new:

  | Gold has an arrow | 1H (24 h) | TODAY (24 h) | TODAY (7 d) | 1W (7 d) |
  |---|---|---|---|---|
  | Before | 47% | 69% | 50% | 100% |
  | After | 59% | 64% | 45% | 100% |

  TODAY lost a few arrows, and that is intended. Without quiet weekends diluting it, gold's σ is
  larger, so more of its small moves now read as neutral (inside ±0.5σ). Every arrow-less moment
  still has a stated reason: in TODAY over 24 h, 32 were neutral and 3 had no counterpart. None
  was crowded out. `tests/test_every_node.py` (66 forced cases) still passes.
- **A first version was too aggressive.** It capped every outlier at 3× a median scale. That made
  the map and the screen disagree on ZS's week: daily σ 3.5% on the map, 2.5% on the screen. A stock
  with a run of big days is volatile, not unlucky. Now only a single one-off day is capped, and ZS
  reads 4.5% on the map and 4.35% on the screen. For crypto the 1H lookback stays at 10 days, so its
  yardstick follows the current regime.


**Fifth round (25 Nov 2026): a review of the σ round.**
- **Finnhub could lose the dollar for good on any disconnect** (since commit 60e9614). An attribute
  named `retry_delay` hid the base class's `retry_delay()` method. The first reconnect, after a
  network blip, a sleep or the refusal retry, raised a TypeError, the feed's task died, and the
  dollar stayed stale until a restart (seen twice in the log that day). Fixed:
  - the attribute is renamed;
  - every stream connector's real reconnect loop is now tested;
  - a test fails if any connector attribute hides a method;
  - the engine restarts a crashed connector, logged with its traceback (keys redacted), after 5 s
    doubling to 5 min.

  Live, through a local relay that cut the Finnhub connection without a close frame (a network drop):

  | After the cut | Code before this round (a2f3856) | Now |
  |---|---|---|
  | Reconnect | never: the relay saw no new connection | after 1 s |
  | FX ticks | stopped | 645 trades in the next 2 minutes |
  | The dollar | stale at +122 s, while its source still read "connected" | never stale (data age 1-4 s) |

- **"The move has eased since" appeared when nothing had eased.** It was decided on the node's |z|
  alone, so the σ gap between hourly bars and 5-minute data flipped picks whose move was identical.
  "Eased" now needs the move itself to shrink below 3/4 (or turn), and it holds until the next
  screen. On the review's 30 cases (screen z −2.05 or −2.10, the very same move, through the real
  engine), 19 were flagged before and none now. The node's z in those cases ran from −1.60 to −2.38;
  the difference was σ only.
- **The screen's σ keeps closer to the node's.**
  - For each of the node's window ends (±30 min for 1H), it interpolates between the whole hours.
  - 1H is no longer pinned to the 15:00-16:00 hour from 16:00 on.
  - An hour belongs to the session of its midpoint.
  - A stock the map already reads is ranked on the map's own numbers. Live at 16:01 UTC: HD 1H
    +2.316σ on the screen and +2.321σ on the map, AMZN TODAY −2.224σ and −2.221σ, PDD 1W +2.421σ
    and +2.422σ.

  On the review's synthetic days (12 seeds), the node's σ ÷ the screen's, as median [range]:

  | Window, New York time | Before | After |
  |---|---|---|
  | 1H 03:00 | 0.99 [0.84-1.23] | 1.03 [0.91-1.13] |
  | 1H 09:45 | 0.88 [0.83-0.94] | 0.93 [0.88-0.99] |
  | 1H 10:45 | 1.12 [0.96-1.23] | 1.09 [0.96-1.18] |
  | 1H 13:45 | 1.02 [0.93-1.26] | 1.02 [0.91-1.21] |
  | 1H 16:30 | **0.74** [0.65-0.88] | **0.99** [0.88-1.17] |
  | TODAY 09:10 | 0.90 [0.74-0.99] | 0.90 [0.74-0.99] |
  | TODAY 09:45 | 1.06 [0.94-1.18] | 1.06 [0.94-1.18] |

  What is left is where in an hour the variance came (the opening burst inside the 09:00 bar); it
  only decides which stock is picked first.
- **Smaller fixes:**
  - 1H starts from 5-minute index closes after a start or a wake, not a line between hourly closes;
  - 1W uses √(sessions in the window), 4 in Thanksgiving week (z was 11% too small);
  - the screen's 1W start is interpolated between the hourly closes around it, not the hour's
    close (the node's start is to the minute);
  - "what the flow says" counts and ranks like the slot's text (75 screened, not 78; a runner-up in
    slot 1 is "number 2");
  - in the API every screen number sits under `screen` (with `from`: `map` or `hourly bars`), and
    `why` is the map's own text;
  - the default config's weight note is corrected;
  - the calendar helpers are memoised: one full screen (78 stocks, 3 windows) now takes 52-64 ms
    of CPU, against 118-192 ms before, although it does more (measured alternately, same machine).
- **`tools/verify_against_exchange.py`** recomputes the new formulas on its own (and takes `--url`).
  Against a test copy at 16:00 UTC, σ for BTC, ETH, the Nasdaq 100, the S&P 500, gold and oil, in
  all three windows, matched to the fourth decimal, and so did every z and % change.
- **Mutation check:** the four changes the review listed as missed are now caught (1W ignoring the
  calendar, NYSE holidays ignored, the cap not wired into TODAY and 1W, 1H samples not grouped by
  day), as are 12 for this round's changes. Seven others that the review found later (the
  screen's calendar, DST, the 1H live filter, the volume baselines) were caught only by the tests
  of the seventh round.
- **Not fixed** (section 11): the screen's 1H volume ratio is the last whole hour's; the one-off
  cap can miss an event that straddles the 17:00 roll.


**Sixth round (25 Nov 2026): the sleep and outage gap.** The cache held the night of 25 Nov
(00:30-06:00 UTC) as flat prices flagged live: Bitcoin did not move for 26 five-minute steps. The PC
had woken from sleep with DNS down. Every history download failed, and the one-shot refill never
tried again (it even logged "refilled"). Fixed (section 9):
- a step its feed did not cover is empty, never the old price as live;
- the back-fill retries until it succeeds;
- an old cache's range is downloaded again once.

Live, the before and after are in section 9. The tests cover the wake with DNS failing first, an
outage while awake, the auto-stop while back-fills keep failing, and an old cache. A mutation check
of this fix (10 changes, from carried steps flagged live again to a back-fill that never retries) is
caught by them all.


**Seventh round (25 Nov 2026): a review of the fifth round.**
- **The 1H start after a short gap** (a regression of the fifth round). After a 15-40 minute sleep
  or outage, the 5-minute start prices and the scans since shared a ring of 16 points (about 40
  minutes), so the prices near the hour's start were dropped. The 1H start then stayed on the line
  between two hourly closes for the rest of the session, and every scan downloaded 5-minute prices
  for all 78 stocks again. The ring now keeps the last hour by time, and a failed download backs
  off (5 to 30 minutes). On the review's reproduction (a 15, 20 or 30-minute gap at 09:32 New
  York):

  | | Before | Now |
  |---|---|---|
  | Later scans whose 1H start fell back to the line | 21 | 0 |
  | Scans that downloaded 5-minute prices | 22 | 2: the start, and once an hour later, when the hour's start fell in the gap |

- **Smaller fixes:**
  - a pick whose history fails to download is retried (30 s, doubling to 15 min) instead of
    staying "loading";
  - only the stocks the map shows are ranked on its numbers, and only once their history has no
    gap from a sleep (the first screen after a wake ranked them on pre-sleep prices). With five
    more stocks kept on the map, the screen's re-reads take 15 ms instead of 84 ms;
  - "eased" lets go when the move is fully back;
  - at 17:00 New York the old session's TODAY pick is cleared and the screen runs again at once;
  - a crashed connector's "restarting" shows red, like "reconnecting";
  - the screen's 1W start is now described as what it is (interpolated);
  - the API schema describes `eased` by its rule.
- **Tests.** `tests/test_calendar_rules.py` checks every place a calendar or a clock rule enters
  σ and the volume baselines, on the nodes and on the screen, against values computed
  independently: NYSE trading days, the midpoint rule, DST, the 1H live filter, the TODAY stop at
  the roll, and √(sessions). Other new tests cover:
  - the ring after a gap and with a failing download;
  - `poll()` seeding the ring;
  - each condition of the "eased" rule;
  - the roll, the retry and which stocks are re-read.

  The guard against attributes that hide methods now imports every connector first; run alone, it
  fails on the old Finnhub file.
- **Found while testing this round, in the sixth round's back-fill.** A start from an old-format
  cache showed two flaws:
  - the back-fill re-downloaded every instrument from the earliest hole of any of them: one
    stock's 35-day-old gap meant 35 days of everything, and Binance's half-budget pause twice;
  - a gap at the very first step of the 1-day grid could never count as filled, which set off one
    needless back-fill.

  Now it downloads only the instruments with holes, each from its own first hole, and a gap older
  than the grid holds counts as filled once the data starts at the grid's beginning. On a fresh
  old-format cache: history ready in 27 s, no back-fill needed, and `verify_against_exchange` found
  all 10,078 steps of six series equal to Binance's (the 25 Nov night repaired).
- **Mutation check: 40 of 40 changes are caught.** They include the seven the review found
  surviving, the review's list for the fifth round, the conditions of "eased", this round's seven
  and the two back-fill flaws above.

**Eighth round (26 Nov 2026): a review of the sixth and seventh rounds.** Each finding was checked
again on the review's own reproductions (offline: fake exchanges and a simulated clock), on the code
before this round (fe74248) and now:

| | Before | Now |
|---|---|---|
| **The dollar after a night's sleep over 17:00 New York** (a regression of the seventh round: the back-fill downloaded only what had gaps, and the dollar's six FX legs have no history of their own) | 93 of 93 five-minute steps of the sleep empty; TODAY "warming up" for 19 hours, until the next roll | 2 of 93 empty (ICE's own 10-minute delay); TODAY live from waking, as when everything was downloaded again |
| **A start with the network down for 45 s**, 9 hours after the cache was written | 520 of 539 one-minute steps since the cache stayed empty; TODAY and 1H "warming up" on every node | none empty; every window live at the exchange's prices |
| The same with the network down for 25 minutes and Bitcoin up 3% overnight | for 10 minutes Bitcoin's 1H read +2.45%, z 11.2, flagged live (the real move: +0.08%) | every read equal to the exchange's |
| **A 6-hour sleep** with five stocks loaded | the back-fill asked for 35 days: 288 futures requests (weight 1,440), 328,302 bars, one pause at Binance's half budget | 36 requests (weight 180), 9,060 bars, no pause |
| **One failed back-fill attempt** (DNS down) | the event loop stalled 1.4-1.6 s on the review's reproduction, 0.9 s on a copy of this PC's cache (every cache file written, 35 days of computed series rebuilt) | under 50 ms: nothing came, so nothing is saved or rebuilt. A good attempt writes the cache off the loop and rebuilds each computed series only from its own inputs' gap (35 days of 13 instruments from an old-format cache: 0.27 s instead of 0.93 s) |
| **A borderline stock picked lately** (1H: z −2.41 on the map, −2.65 on hourly bars) | the 1H slot alternated between the stock and empty at every screen, prices unchanged | empty at every screen: ranked on the map's numbers |

- **Smaller fixes:**
  - a gap that appears during a download is fetched by the next attempt (it was given up as "no
    exchange data");
  - a feed that recovers during a download still cuts the back-off short, and a picked stock whose
    download failed is retried when a feed recovers (it waited up to 15 minutes);
  - after a wake, the shown pick is held while its history still has the sleep's gap (it was
    dropped for good);
  - a scan begun before 17:00 New York that ended after it no longer brings back the old session's
    TODAY pick, and a kick a connector gets while busy is kept (the roll's re-screen waited a full
    interval);
  - section 9 matches the code again: the log wording, the 10 s settle, Binance spot's 60 s idle
    limit, which file tests what.
- **Tests: 177 pass.** The new ones cover each finding above. The old sleep test now runs through
  the production path (housekeeping sees the clock jump, the wake starts the back-fill), and
  `test_config_and_flags` reads the defaults only, not this PC's git-ignored settings and key files.
- **Mutation check: 36 of 36 changes are caught.** They include the review's survivors
  (the midpoint rule off the whole hour, the volume baselines, "eased" released by a move the other
  way, the seed back-off, the retry of a dropped pick, the wake and housekeeping entry points) and
  this round's changes.

**Ninth round (26 Nov 2026): a review of the eighth round.** Checked on the review's reproductions
(offline), on the code before this round (ea819fb) and now:

| | Before | Now |
|---|---|---|
| **The cache written in a worker thread while a stock is picked** (in housekeeping since the first version; after each download since the eighth round) | "dictionary changed size during iteration" after 6 of 26 files. In housekeeping nothing caught it: wake detection, back-fills, hole checks, NTP and saves stopped for the rest of the run | the thread writes the list taken on the event loop, one save at a time; housekeeping logs an error and goes on |
| **An ETF's price after a Saturday start** (cache from Thursday at 600, Friday's session downloaded at 612) | 600, dated Thursday: TODAY −1.96% all weekend, until the first live trade | 612, dated Friday 16:00; TODAY 0.00% |
| **A failed download after 30 or 48 hours off**, live prices from 20 or 10 minutes after the start | TODAY +43.6% and 1H +94.3%, read from the 30-48 hour old close | unknown until the data is back |
| **Live, a copy without keys** started from a cache that ended in a stale price carried after its last data | SPY 704.12 (that carried value) instead of its 716.71 close; TODAY −1.76% | SPY 716.71, its session close, dated 16:00; TODAY +0.00% |

- **Also:**
  - the first live price after a start whose download failed wakes the back-fill (it waited out its
    back-off, up to 15 minutes);
  - without a key, an ETF's Yahoo history is carried over the hours its market was shut (a Saturday
    start had no TODAY start price);
  - a downloaded ETF price is its regular session's close, as for live prints.
- **Tests: 195 pass.** The new ones cover each item above, and three changes the suite let through:
  the 1-minute half of the eighth round's time-off fix, the save in a worker thread, and the
  give-up rule for a newer gap of the same instrument.
- **Mutation check: 53 of 53 changes are caught:** the eighth round's 36, the review's three
  and this round's 14.

**Tenth round (26 Nov 2026): a review of the ninth round.** Checked on the review's reproductions
(offline), on the code before this round (a9b7c3e) and now:

| | Before | Now |
|---|---|---|
| **An ETF's TODAY after a weekend, with an Alpaca key** (IEX bars include pre- and post-market prints; an unchanged ETF at Monday 10:00) | −0.50%: the reference was Friday evening's last print, carried over the weekend (1H too, in the first hour). This PC's cache: Monday's reference 693.89 against a 690.68 close | 0.00%: the session's close, carried over those hours. Older caches are rewritten on loading |
| **The review's before/after harness** (23 scenarios, 204 ETF readings against the ideal) | 111 off, most by the 1% its extended-hours prints are off | 25 off, all after a failed download, a sleep or without live ETF data (each the same as before or closer by those 1%). The perpetual's readings are unchanged |
| **A cache saved on a Saturday**, started on Monday with a pre-market bar in the download | TODAY unknown all Monday: the weekend was left empty until Monday's first bar | 0.00% (with no bar at all in the download, still unknown: fixed in the eleventh round) |
| **The 1-minute gap after more than a day off** (Wednesday 2:00 after Monday noon, a Sunday, Monday before the open, a thin ETF's first trade at 9:45) | at a closed minute or before the first trade, never covered by the download: a back-fill fetched all 10 ETFs again and logged "no exchange data … left empty" for each | from the first open minute (none on a Sunday or before the open), covered by the start-up download: no back-fill |
| **Stopping** | 8-13 s on a busy PC in the review's runs (17 s in this round's, right after the PC woke from a long sleep), with the port held: `start.bat` right after an auto-stop found it busy. All of it was the final cache save | the port is freed before the save, which takes a third to a half of the time (the same values) |
| **Live, with keys, from copies of this PC's cache** (Thanksgiving: TODAY since Wednesday 17:00) | SPY TODAY and 1H +0.009%, from a post-market print; right after the start a back-fill fetched all 10 ETFs again, "no exchange data" for each | SPY 0.000%, no back-fill; after the session the cache holds only its 716.735 close. Port free at "stopping", process gone 1.0 s later |

- **Also:** without a key, Yahoo's last bar of a day is the 16:00 closing print; it is kept aside too
  (it made TODAY +0.001% on a closed day).
- **Tests: 211 pass.** The new ones cover each item above and the review's two changes the suite
  let through: the 5-minute half of the keyless carry over shut hours (read on a weekend at 16:45),
  and only the first live price waking the back-fill. They also cover three more changes its
  mutation run let through: the 1-minute half of that carry, housekeeping's save in a worker thread,
  and where the 1-minute gap starts.
- **Mutation check: 76 of 76 changes are caught:** the ninth round's (rewritten where this
  round changed the code), the review's two and its three other survivors, and this round's. Three
  of this round's got through at first and now have tests: a pre- or post-market bar older than the
  grid taken as the close to carry, the carry from the grid's own close, and the 5-minute download
  without where it began. The tests had cached one ETF, so the shared download started 35 days back.

**Eleventh round (26 Nov 2026): a review of the tenth round.** Checked on the review's reproductions
and harnesses (offline, the real `serve()` where it says so), on the code before this round (ce3a174)
and now:

| | Before | Now |
|---|---|---|
| **A download with no bar for any ETF** (a Saturday or Thanksgiving cache, a start at 7:30 or 2:00 before IEX's first print) | every ETF's TODAY unknown all day (10 of 10), HYG and IEF "warming up", the risk meter without its credit input | TODAY within 0.004 percentage points of the oracle for all 10 |
| **A sleep or an outage over an ETF's close** (SPY 600 until 15:30, closed at 606) | price 600 all night and weekend; Monday 10:30 TODAY and 1H +1.0% (true 0%) | price 606 after the back-fill; Monday 0.0% |
| **Stopping with a dashboard tab or an SSE app open** (Ctrl+C) | the save started after 41 s (tab) or 122 s (SSE), the process lingering as long; a second Ctrl+C meanwhile, or Ctrl+Break then Ctrl+C: nothing saved | saved at once (33 of 33 files, also after a second Ctrl+C that comes once the save is done; one during the save still cut it short: fixed in the twelfth round), the process gone after 0.8-1.6 s |
| **Closing the console window** | the process gone within 0.03 s, nothing saved | the cache saved first (0.3-0.9 s on a quiet PC), then Windows ends the process; also through `start.bat` (a save over about 4.5 s is cut short: see the twelfth round) |
| **The first 5 minutes of a session** (an ETF at 9:30-9:35) | TODAY σ 0, z missing ("warming up"); 1W +0.56% (true -0.006%) | σ 0.66%, z shown (at 9:30:05 in the test); 1W -0.025% |
| **A start between the open and a thin ETF's first trade** (9:40, first trade 9:45) | a gap kept for each such ETF, a second download and "no exchange data" for each (10 of 10) | no gap, one download |
| **A save refused while another process reads the file** (a copy started at once, 30 trials) | 2 save errors, 2 temporary files left for good | 0 errors (retried), none left; a killed save's file is removed at the next start |

- **Also:** a format-1 cache is now tested like a format-2 one, and the stop's test checks what the
  stop does (the port bound from inside the save; the save before the server's shutdown, with a tab
  and an SSE app connected), not the order of three lines of its source.
- **Not changed:** an outage that begins before the open (9:20-9:50 in the review's harness) is not
  taken for a gap: until an ETF's first print of the session its steps count as carried, not missing,
  so that session's first minutes keep the previous close and no back-fill runs (as before). A
  1-minute history that begins inside a session's 5-minute step can miss that step's first minutes
  (low, left as it was).
- **Tests: 223 pass.** The new ones cover each item above.
- **Mutation check: 104 of 104 changes are caught:** the tenth round's (rewritten where this
  round changed the code) and this round's. Three of this round's were caught at first only by a
  webhook test that fails under load (the price rewritten in live steps or before the download's
  end, the close handler not waiting): their own tests now catch them.

**Twelfth round (26 Nov 2026): a review of the eleventh round.** Checked on the review's reproductions
and harnesses (offline; the real `serve()` in a console window of its own where it says so), on the
code before this round (10246f7) and now:

| | Before | Now |
|---|---|---|
| **A sleep over an ETF's close that wakes a day or more later** (SPY 600 until 15:30, closed at 606; awake Monday 8:00, Saturday 17:30, or Friday 8:00 after Thanksgiving) | price 606, but every 1-minute step held 600: TODAY and 1H +1.0% while the market was shut (true 0), TODAY +1.0% all through the next session | 0.0% at every read, and after a restart, for these wakes before the next open (a wake during the next session still read +1.0%: fixed in the thirteenth round); in the review's random lifecycles the five multi-day outages went from 900-1,320 wrong 1-minute steps each to 0 (89 in one, the same 89 as before; 90 long-sleep runs: none worse) |
| **The computed dollar after a weekend wake** (FX legs stale since Friday 15:00, ICE 0.3% higher at 17:00, awake Saturday 18:00) | TODAY and 1H -0.30% while FX was shut (true 0) | 0.0% |
| **An answer with no bar for an ETF that did trade** (SPY, a 30-minute outage while awake) | the 30 minutes written as the 9:59 price, flagged live; the hole cleared for good, also in the cache | left unknown (30 of 30), given up as "no exchange data", downloaded again at the next start |
| **A window closed as a stop begins** (during the feeds' stop, after Ctrl+Break or Ctrl+C) | 0 of 33 files saved | 33 of 33 (saved within a second) |
| **A start whose first downloads fail past the first 5-minute roll** (Monday 7:30, network up at 7:33:30 or 7:36) | the weekend left empty (521 steps), TODAY unknown for 10 of 10 ETFs all Monday, the same after a restart, 1W unknown the next Saturday | none empty, TODAY and 1W known; a format-4 cache with an empty weekend: 521 empty steps to 0 on loading |
| **1H in a session's first minute an hour on** (10:30:00-10:31, an ETF that opened 1% up and stayed) | +1.000% (the night's gap) | 0.000% (at 10:30:00 exactly +1.000%: before the first print) |
| **A second Ctrl+C during the final save** | 27 of 33 files (a tab open, the second 0.5 s after the first); 11 of 33 with real key presses during a 2.6 s save; the server's shutdown skipped (the tab got 1006) | 33 of 33, the shutdown complete (1001) |
| **A window closed while the console has a text selection** (Edit > Mark) | nothing saved, the process ended 4.5 s after the close; with the service logging meanwhile, the API did not answer | 33 of 33 saved 0.4-0.7 s after the close; the API answered in 0.1-0.2 s |
| **A window closed during a slow save** (7 s, as on a busy PC) | 19 of 33 files, 13 of them among the 25 the next start reads | 19 of 33, all among those 25; the rest at most 10 minutes old (was 30) |

- **Also:** logging off or shutting Windows down is not covered (Windows does not call the
  handler in this process: `user32.dll` is loaded), now said in the code and in section 9.
  Loading the cache fills empty shut hours in any format (10 full ETF caches: 144 to 164 ms). A
  test that runs `main()` no longer leaves the selector event loop policy set for every later test:
  the webhook test's two deliveries then arrived the other way round whenever it ran after that file
  (put down to load in the last two rounds).
- **Not changed:** a final save cut short by Windows on a busy PC (section 9: the files the next
  start reads go first, and the cache is saved every 10 minutes). A save of only what changed
  would not help: the roll writes every instrument's new step each minute. The computed dollar's
  TODAY after a wake between Friday 17:00 and Saturday 17:00 still compares the legs' stale price
  with ICE's close at the roll (-0.30% for a wake on Saturday at 1:00 in the review's case), as before.
- **Tests: 238 pass.** The new ones cover each item above.
- **Mutation check: 129 of 130 changes are caught:** the eleventh round's (rewritten where this
  round changed the code) and this round's. The one left is equivalent now: without a key, seeding
  Yahoo's 5-minute bars only up to their last one leaves nothing empty, as the first roll after the
  start carries the same close over the same shut hours (with that carry off too, the test catches
  it). Two older ones (an empty answer not seeded, an older cache's empty night not filled) were
  caught at first only by that webhook test: new test cases catch them.

**Thirteenth round (27 Nov 2026): a review of the twelfth round.** Checked on the review's
reproductions and harnesses (offline; the real `python -m` start in a console window of its own where
it says so), on the code before this round (60e7442) and now:

| | Before | Now |
|---|---|---|
| **A wake in a session a day or more after an ETF's close** (SPY 600 until Friday 15:30, closed at 606; awake Monday 10:00, or Friday 10:00 after Thanksgiving; a live trade before the back-fill or not) | TODAY +1.0% all session (true 0), 1H +1.0% until 10:30; the 1-minute grid held 600 at TODAY's start, the 5-minute one 606. Random lifecycle 7401 (an outage from Friday 9:54 to Monday 11:49): 1,001 wrong 1-minute steps | 0.0% at every read, also after a restart the same day; 7401: 1 (a live step, the same before) |
| **UUP's quiet opening** (its first IEX print 50, 40 or 27 minutes after the open; a start at 10:15, 10:05 or 9:50) | 4 Alpaca requests instead of 2; UUP's 1H blank at 11, 1 and 0 reads an hour later | 2 requests; no blank read |
| **An open stretch of 16-19 minutes with no bar** (a start at 9:46-9:49) | the 1-minute grid unknown with a hole, the 5-minute one carried and flagged live | both grids the same |
| **A stop with a text selection in the console window** (the auto-stop, run as `python -m`) | the cache saved (33 of 33), then "Fatal Python error: _enter_buffered_busy" (exit code 0xC0000409) once the selection ended | the cache saved, exit code 0 two seconds later, the selection still held |
| **The first roll in a later minute of a shut 5-minute step** (a start at 15:36) | the 15:35 minute left empty for good | filled |

- **The quiet limit on this PC's cache** (twice the longest stretch of unchanged 5-minute closes in
  35 days of sessions): SPY, QQQ, IWM 15 minutes; GLD, TLT 20; SLV 30; HYG, IEF, USO 50; VIXY 60;
  UUP 260. An empty answer over a longer open stretch is the venue's gap; over a shorter one, no
  trade. (The fourteenth round measures steps without a trade instead.)
- **Not changed:** an ETF whose history shows a new close every 5 minutes and that then prints
  nothing for 20 minutes after the open still gets a hole, one more download and "no exchange
  data" (the review's thin_0950 case, whose thin ETFs traded every minute before: the same on
  60e7442). In the review's long-sleep lifecycles, 12 of 60 still read TODAY wrong, the same on
  60e7442; the two looked at slept from before the run's first session print, so the sessions slept
  through count as carried and are not back-filled (the eleventh round's "Not changed").
- **Tests: 249 pass.** The new ones cover each item above.
- **Mutation check: 141 of 142 changes are caught:** the twelfth round's (rewritten where this
  round changed the code) and this round's. The one left is the twelfth round's equivalent one (the
  carry of Yahoo's 5-minute bars, done by the first roll's carry as well). One older one (an empty
  1-minute grid's carry from the 5-minute grid) got through at first: the shut-hours sync came
  before that carry was taken, which also let an empty grid carry an older close over a download's
  first open minutes. The sync now comes after it, with a test.

**Fourteenth round (27 Nov 2026): a sleep or an outage from before an ETF's first print, the quiet
limit, and the clock.** Checked on engine tests, the review's reproductions (offline: the real engine,
only the network stubbed), its lifecycle harness, the quiet-limit cases on a copy of this PC's cache and
a faked NTP exchange, on the code before this round (ea4dbdb) and now:

| | Before | Now |
|---|---|---|
| **Started on a Saturday, asleep from noon to Monday 10:00** (SPY 600 on Friday, 606 from Monday's open) | Monday's 9:30-10:00 carried at 600, not live, with no gap, never back-filled: 1H +1.0% at 10:30 (true 0) | a gap from 9:30, back-filled: 1H 0.0% |
| **Started on a Monday before the open, asleep to the Friday after Thanksgiving** (606, 612, 618 on the three sessions slept over) | the three sessions carried at 600: TODAY and 1H +3.0% at 10:30 (true 0) | back-filled: 0.0% |
| **Started before the open, the network down 9:20-9:50** | 1H +1.0% at 10:30 (true 0) | 0.0% |
| **The review's seven cases** (a Thanksgiving start asleep over Friday's session, woken on Monday at 10:00 or on Saturday at noon; a Sunday start asleep over Monday's session; asleep, or the network down, from before the open to 11:00; two controls) | 33 wrong reads: TODAY +1.0% all Monday after Thanksgiving and after a restart that evening (true 0); a week on, 1W +1.0% for SPY, +0.6% for HYG and -0.4% for IEF (true 0: the risk meter's credit input); woken on the Saturday, 1W -0.03% (true +0.97%) | none: every session slept over back-filled, also after a restart |
| **Such a sleep with the back-fill failing, then a restart** | the carried steps saved as data: no gap at the next start | saved empty: the next start downloads them |
| **The quiet limit on this PC's cache** (an answer with no bar for an ETF is no trade over an open stretch up to it) | equal closes counted, also those that traded: HYG 50 minutes, VIXY 60, UUP 260; and the app's own "no trade" fills, flagged live: SPY's limit 15, then 20 and 30 minutes after a 14- and a 19-minute empty answer | steps without a trade only: HYG 15, VIXY 30, UUP 210; the fills not live: SPY's stays 15, and its 19-minute empty answer stays unknown and is fetched again |
| **A 30-minute outage from 10:00 with no bar for the ETF in the answer** (25 Nov, each ETF's own history) | HYG, IEF, USO, VIXY, UUP: the 30 minutes filled with the last price, flagged live | HYG, VIXY: unknown, fetched again; IEF, USO, UUP (limits 40, 50, 210 minutes): filled, not live |
| **One NTP server (pool.ntp.org) answering with zero timestamps** (a kiss-of-death), at the shortest round trip | taken: the clock 127 years back, every tick failing (OSError 22) until the next sync | ignored ("kiss-of-death 'RATE'" in the log); the others agree: offset +202 ms |

- **The rules:** once an ETF's feed has reported in a run (any message: the stream's login counts),
  a session step the feed did not cover is a gap, before the ETF's first trade too, and when the
  stream reports in a session again the back-fill's back-off is cut short; with no feed at all (no
  Alpaca key) its steps are carried as before. A step the roll closed during a back-fill's download,
  after the download's end, that is still empty is the next attempt's gap (it was cleared with the
  gap before it: in the lifecycle harness, a minute closed while a wake's download ran, before a
  thin pair's first trade). An ETF's cache of format 4 or older is downloaded again once (format 5).
  The quiet limit is twice the longest stretch of 5-minute session steps without a trade (no traded
  volume, the close unchanged), 15 minutes at least. An NTP reply is used only from a synchronised
  server (stratum 1-15, no alarm), in server mode, answering this request, with its timestamps set,
  a round trip of 0-5 s and a correction under a day; of the replies within half a second of their
  median, the shortest round trip wins; a sync with no usable reply, or replies that disagree,
  leaves the offset in use.
- **Lifecycles** (the review's harness, with a wake whose first tick rolls the time asleep before
  the stream reports again, as the engine does): 150 short lifecycles: 124 the same as before, 26
  better, none worse; 120 long sleeps: 50 the same, 70 better, none worse; 200 mixed (24/7 and ETF):
  185 the same, 15 better, none worse. TODAY or 1H read wrong at the harness's checkpoints in 12 of
  60 long-sleep runs (14 before; the largest error 0.10 points, 30.01 before; one run reads unknown
  after an empty back-fill answer over a long open stretch, as intended) and in 17 of 120 (18
  before). Of the 12 runs flagged in the thirteenth round, the worst read is 0.36 points off (30.01
  before); two read unknown twice, after an empty back-fill answer. Not changed: four long-sleep
  runs read 3-14 points off the same way before and now (ETFs that had traded before the sleep:
  another case).
- **Tests: 264 pass.** The new ones cover each item above.
- **Mutation check: 167 of 168 changes are caught:** the thirteenth round's (rewritten where this
  round changed the code) and this round's. The one left is the twelfth round's equivalent one (the
  carry of Yahoo's 5-minute bars, done by the first roll's carry as well). Two got through at first:
  a gap's recovery on a shut step (a test now covers it), and an older one, an empty night filled on
  loading for older formats only: its test loaded formats 3 and 4, the current one until this round,
  and loads the current one too now.

**Fifteenth round (27 Nov 2026): a review of the fourteenth.** Checked on the review's reproductions
(offline: the real engine, in the wake's case its event loop on a virtual clock; only the network
stubbed), an old-format cache written by the code of two rounds ago, a stub NTP server and the review's
lifecycle harness, on the code before this round (9281ec2) and now:

| | Before | Now |
|---|---|---|
| **A wake with the Alpaca fallback's standby round due before the first tick** (asleep 9:46-11:46 with SPY trading; 9:21-11:21 before its first print; 12:01 to 10:31 the next day) | the whole time asleep covered, no gap: 110, 106 and 290 1-minute steps at the pre-sleep price (flagged live where SPY had traded); 1H +0.43%, +1.00% and +0.61% (true 0), TODAY +0.61% the next morning | gaps, back-filled: every step right, in both orders; each of the two guards alone gives the same |
| **An old ETF cache's first start with its downloads failing** (an Alpaca error for 40 s at 09:04:30; the network down for 6 minutes) | the one-time 35-day download dropped as older than the history; Friday's 42 carried steps kept, the cache saved as format 5; a week later 1W SPY +1.13%, HYG +0.73%, IEF -0.27% (true 0) | downloaded once the network is back: 42 right, 1W 0.00% |
| **The same start stopped 5 minutes in, still down, and started again** | saved as format 5 with nothing pending: never downloaded, 1W as above | the pending gap saved with the cache: downloaded at the next start, 1W 0.00% |
| **The PC clock 30 hours or 2 days behind, three NTP servers agreeing** | every reply rejected: offset 0, all times 30 hours off | +108000 s and +172800 s |
| **A sleep (or an outage) over a close, the back-fill's answer without a bar for SPY** (12:30 to 10:00 the next day; also asleep from before SPY's first print) | the night held the price from before the gap: TODAY +0.96% (true -0.04%), status live, at every read till 16:00; 9 wrong reads in each case | the night unknown: TODAY unknown; 0 wrong reads, and right after a restart as before |
| **A wake at 16:20, after the close, with a full answer** | the 1-minute grid's night at the pre-gap price (1,029 steps): TODAY +0.96% (true -0.04%) at 16:21 | right |

- **The rules:** a poll that only stood by is no successful poll; the first tick after the wall clock
  jumped (over 25 s between the tick loop's rounds, as the watchdog's) counts every feed as heard
  until the tick before it. A gap older than the history starts at its oldest step, and the gaps a
  download has yet to fill are saved with the cache. A correction over a day counts where another
  NTP server agrees (a lone reply over a day off is still ignored). After a session minute an ETF's
  feed missed, the shut steps after it are unknown until a session print or a download that covers
  the gap; the download also fills the ones the roll closed while it ran, and loading a cache no
  longer carries a close across an empty session step.
- **Lifecycles** (the review's engine-order harness, 480 long sleeps, before and now): with its empty
  back-fill answers, the runs off by a point or more went from 8 to 0 (the largest error from 14.34
  to 0.38 points), none worse, 13 better; 45 read unknown more often, 44 of them after an empty
  answer (the close it left unknown, where the stale price read an accidental 0.00 off-hours). With
  every answer complete: 477 the same, 2 better (one of them 1.95 points off before: the wake after
  the close), none worse; one reads unknown twice in the seconds between an off-hours wake and its
  back-fill. In the earlier reviews' harness: 150 short lifecycles 149 the same and 1 better, 120
  long sleeps 101 the same and 19 better, 200 mixed (24/7 and ETF) all the same; none worse, and the
  extra unknown reads come after an empty answer or in the seconds between an off-hours wake and its
  back-fill.
- **Tests: 277 pass.** The new ones cover each item above.
- **Mutation check: 188 of 189 changes are caught:** the fourteenth round's (rewritten where this round
  changed the code) and this round's. The one left is the twelfth round's equivalent one. One of
  this round's got through at first (a session print's making the price current again after a missed
  minute): a test now covers it.

**Sixteenth round (27 Nov 2026): the monthly view, and the items left open.** A fourth window, 1M
(section 3.9), and the open items of the earlier rounds. Checked on the real app (keyless, a data
folder and port of its own: the logoff), the review's reproductions (offline: the real engine, only
the network stubbed), benchmarks and tests, on the code before this round (86bcc62) and now:

| | Before | Now |
|---|---|---|
| **A logoff or a shutdown** (the messages Windows sends, to the real app's windows; then the process ended as Windows does) | no window of its own to be told: nothing saved (the cache as of its last periodic save) | 23 of 23 files saved before `WM_ENDSESSION` returned, 0.13 s after it was sent (0.94 s with every core busy) |
| **The final save** (33 instruments, 12.1 MB, 5 saves each; a closing window gets about 4.5 s) | 1.34-1.40 s; 4.12-4.74 s with every core busy | 0.43-0.53 s; 0.94-1.52 s |
| **The computed dollar after a weekend its FX legs slept through** (stale from Friday 15:00, ICE 0.3% higher at the 17:00 close) | the price 0.30% under ICE's close until Sunday 17:00: TODAY -0.30% after a wake on Saturday at 1:00 (true 0), 1W and 1M 0.30% off after any weekend wake | ICE's close, held: 0.00% |
| **A quiet ETF opening with the start after it** (the review's 5 thin ETFs, which printed every minute before; first print at 10:00 or 10:45; starts at 9:50 on a Monday and on the Friday after Thanksgiving, and at 10:30) | a hole each, 4 requests, "no exchange data" 5 times, 25-65 unknown 1-minute steps since 9:30 each (UUP's 1H chart 25 and 35 of 61 points blank) | no hole, 3 requests (one for the venue's latest trades), none unknown |
| **Refused Alpaca keys** (HTTP 401) | every start-up retry and back-fill asked again (32 failed requests from 8:00 to 12:00 New York in the review's run); the stream's and the fallback's messages could count as the ETFs' coverage | asked once; the ETFs read as without a key (Yahoo history, carried, not covered); the sources panel says why |
| **The PC clock 2 days behind** (the NTP correction +2 days) | Binance's, Hyperliquid's and Yahoo's downloads dropped the last 2 days of closed bars as still open | kept |
| **A start at 10:01:30, a quiet ETF printing at 10:01** | the 1-minute download began at 10:02:30: 10:02 unknown, 10:03-10:06 the 10:00 price (600) | from 10:00: 601 |
| **The Alpaca fallback's status while the stream is up** | blank (cleared after each round) | "standby (stream connected)" |
| **A clock helper given a time out of range** (not a number, before 1970, after 3000) | raised (OSError 22) | the nearest end |
| **The Alpaca stream refused (406: another copy holds the key's one stream), started outside a session, asleep over the open** (the review's runs: before Monday's open; Thanksgiving to Monday; a weekend) | no feed signal (the fifteenth round's standby rule): the slept session carried, not back-filled: 90 + 18, 42 and 120 + 78 steps wrong; after Thanksgiving and the weekend TODAY read HYG +0.73% and +0.6%, bonds +0.63% and +0.5% (true 0), the risk score 99 instead of 0 | back-filled: every step right, TODAY 0.00%, risk 0 |
| **The same through the real fallback loop** (the review's other harness: refused and asleep over Monday's open; over Thanksgiving to Monday) | 60 + 12 wrong steps per ETF, no download after the wake, 9 wrong reads; Friday's 42 steps wrong, TODAY HYG +0.60% and UUP +0.50% (true 0), 15 wrong reads | all right, 0 wrong reads |
| **A trading day on which nothing trades** (an unscheduled closure, IEX silent; the review's run from 9:00) | a back-fill about every 67 s: 135 by noon, with 270 Alpaca requests and 135 full cache saves | none |
| **NTP: two servers that agree 1024 weeks off, beside one or two good ones** | the clock 19.6 years back (-619,315,200 s) with one good server; with two, no offset (they disagree) | the good server's (+0.02 s); 30 hours behind with all four agreeing still corrected |

- **1M** (section 3.9): a year of daily closes per instrument, downloaded once and then extended
  about daily, gives its σ; measured against the real 30-day moves of the past year. A snapshot a
  second costs about 1 ms more.
- **The fifteenth round's three regressions** (the review of 86bcc62): a standby round of the Alpaca
  fallback counts as its feed heard again (the first tick after a wake alone guards the time asleep:
  the review's race simulation found 0 of 593 slept sessions without a gap with it alone), and NTP
  replies within a day win over any that correct by more.
- **Considered, not done:** for the quiet opening, other symbols' bars in the same answer as the
  signal: they cannot tell a thin ETF that did not trade from a liquid one whose bars the venue
  lost (the review's SPY case), so the venue's latest trade is asked instead.
- **Tests: 302 pass** (and 1 skipped on a clean copy: the replay test needs local recordings). The
  new ones cover each item above, and 1M: a 24/7 asset's 30-day
  move and σ against their oracle; an ETF across weekends and Thanksgiving (19.7 sessions); the
  computed dollar (22 weekdays); σ against known daily volatility on random walks (within 3% on
  average, 12% at worst) and a recent listing's fallback; one extraordinary day capped; the daily store
  (complete days only, a year kept, the volume ratio against an outlier month); the download (a year
  once, then the last days about daily, saved and loaded again); the wording; the API and schema
  in all four windows.
- **Mutation check: 67 of 68 changes are caught**, on this round's code only (as asked this round):
  its own (1M, items a to i, the three regressions), the earlier rounds' on lines it changed, and the
  wake guard's (it alone now closes the wake race). Nine got through at first (the stock screen's 1M
  start and σ, 1M's 2-hour steps, the daily closes loaded at the start, a 401 told apart, the dollar's
  close held across open steps, its newest close of either grid, the legs' formula while FX is open,
  a round's text kept after a rate limit): tests now catch each. The one left is equivalent now (what
  a standby round returns: every round counts). One more found a branch nothing reaches (1M's volume
  for an instrument with no 5-minute volume): removed.

**Seventeenth round (28 Nov 2026): a review of the sixteenth.** Checked on the review's reproductions
(offline: the real engine and fallback loop on a virtual clock, only the network stubbed), on the code
before this round (cd9e683) and now:

| | Before | Now |
|---|---|---|
| **Alpaca refuses the keys from the start** (the review's run, 8:00 to 12:00 New York) | a back-fill every minute of the session: 150 by noon, with 2,980 Yahoo requests and 149 full cache saves (about 390 a day); 149 of 150 SPY minutes flagged live | none; the ETFs carried, none flagged live |
| **The keys revoked at 10:30** (a session opened before still sending) | 89 back-fills, 1,760 Yahoo requests and 88 saves by noon | none |
| **A 1M pick** (X: +22% this month on calm days, after a year with big ones; the review's 6-hour run) | judged on the 30-day fallback for 90 minutes (z +2.80), in the slot 3 times; at the next start its saved year not read back | on its year from the start (z +1.86): shown once, for 5 minutes, until the next screen dropped it; its year read back when picked |
| **Yahoo switched off** | 4 Yahoo requests at each start and daily (10 without an Alpaca key) | none |
| **Outages across the 16:00 close** (200 simulated, the PC awake) | 13 missed minutes taken as covered (the pre-outage price, flagged live, never fetched); in 7 the night carried it (0.22% to 0.38% off the close) | none |
| **Outages in a session** (120 simulated) | 11 taken as covered | none |
| **The stream stalled 8 minutes** (connected, nothing sent; SPY +0.6% meanwhile) | 7 minutes flat at the price before, flagged live; 1H +0.600% an hour later (true +0.199%) | real prices (the fallback asks after a minute of silence); 1H right |

- **Still fixed:** the sixteenth round's refused-stream wakes (every slept step right, TODAY 0.00%,
  risk 0) and the day nothing trades (no back-fill).
- **Not changed:** a stock picked on hourly bars before its year is known is shown until the next
  screen (5 minutes), then judged on its year like every later screen.
- The final save's test counts the saves at once instead of timing them (it failed at 100% CPU).
- **Tests: 307 pass** (and 1 skipped on a clean copy: the replay test needs local recordings).
- **Mutation check: 16 of 16 changes are caught**, on this round's code only. Two got through a
  first run: a message stamped ahead of now taken as the network's newest (a test now covers it), and
  the silent-stream check's own test of the session, which the market-closed rule below it already
  does (removed).

**Eighteenth round (28 Nov 2026): history no download covered.** One cause behind both problems the
review of 92e30a4 found: every download started from the newest value in the grid, and carried or
live steps counted as values, so the history before them was never fetched. Each instrument's cache
now records how far back its downloads reached, and a window no download covered is downloaded from
its start. Checked on copies of the review's live-run caches and on its reproduction (offline: the
real engine on a virtual clock, only the network stubbed), on the code before this round (92e30a4)
and now:

| | Before | Now |
|---|---|---|
| **A first start stopped during its download** (the review's live run: stopped while Binance's request budget paused the download; its caches, as each version's next start reads them) | 9 instruments kept with 3-4 five-minute values (Bitcoin, Ether, BNB, Solana and XRP; the oil, QQQ, SPY and UVXY perpetuals): every start downloaded from those minutes (0.09 days back), so the 35 days never came and σ stayed unknown on every window | the 9 from the window's start (35 days back); the 4 complete Binance ones from their newest value, as before; the ETFs (one request for all) once over 35 days, for UUP (below) |
| **The network down during the first download, back minutes later** | the start-up retries looked only for instruments with no value at all: the live minutes since counted as history, and nothing fetched the 35 days in that run | retried (after 1 min, then 2, 4 … up to 15) from the window's start until a download covers it |
| **Started offline at 9:15 New York with an Alpaca key, the network back at 11:00** (the review's reproduction) | 16 of the session's 78 five-minute steps per ETF kept at the pre-open price, saved for 35 days (a 1W read's start at 10:00: 600.000, true 600.462) | 0 wrong: the session's steps before the feed was heard are gaps, downloaded once the network is back |
| **The same, the network back at 16:30** | all 78 wrong; a fresh start a week later read 1W SPY +1.000% (true +0.613%), HYG +0.600% (true +0.368%) | 0 wrong; 1W SPY +0.613%, HYG +0.368% |

- **Older caches** (written before this round) did not record how far their downloads reached:
  their first value is taken as it (an ETF's, with the shut hours before it). On the review's caches
  that changes nothing for the complete ones but UUP, whose cache begins at 10:00 New York, half an
  hour into its first session: the ETFs (one request for all) are downloaded once more over 35 days,
  then not again.
- **No loop:** a market with nothing older (a new listing: 10 days of bars in the 35-day window) is
  covered by one download from the window's start, and not asked again, in that run or after a
  restart.
- **Bitcoin and Ether retried too:** the start-up retries skipped the spot pairs whose symbol a
  funding-only perpetual shares (Bitcoin's and Ether's perpetuals are read for their funding only),
  so on a first start (no cache) a failed download of them was not tried again in that run.
- **Without a feed** (an ETF without an Alpaca key) the session's steps are carried, as before; so
  are an FX leg's before Finnhub is heard (section 9).
- **What it costs:** offline, the back-fill asks for the session's gap with its back-off (up to
  15 minutes): 15 failed requests by 11:00 and 59 by 16:30 in the runs above, instead of 10 and 32
  (each fails at once: no limit is touched). Back at 16:30, 4 answered requests instead of 2.
- **Alpaca accepting the keys again** after refusing them: the ETFs are read with the key from that
  login on (they stayed keyless until a restart).
- **Still as before** (the seventeenth round's runs, on this code): keys refused from the start or
  revoked at 10:30, no back-fill; the refused stream asleep over an open, over Thanksgiving and over a
  weekend, every step right; the day nothing trades, no back-fill; 200 outages over the close and 120
  in a session, none taken as covered.
- The tests' hand-built caches now record how far their downloads reached: without it four earlier
  tests (five cases) failed, each start downloading the whole window, which they do not expect.
- **Tests: 320 pass** (and 1 skipped on a clean copy: the replay test needs local recordings).
- **Mutation check: 18 of 18 changes are caught**, on this round's code only. One more found a check
  nothing needs (a connector's health before its feed counts as set up: every connector has one):
  removed.

**Nineteenth round (28 Nov 2026): every known limitation that could be fixed.** The ten items of
section 11's list as of 290f049, the eighteenth round's follow-ups, and every earlier round's open
note. Checked on reproductions (offline: the real engine on a virtual clock, only the network
stubbed), benchmarks, test copies of the app and tests, on the code before this round (290f049) and
now:

| | Before | Now |
|---|---|---|
| **Started offline at 9:15 New York, back at 16:30; the first answers after that without UUP's bars** (the venue's answer has them 60 s later) | the gap given up at that answer: UUP's whole session (78 five-minute steps) and its night unknown, 1H and TODAY unknown all evening; all weekend after a Friday | asked again (a gap is given up after three answers without it, not the first; and a download covering the stale minute makes the night known): right from 16:32 |
| **The same, back at 11:00** | UUP's 9:30-11:00 (18 five-minute steps) unknown for good | right |
| **The keys revoked at 10:30, accepted again at 11:00** | 10:30-11:00 carried (29 of 30 SPY minutes off the tape); 1H at 12:00 +0.230% (true +0.153%) | downloaded at the login (2 Alpaca requests): all right, 1H right from 11:01 |
| **Offline from 9:15 to 16:30** (Alpaca requests, each failing at once) | 59 (back at 11:00: 15) | 3 (3): nothing asked until a feed is heard again; the session downloaded at the return, 1W right a week later |
| **Started offline at 10:00, back at 10:30** (the FX legs before Finnhub is heard) | carried: the computed dollar 10 minutes 0.08% off, kept so (on a harness that gave the legs a cached price: the app loads none, and in the real engine the dollar over such an outage came from ICE, right before and after: the twentieth round's review) | gaps, filled from Yahoo's quotes of the six pairs: 0 wrong |
| **Finnhub refused from 11:00, the network up** (a second copy; to 12:00) | a back-fill every minute: 60, with 118 Yahoo requests (each ICE's 60 days), 59 full cache saves, 354 "no exchange data" lines | the dollar's minutes filled from Yahoo's quotes (0 wrong), but still a back-fill and a full rewrite of every cache file each minute (59 back-fills, 64 saves, 354 small requests in the hour; this round's test stand-in never returned Yahoo's newest minute): fixed in the twentieth round |
| **Finnhub silent for 5 minutes** | 11:00-11:04 of the dollar unknown for good; 10 requests of ICE's 60 days | filled: 0 unknown; 30 small requests |
| **Every NTP server answering the same wrong time** (one box intercepting NTP; 2 days off, or 30 s) | followed: the clock 2 days (30 s) off | not followed: Binance's HTTPS time (error 0.000 s, -0.001 s); a PC clock 30 hours or 2 days off still corrected; a sync 0.26-0.33 s instead of 0.21 s |
| **A 1M candidate whose year says z +1.86** (the rule: 2; on hourly bars +2.8) | shown for 5 minutes at a start as the month's most unusual move, and picked again at every start | never shown ("Checking X against a year of daily closes..." for the seconds that takes); 6 kline requests instead of 9 |
| **A pick whose node's numbers fall under the rule** (any window) | shown until the next screen (5 minutes) | dropped once its history is in, before it is shown |
| **The close's save** (33 instruments, 12 MB; 10 minutes after the last full save; Windows allows a closing window about 4.5 s) | every file: 1.0-1.2 s; 1.6-2.2 s with every core busy | the journal: 0.03-0.14 s; 0.12-0.30 s with every core busy |
| **A hard kill** (TerminateProcess: no handler runs; a test copy) | the newest step 223 s old (up to 10 minutes) | 33 s and 59 s (the journal each minute: 269 KB and 0.3 s of CPU an hour) |
| **Logoff and shutdown** | tested by sending the app's windows the messages | also through Windows' Restart Manager (the session's end as Windows sends it): heard, saved in 0.9 s, ended |

- **Re-checked, already fixed:** a 1-minute history starting inside a 5-minute step (the eleventh
  round), the webhook test under load, the g1 carry's resolution, the dollar after a Friday-evening
  wake (the twelfth), an outage over the open, a thin ETF silent after the open and the long-sleep
  lifecycles (the eleventh to fourteenth: measured again on the real engine), refused keys and the
  clock helpers (the fourteenth), the 25 Nov flat cache (the ninth). The eighteenth round's repeated
  1-minute download after a 16:30 return is gone with the wait for the network (one answered pair).
- **Inherent, kept in section 11's caveats with the reason:** the stock screen's hourly σ and its
  last-clock-hour volume ratio for candidates (a shown pick is confirmed on the node's numbers), the
  one-off cap seeing days (no event times), no live TLT without a key, Binance's per-IP budget at a
  first start, the dollar waiting for a first tick of all six pairs after a restart (ICE's last value,
  marked stale, meanwhile: the honest read).
- **Still as before** (the seventeenth and eighteenth rounds' runs, on this code): keys refused from
  08:00 or revoked at 10:30, no back-fill; the refused stream asleep over an open, over Thanksgiving
  and over a weekend, every step right; the day nothing trades, no back-fill; 200 outages over the
  close and 120 in a session, none taken as covered; the review's live-run caches, the same next
  downloads. For the minute or two until the retry, an ETF the first answer missed reads on its price
  from before the outage (16:30:30: TODAY +0.000%, true +0.500%), as any instrument does until its
  back-fill's download is in.
- **Lifecycle fuzzers** (290f049 against now, the same seeds): 470 lifecycles (200 of every kind, 120
  long sleeps, 150 short), each the same as before: none worse.
- **Tests: 355 pass** (and 1 skipped on a clean copy: the replay test needs local recordings).
- **Mutation check: 76 of 76 changes are caught**, on this round's code only, each part on its own
  branch with the full suite as the baseline: 28 of the back-fill, keys, network and FX code, 13 of
  the NTP check, 16 of the 1M pick, 19 of the journal. One more (the journal marking the steps a
  write skips) was equivalent: removed. A test of the NTP check that timed sleeps (they stretch under
  load) waits for events now.

**Twentieth round (29 Nov 2026): the review of dbff1b2.** The nine issues it confirmed (four new in
the nineteenth round) and one more found while fixing them. Checked on the review's own harnesses
(offline: the real engine on a virtual clock, every provider stubbed; the real dashboard script in
node), on the code before this round (dbff1b2) and now:

| | Before | Now |
|---|---|---|
| **Alpaca's REST refusing the keys all day, the stream accepting them** (a login again at 10:10) | the back-fill at that login refused the keys everywhere again: the ETFs stale to the close (SPY TODAY -0.677% at 15:55, true -0.148%), 109 of 150 SPY minutes wrong | REST refused only, the stream's prints kept: every read right, 0 wrong |
| **30 runs on one folder, each ending with a pick** | ended runs' journals kept up to 40 days: 26 files, 412 KB, read again at every full save (0.08 s) and every pick's load | removed at the next full save: the last run's only, 0.002 s |
| **One cache file refused for 3 hours** | this process's journal grew every minute: 331 KB | 2 KB (that instrument's entries merged); its data back at the next start |
| **A 4-hour outage with RSS on** (the default) | the wait for the network ended at each RSS round: 80 back-fill attempts, 1,040 Binance, 160 Yahoo and 80 Alpaca requests failing; RSS shown green | 1 attempt, 13 / 2 / 1, as with RSS off; RSS shown failing |
| **Started offline 9:15-16:30 with RSS on** | 151 Alpaca 5-minute requests | 2 |
| **The Alpaca REST fallback in a 4-hour outage** | 713 requests, one every 20 s, all failing | 22 (backing off); the ETFs' first price 2.1 s after the return (9.9 s) |
| **Finnhub refusing this copy for an hour after it was heard** | 59 back-fills, 64 full saves, 354 Yahoo requests | 12, the 6 ten-minute saves only, 72; the dollar right |
| **Finnhub's stream down 3 hours, the network up** | 175 back-fills, 199 saves, 1,050 requests | 35, 18, 210; 180 of 180 minutes right |
| **Finnhub refusing this copy from its own start** (3 hours) | the dollar frozen at the start's ICE value: 180 of 180 minutes unknown | filled from Yahoo's quotes every 5 minutes: 179 right (the newest unknown), 0 wrong |
| **The news wire with MOTION OFF or reduced motion** | new headlines never shown, ages frozen ("60s ago" 2 hours later) | shown at once, ages current |
| **The same with MOTION ON, a quiet half hour** | ages stale until the next headline | current (every 15 s) |
| **local_timezone = "Asia/Islamabad"** | accepted; then every snapshot failed (API 500, dashboard empty) | a config error at the start |
| **The risk meter at -60 / -20** | LEANING RISK-OFF / MIXED drawn in the risk-off red | RISK-OFF / LEANING RISK-OFF, as +60 / +20 read on the other side |
| **WebSocket input [] / "1h" / 1 / null** | an error, the connection dropped | ignored, the connection stays |
| **The FOMC page at a start or a wake within a day of the last fetch** | fetched | from the cache |

- **Corrected in the nineteenth round's note:** its Finnhub-refused row (its test's stand-in never
  returned Yahoo's newest minute: with Yahoo current it was a back-fill and a full save each minute)
  and its offline-start FX row (a harness gave the legs a cached price the app does not load).
- **Still as before** (the earlier rounds' runs, on this code): an offline start back at 11:00 or
  16:30 (every session step right, 1W right a week later), a first answer without UUP's bars (right
  from 16:32; the weekend after a Friday right), the keys accepted again (0 off), keys refused or
  revoked (no back-fill), the refused stream asleep over an open, Thanksgiving or a weekend (every
  step right), the day nothing trades (no back-fill), 200 outages over the close and 120 in a session
  (none taken as covered), the review's live-run caches (the same next downloads).
- **Lifecycle fuzzers** (dbff1b2 against now, the same seeds): 470 lifecycles, each the same as
  before: none worse.
- **Tests: 372 pass** (and 1 skipped on a clean copy: the replay test needs local recordings).
- **Hard kills** (the review's kill test on the journal: 6 × 3 runs, and 8 × 4 within 0.7 s of each
  start): 0 values corrupt, 0 lost.
- **Mutation check: 53 of 53 changes are caught**, on this round's code only, each part on its own
  branch with the full suite as the baseline: 18 of the Alpaca REST, poll and fallback code, 14 of the
  journals' cleanup, 11 of the FX legs' cadence and start, 10 of the time zone, the risk bounds, the
  WebSocket input and the FOMC page. The wire's change, in the dashboard's script, is checked in node
  on the real script with a real snapshot. Two FX tests were too weak at first: strengthened.

**Twenty-first round (2 Dec 2026): the review of 297eb22.** Three low-severity issues; on the review's
reproductions (the real engine on a virtual clock, every provider stubbed), 297eb22 and now:

| | Before | Now |
|---|---|---|
| **Alpaca's REST refusing the keys, its stream refused (406) 10:30-11:00** | SPY's 30 minutes carried and flagged live (30 of 30 wrong, 6 of 6 five-minute steps), and so cached; 0 back-fills | 30 of 30 right: refilled from Yahoo every 5 minutes (6 refills, 120 Yahoo requests over the drop; 20 more when the stream came back) |
| **The same, the stream unreachable** | 28 of 30 wrong and flagged live, 2 more after | 30 of 30 right, and the 39 after |
| **REST accepting the keys** (the control) | 30 of 30 right, 0 back-fills | the same |
| **No Finnhub key** (08:00-12:00) | the legs priced once from Yahoo and carried: the dollar's grids a flat line (231 of 235 minutes wrong), 1H +0.00%, z 0, stale; 8 Yahoo requests | the legs keep no price: the dollar ICE's as of the start, stale, its minutes unknown, 1H warming up; 2 requests |
| **A weekday restart** (Finnhub's first ticks at +5 s) | 8 Yahoo requests | 2 |
| **The same, Yahoo slow** (1.5 s a request; first ticks at +8 s / +30 s) | "history ready" at +11.0 s / +14.0 s; 6 / 8 Yahoo requests | +9.0 s / +9.0 s (as in dbff1b2); 2 / 8 (the six pairs at once, 15 s after the download, Finnhub not having ticked) |
| **Finnhub refusing this copy from its start** (3 hours) | 179 of 180 minutes right per leg (round 20) | the same |

- **Tests: 379 pass** (and 1 skipped on a clean copy: the replay test needs local recordings).
- **Mutation check: 11 of 11 changes are caught**, on this round's code only, with the full suite as
  the baseline: 6 of the ETFs' own stream and their refill cadence, 5 of the FX legs' pricing at a
  start. The start's test timed out at first on a loaded machine (the start's cache save outlasted its
  5 s wait): it stubs the save now and waits on conditions.

**Twenty-second round (2 Dec 2026): four leftovers.** On the review's reproduction (the real engine on
a virtual clock, every provider stubbed), a76a33d and now:

| | Before | Now |
|---|---|---|
| **The Alpaca stream stalled (connected, nothing sent) 10:40-11:05, REST accepting the keys** | 25 of 25 stalled minutes wrong, all flagged live (each the trade of the minute before); 22 REST requests from 10:30; 1H at 12:00 wrong | 1 wrong: the stall's first minute, which ends before a minute's silence is noticed; 71 requests (about 3 a minute while asking, none while the stream delivers); 1H right |
| **The same, REST refusing the keys** (the control) | 0 wrong | the same |
| **The stream refused (406) 10:30-11:00, REST accepting the keys** (the control) | 30 of 30 right, 89 REST requests | the same |

- Two tests made timing-proof. Housekeeping's waits for its 3 rounds (5 s at most) instead of counting
  those of a fixed 0.3 s. The start test's refused case waited for the legs' requests by the clock
  against a 60 s grace (2000 waits of 10 ms: 31 s and more on Windows' 15.6 ms timer, 57-60 s with 8
  runs at once), so on a loaded PC a copy that waits through the grace while refused could pass, as
  the review saw. It now wants them within 100 turns of the event loop, no time passing: that copy
  fails every time (4 of 4 with 8 runs at once).
- Section 4.4's list of Yahoo's uses completed (while Alpaca's REST refuses the keys).
- **Tests: 380 pass** (and 1 skipped on a clean copy: the replay test needs local recordings).

**The US night session (2 Dec 2026, ahead of 23/5's launch on 6 Dec).** One dated calendar in
`clock.py` (section 4.1): six sessions, the 20:00 trade date, the late session's 17:00 end on early-close
days, the launch date a setting. Checked on the dates the design names (the first night, a Monday's pause
and night, a Friday, Christmas Eve's early close and the nights around Christmas, New Year and Martin
Luther King Jr. Day, Thanksgiving 2027) and on both DST weeks of 2027 (14 Mar, 7 Nov): 38 cases. Before
the launch date it answers as before, but for 17:00-20:00 on an early-close day (closed: the late session
ends at 17:00; it said post-market). `us_extended` is the day session only: with the night states its
"not closed" would have covered the night, and the IEX stream's 600 s silence limit (a reconnect every 10
minutes) would have run all night; the IEX stream now keeps that limit to IEX's own hours, 08:00-17:00.
An ETF's extended reading replaces the never-shown `ext_price`: newest by event time, late prints counted
apart, starting again at each session print; night trades and night bars stay out of the volume.
- **Tests: 431 pass** (and 1 skipped on a clean copy).

**The twenty-third round (3 Dec 2026): the extended reading only from a feed that covers it.** Found in
review:
- Without a live Alpaca feed (no key, the keys refused, Alpaca off), Yahoo's 16:00 closing print became
  every ETF's "post-market" reading, labelled "IEX only", all evening and weekend: the closing auction
  shown as an after-hours IEX trade. Yahoo's chart is the regular session, so it gives no reading now. A
  download's bars give one only from Alpaca, labelled with the feed they came on (a live print: the
  stream's). Without a live feed the tooltip says why there is none (`extended_note` in the API).
- `late_prints` counted the download's own bars (the 1-minute grid's newest after the 5-minute one's, one
  more with every back-fill). It counts prints reported after a newer one now, as meant (the night's ATS
  prints at 21:00, Form U).
- **Tests: 435 pass** (and 1 skipped on a clean copy).

**The US stocks view, Phase 1 (2 Dec 2026).** Section 3.10, behind `[us_market] enabled` (off). Run live
on the keys (REST only, Wikipedia left out after the first run's refusals) and on a synthetic market in
the tab itself, which found seven things the tests had not:

| | Before | Now |
|---|---|---|
| **Before 09:30, the REG view** | read today's empty book under the last session's label: "LAST SESSION · Tue 1 Dec · final", $0, 1,500 stocks unchanged | the last session from its day file: $680B, net +$9.95B, 859 up, 635 down; its 1H the session's last hour |
| **A first run** | all of history first (54-55 requests a session: ~30 minutes at 20 sessions), today's data after it | today first (ready in 100 s before the open), history behind it, the lanes before it at every request |
| **The trade date turning on a day the lane had not finished** | written as that session's day file, empty, so history never fetched it | not written; history fetches its regular session |
| **History beside a watched live lane** | each session cleared today's IEX minutes and taught the nowcast a past day's bars | today's alone |
| **Wikipedia refusing** (403) | asked again every round, ~1,000 times a minute, until the run was stopped | once, then again after 10 minutes; a User-Agent naming the view, and your contact if set |
| **The tab** | the empty state overlay stayed over the treemap (a style's display beat `hidden`): dimmed, every click taken; the map stayed above the view | both hidden for real |
| **Its side panel and breadcrumb** | the market's figures under a sector's name; a deep link's crumb an id | the group's own figures, the market's beside them; the path from the server |

- Also: keys refused to the view's own requests were asked again every 2 seconds (now after 10 minutes);
  TODAY's REG return was measured from a pre-market print where one existed (now the previous regular
  close, as the baselines are); a new classification re-groups today's figures (no catch-up again); the
  history tables aggregate a day once per classification (each rebuild did all of them again).
- **Tests: 472 pass** (and 1 skipped on a clean copy).

**The US stocks view, Phase 2a (2 Dec 2026): 1W and 1M.** Whole regular sessions from history (now 22, to
hold any 1M window) and today's from its book; a year of daily bars for 1M's rvol and σ (whole weekly, 2
requests a session after that); `/api/v1/us/movers`; the 1W and 1M chips. Each session's per-stock arrays
are kept in float32 (half the memory: about 3.5 MB a session at 1,500 stocks). The daily bars' table is
built once per file and classification (each rebuild of the tables read it again).
- **Tests: 478 pass** (and 1 skipped on a clean copy).

**The US stocks view, Phase 2b (2 Dec 2026): rotation arrows.** `rel_z` on every group (against the parent the
snapshot reads under), the map's edge rule on the siblings' excess returns and their step correlations, solid
when net buying pressure agrees; the reasons for the boxes without one, in this view's words. Checked in the
tab on the synthetic market: 8 arrows (6 flow-confirmed), Unclassified and two neutral sectors with their
reasons.
- **Tests: 481 pass** (and 1 skipped on a clean copy).

**The US stocks view, Phase 2c (2 Dec 2026): approximate labels and cap weights (Finnhub).** The peer vote with
its leave-one-out gate, the industry crosswalk, ADRs' home listings left out of peers and caps, share classes
splitting one cap, the labels task on its own budget beside the rounds (saved every 50 calls: a restart goes
on), a refused key leaving the view as it was (asked again a day later).
- **Measured live** (2 Dec 2026, on a subset: 140 profiles and 100 peer lists in 470 s at 30 a minute): the
  1,500 hold 1,049 stocks the S&P lists label and 451 outsiders; every profile answered (132 of 140 a stock's
  own US listing in USD, the rest ADRs' home listings). The leave-one-out gate, from 53 votes: 94% right at
  the sub-industry, 98% at the industry, 100% at the industry group and sector. 33 of the 40 largest outsiders
  placed (23 by peers, 10 by Finnhub's industry); the other 7 are foreign companies whose Finnhub peers are
  all home-market listings, Unclassified until the crosswalk from all the profiles covers their industries.
- **Tests: 486 pass** (and 1 skipped on a clean copy).

**The US stocks view, Phase 2d (2 Dec 2026): connectable.** The WebSocket with topics (snapshot, group, movers,
status) and its limits, `fields`, CSV, `/history/{id}`, `/export/{date}`, the daily export file, SSE topics,
`MoneyFlowClient.us` and `examples/us_client.py`; the schema frozen at `moneyflow.us/1`. The example client is
tested over REST, the WebSocket and the export file, against a real server.
- **Tests: 489 pass** (and 1 skipped on a clean copy).

**The US stocks view, Phase 2e (2 Dec 2026): sector ETF activity.** 18 funds in a book and day files of their
own (a flat tree: each its own group, so the same-clock baselines apply unchanged), in the lanes' own requests,
their history after the stocks'; the panel and `etf_activity` in the market's sector snapshot.
- **Tests: 492 pass** (and 1 skipped on a clean copy).

**The US stocks view, Phase 2f (2 Dec 2026): the extended hours, IEX priors, the estimate's error.** History's
newest 10 sessions with their pre- and post-market (day files say which hold them), EXT and ALL baselines, IEX
priors from 3 sessions, the nowcast's error by group as shown. Found by the live soaks: the error measured per
stock and bucket read 59-193% (one stock's 5 minutes on IEX is thin): the screen shows groups, now measured so;
and the later history stages never started on a complete stock history (an upgrade, a restart): each starts on
its own work now.
- **Measured live** (Wed 2 Dec 2026, 35 minutes of the regular session from about 11:35 New York, the live lane
  kept on as an open tab keeps it): on a complete stock history (an upgrade's case) the later stages started
  on their own, the funds' sessions and the IEX priors of 3 sessions in 110 requests and 4 minutes; the whole
  run asked 223 (live 70, confirmed 21, today's catch-up 20) with no error. The estimate's median error, each
  whole bucket the live lane saw against SIP's dollars once they arrived: the market 4.2%, its sectors 7.3%.
  Memory flat once the priors were in: 276.5 MB at 5 minutes, 277.4 MB at 35 (279 at most); a snapshot
  69-408 ms.
- **Tests: 495 pass** (and 1 skipped on a clean copy).

**The US stocks view, Phases 3 and 4 (2 Dec 2026).** Phase 3: the webhooks, the light theme, the phone layout
and its sheet, search and the keys, prefetch, the heat strip and the usual-range band, 52-week highs and lows and
moving-average breadth, the map's US card, the night chip (off until the probe's check). Phase 4's options,
each off unless set up: the standalone server, the SEC rung, the validation tool; 3,000 stocks are a setting
(`universe_size`, history about twice the requests). Not built then: the ETF stream tap (it shares the map's
one Alpaca stream: built on 25 Dec 2026, with the user's OK) and SSGA's holdings labels (optional; Finnhub's cover the
same stocks); the most-actives calibration either: it ranks by shares or trades, so its top names are low-priced
ones, few among the 1,500 by dollars (checked live). Found in the tab: the US chips never showed which was selected, and the night chip came back
enabled; both fixed.
- **Checked**: in the browser pane, on a synthetic market served by a scratch server: drilling down and back,
  the tooltip and the side panel, the arrows, 1W and 1M, search and the keys, both themes, the heat strip and
  its band, a phone's 375 px (no sideways scrolling) and its sheet, the map's US card; the self-test's US checks
  passed, 16 of 16, against it. Live, the 35-minute run in the 2f note had this phase's code in, with no error;
  at about 12:10 New York its arrows ran from Information Technology (-1.6%) to Health Care (+2.0%),
  Utilities, Industrials and Financials, all flow-confirmed.
- **Tests: 504 pass** (and 1 skipped on a clean copy).

**The US stocks view, Phase 2f fixed (2 Dec 2026).** Measured live, history's extended hours took 9 requests a
session (10 sessions in 92 requests and 2.3 minutes), not the 57 first estimated: they trade thinly, and a page
of 5-minute bars holds more of them. Merging them changed what it must not: wherever a stock traded at 09:25,
its 09:30 bucket (the opening auction's) lost its net, measured again with no sigma (a day file keeps none). A
bucket loaded from a day file now keeps its net as written; a bucket measured in the book is measured again
against a new close, as before.
- **Measured live** (2 Dec 2026): re-run with the fix on three more sessions (12, 13 and 16 Nov), the merge
  left their regular buckets byte for byte as history wrote them, the 09:30 bucket's net included (its |net|
  46-71% of its dollars, as in sessions never merged, with 630-680 stocks trading at 09:25 in each). Today's
  pre-market then read against 13 sessions: the market's rvol 0.78, flow z -0.12. With no member's return
  known (no previous close yet), breadth's up-volume share is null and the view shows a dash, not 0 / 0.
- **Tests: 507 pass** (and 1 skipped on a clean copy).

**The US stocks view: what a window waits for (2 Dec 2026).** Found in the tab on live data: a window not ready
yet (1W or 1M while history comes in, on a first run up to half an hour) left the previous window's figures on
screen under the new chip, with no word; and during a first use's catch-up, today's windows showed today's empty
or partial book, every sector at $0. Now today's windows wait for today's catch-up (503, "warming up"); the streams
say why they send nothing (an `unavailable` event or message, additive); the tab dims the last window's figures
the moment the window changes and shows the reason until its own arrive; the map's US card says "warming up".
- **Checked live** (the view on its own, `serve`): a restart's warm-up showed its reason over an empty map, never
  a table of zeros; 1M then answered (21 sessions: $14.4 trillion traded, net -$118B, flow z -0.9, return
  -2.7%); a window change dims the last window's figures until the new ones come (200 ms for TODAY). The same
  run fetched 10 sessions of history again and merged their extended hours with the fix above: each kept its
  09:30 bucket's net as before the merge. The self-test's US checks (`--us`) passed against it, 16 of 16: each
  window's live snapshot matches its JSON Schema, the sectors add up to the market.
- **Tests: 509 pass** (and 1 skipped on a clean copy).

**The US stocks view: Finnhub's first run in full (2 Dec 2026).** Run live in full for the first time (the 2,101
calls a first run asks), one call timed out after 1,754 and the task stopped to wait its hour, with 347 peer
lists and the gate's scores still to come. A call that times out or meets a 5xx is now asked again twice first
(through the budget each time); the SEC option's calls too.
- **Measured live** (2 Dec 2026, the whole first run): 2,101 calls at 30 a minute (1,754 in 58.7 minutes, then
  the 347 left in 11.4 with the fix), memory flat at 54 MB. Every profile answered but one (1,499 of 1,500;
  1,335 a stock's own US listing in USD), and 596 of the 601 peer lists. The gate, on its full sample: 96%
  right at the sub-industry, 97% at the industry, 98.5% at the industry group, 100% at the sector. 447 of the
  451 outsiders placed, 20.4% of the universe's dollars (0.1% left unplaced): 192 by their peers (180 to the
  sub-industry), 255 by Finnhub's industry (39 in the crosswalk). ANT and ZS in Systems Software; SNOW, NET and
  CRWV in Internet Services & Infrastructure; RKLB in Aerospace & Defense; the ADRs (TSM, ASML, ARM, BABA,
  MELI) by their industry.
- **Tests: 511 pass** (and 1 skipped on a clean copy).

**The US stocks view: round 23's review, its high findings (3 Dec 2026).** On the synthetic market every session
trades alike, so rvol reads 1.0 when the reads are right:
- **A split corrupted returns.** The day files keep the prices of the day they were fetched; S003 splitting 4:1
  read -75.3% on its ex-date (z -21), its sector -20%, 1W -77% for a week, and the ex-date's session went into
  history at -75%. Splits come from Alpaca's corporate actions now and the files are read on today's scale (the
  same returns as a run that fetched everything after the split). Live: the endpoint answers this plan's keys
  without a symbols filter (170 splits from 1 Nov to 3 Dec 2026, one page).
- **The confirmed lane compared part of a window with all of it.** Its figures stop at the SIP edge, its
  baselines ran to the window's end: 1H read 0.67x all day, TODAY 0.0 at 09:50 and 0.29 at 10:00, EXT 0.8x
  before 08:00 on either lane. Each lane's window now ends where its data do, its baselines with it: 1.0 at
  10:00, 11:28 and 14:00 (nothing to read at 09:50: no rvol rather than 0).
- **The live lane left the newest minutes empty.** It asked the last two minutes only, so each first use left
  the 16-21 minutes since the SIP edge at $0 (1H 0.61, TODAY 0.75 at 11:00). It asks from the edge now: every
  bucket since then estimated, 1H and TODAY 0.94-0.96 at first use (the IEX shares not learned yet) and 1.00
  half an hour on. A failed round is asked again from the same minute.
- With them: 1H under the regular session took in the pre-market from 09:30 to 10:25 and was "final" from 16:05
  (its last buckets still unconfirmed); the closing auction was estimated from IEX's post-market prints; the
  opening and closing crosses and part-held buckets pulled the learned IEX shares down; the bucket in progress
  is measured with its sigma scaled to its minutes (sqrt of the share elapsed); a cached frame now follows a
  window that changed without new data.
- **Tests: 520 pass** (and 1 skipped on a clean copy).

**The US stocks view: round 23's review, what touched the map (3 Dec 2026).** Measured with the review's own
harness at full size (1,500 stocks of a 5,000-symbol directory, 22 sessions, 298 groups), offline:

| | Before | Now |
|---|---|---|
| **The map's 1 s tick** beside the view | held 0.3-1.7 s by each read, lane update and IEX priors' session (all on its event loop) | at most 22 ms late alone, 91 ms during the view's first run (p99 72 ms), 29 ms with the lanes and the tab's reads: the view's CPU work in a worker of its own, Alpaca's pages parsed there |
| **Memory** (the view, once ready) | about +220 MB after a restart, +400 MB at a first run's peak; `selftest --us` failed its 300 MB check | about +115 MB, +195 MB at the peak: Alpaca's bars kept in arrays (~70 bytes a bar, a dict's ~700), the history tables in float32 blocks with the stocks' rows over the regular session only (37 MB at 22 sessions), today's book in float32 (6 MB) |
| **Stopping** with the view's tasks running | its history, labels and SEC tasks went on through the map's final save; a US WebSocket held the stop ~45 s | cancelled with the map's feeds; the sockets closed at once |
| **The map's page on a phone** with the view on | the view switch and THEME button did not wrap: the map's right column of nodes off the screen; the switch unstyled until the view's first visit | wrapping, styled from the first load |
| **The map's stream** around the US tab | a drop just before switching reopened it behind the tab, and coming back opened a second one (every snapshot parsed twice) | paused for real; the news wire fetched every minute meanwhile; the footer shows the US view's own stream (a stopped service said, its figures dimmed) |

- Also on the streams: an unknown or vanished group is a 404 before an SSE stream starts (an `error` event and
  the end mid-stream: the browser asked again every few seconds, forever); a WebSocket whose send stalls is
  closed (its pushes had ended with it left open); `fields` sent as a JSON list works. A rotation change inside
  the webhook's 15 minutes is sent once they are up (it was dropped), and the events carry their notices. The
  classification asks its pages' revisions first and downloads them only when one changed.
- **Tests: 526 pass** (and 1 skipped on a clean copy).

**The US stocks view: round 23's review, the rest of its medium findings (3 Dec 2026).**
- **No contact meant no sectors** (the reviewer's own live run): Wikipedia refused, all 1,500 stocks sat in one
  Unclassified group and the Finnhub labels never ran (they waited for history and voted GICS labels). Now the
  sectors come from the SPDR funds' holdings and Finnhub's industries (above), the labels' profiles from the start,
  and the tab says what a contact is and where it would go. Live: the funds' files answer with no contact (XLK
  76 holdings, XLRE 30).
- **The session's close** was the auction bucket's last print, a post-market trade before 16:05 (an after-hours
  move on news was booked to the session, and the next day measured from it): it is the bucket's first print, the
  closing cross, in the day files, the anchors and the pinned session's returns.
- **A regular-session return before its first regular bucket** read the pre-market's move (09:30-09:51 on the
  confirmed lane): unchanged until the session has a print.
- **A new universe member** kept the ranking's close as its anchor (a two-session move as one day) and never got
  its history: its sessions are fetched into the stored day files (a request a session) and its anchor is unknown
  until then.
- The stock rows carry their estimate share (the LIVE est. marks at the stock level); the standalone `serve --host`
  beyond this PC needs `[server] token` (the map's rule) and `/` keeps `?token=` on its way to the page; the guard's
  refusals and an unknown path under `/api/v1/us/` are the contract's error object.
- **The tab**: Escape and a crumb pass the single-child levels (they re-opened the child: Escape stayed put); the
  treemap keeps its tiles in place while the shares hold (re-squarified on every update, tiles swapped places and
  the keyboard's selection moved to another group); Enter in search uses this query's results; the light theme's
  tooltip and text are readable; the tooltip stays inside the map; a deep link to a group that is gone says so; the
  sparkline follows the lane and the theme; tile labels keep their contrast on the strongest tiles.
- **Tests: 533 pass** (and 1 skipped on a clean copy).

**The US stocks view: round 23's review, its low findings (3 Dec 2026).**
- CSV (`format=csv`, the export file): a cell starting with `= + - @` (or a tab or a return) gets a leading
  apostrophe, so a spreadsheet never runs a group name from Wikipedia's tables as a formula.
- A webhook target naming a US event starts the view with the map (a webhook-only run sent none); the night's
  state reads the probe's own check (it read a key the probe never writes); `/search` and the map's US card carry
  the notices; `/status`'s errors name no local paths (an OSError named its file, the account's name in it);
  rows cut to `fields` keep what the schema requires, a cut list says so (`rows_total`, `truncated`), and the
  schema describes the other answers (`$defs`: groups, stocks, history, search, status, errors, the streams).
- The symbol directory is checked once a trade date: a stock gone from it (a ticker change, a delisting) is not
  asked any more (unknown, not "did not trade" at $0 until the weekly re-rank) and the ranking runs again that
  night outside the US day session.
- `[us_market]`: a wrong type is a config error (it crashed the start, or `enabled = "false"` turned the view
  on), and `history_sessions` is 22 at least (fewer broke 1M).
- Not changed: σ5's level and time-of-day profile stay the fallback (each stock's daily σ over sqrt 78, the
  generic U shape; flat outside the regular session): the history's stored nets were measured with them, and a
  learned σ for today alone would set today's flow against baselines measured another way. The bucket in progress
  is scaled to its minutes now. Learning both together (history measured again) is a later step.
- **Tests: 537 pass** (and 1 skipped on a clean copy).

**The US stocks view: Escape past an only child, found live (3 Dec 2026).** Checked in the tab on live data, the
fix above still stayed put: each update rebuilt the crumbs from the server's path, which did not say which levels
were an only child. The path marks them now (`path[].single`), so Escape and a crumb pass them (NVDA's search
result, four levels down a chain of only children: Escape back to Information Technology).

**The US stocks view: the review of the no-contact round (3 Dec 2026).**
- The universe: a stock gone from the symbol directory is not ranked again (a delisting Alpaca still had a
  month of bars for stayed in, and the next day's check asked for a re-rank every night); a failed re-rank is
  asked again an hour later, not every round; daily bars that failed are not a ranking (the last one is kept).
- EXT during the regular session: the pre-market's 09:25 bucket is whole in the baselines (the live lane read
  rvol 1.23 falling to 1.00 every 5 minutes).
- The ETag and the SSE/WebSocket pushes follow the window as well as the data (at 09:30 a poller kept the last
  session's final frame; over a weekend, 1W kept Friday's).
- The extended-hours merge keeps a day file's `fetched_by` and puts bars fetched after a split's ex-date on the
  file's scale (a new member's closes were divided by the ratio a second time).
- The contact goes to Wikipedia only: the sector funds' downloads from State Street carry none. A new grouping
  (the labels, the funds, a ranking) is built by the next round, so a read never sees the tree gone (a 500 or a
  dropped stream); a read that fails answers the contract's error object.
- `[us_market] history_ext_hours` must be true or false (a quoted "false" counted as true).
- The tab: tile labels in black or white, whichever reads better (4.6:1 at least; light ink on mid fills was
  2.6-4.3:1); **closing auction pending** until SIP has it; without a contact the sources are named as they are
  (the S&P 500's sectors from the SPDR funds, the rest from Finnhub's industry, `taxonomy.ssga_share`; no
  Wikipedia notice); a tile whose share moved over 10% lays the map out in the order it had (the tiles keep their
  places); the news wire fills on a US tab opened directly; links readable in the dark theme; the light theme's
  green and red at about 5:1.
- **Tests: 540 pass** (and 1 skipped on a clean copy).

**The US stocks view: the map's circular view (3 Dec 2026).** The treemap was hard to read, so the tab now
draws as the money flow map does, from one shared drawing (`static/flowdraw.js`, loaded by both pages):

- A level's groups are circles on a ring: the 11 sectors (and Unclassified while some stocks are unplaced), a
  sector's industries, an industry's 15 largest stocks and one "others" circle. Size by dollars traded (area),
  colour and glow by flow z as on the map, the level's own figures in the centre where the map has the Fed.
- The rotation arrows are the map's flows: red to green, wider with the weight, dashed when net buying pressure
  does not confirm them, bowed around the centre, with the map's particles. One MOTION setting for both views
  (off by default with reduced motion).
- Kept: the windows (1H, TODAY, 1W, 1M), REG, EXT and ALL, the LIVE est. and SIP lanes, search, the hover
  figures, the drill-down and breadcrumb, the table (sortable, every member), the themes and the phone layout
  (no sideways scrolling at 375 px). The rotation list now comes before the sources note. The API and the data
  are unchanged.
- **Tests: 543 pass** (and 1 skipped on a clean copy).

**The US stocks view: the review of the circular view (23 Dec 2026).**

- The light theme: the risk meter keeps a dark card (its needle and hub were near-white on white, the score's
  halo a heavy black outline), and the dark cards (both maps, the risk meter) keep the dark theme's green and
  red (the light theme's were 3.4-3.6:1 on them).
- The ring: a hover is drawn at once when no arrows move (a stocks level); a new window, level or lane, or a
  lost stream, dims the ring with the rest and stops its particles, and nothing reads the level still loading
  (a TypeError per mouse move); a tap on a phone opens the sheet only (the tooltip showed as well, and stayed);
  "others" counts its stocks ("43/43 traded", not "0/0") with its φ; one stock crossing the 15/16 cut, or a
  circle leaving, moves one circle, not most of the ring (a circle more than it had room for still spaces the
  ring out again).
- The map's drawing is pinned to the code it was moved from (68fbb06): 20,000 layouts' curves, the particles,
  1,050 spheres and 500 edges drawn into a recording canvas, the same to the last bit; its curve reads only the
  layout's four fields.
- **Tests: 546 pass** (and 1 skipped on a clean copy).

**The US stocks view: the night session, NIGHT (23 Dec 2026).**

- The probe, run after the launch: this free plan's SIP bars hold the night (all 168 five-minute bars of SPY and
  QQQ for the last one), so NIGHT is built (section 3.10): its own book, files, baselines and window, the API's
  `session=night`, `freshness.night_open` and `window.next_night_open`.
- Checked live on 23 Dec: the last night's total, $3.344 billion in 553 stocks, equal to a separate sum of the
  raw bars, and no stock of the 553 off by 0.1%.
- **Alpaca's split adjustment changes at midnight New York**: on the night before an ex-date the adjusted price
  jumped by the ratio at 00:00 (POLA, 14 Dec: 3.77, then 0.25), a false flow. The night's bars are asked
  unadjusted, and a stock that splits the next morning has no return that night.
- A daily bar's high and low are still the regular session's only, so the 52-week figures hold; its volume now
  holds the night's (six days of SPY, QQQ, NVDA and AAPL: 0.1-4.4% of the day).
- EXT, ALL and NIGHT say why they have no arrows (no price yardstick outside the regular session); they said
  "history warming up".
- The breadcrumb leaves out an only child that repeats its parent ("Semiconductors › Semiconductors · other
  (approx.) › …": the same stocks, and a click on either led to the same level).
- The map's page looks in the API's index for the US view: asked itself while off, it answered 405, an error in
  the browser's console.
- Two of the US service's tests failed on a busy PC and are fixed (a socket nothing read from, closed by the
  server's ping; a limit on the event loop's lag under what a PC at 100% CPU gives).
- **Tests: 552 pass** (and 1 skipped on a clean copy).

**The US stocks view: its start and its clicks, faster (23 Dec 2026).** Measured on a PC kept at 80-100% CPU by
other programs, on the real data (1,502 stocks, 23 sessions):

- After a start the history's tables were one job of 51 s of CPU, and the page's first read waited 59 s behind it.
  Each stock's buckets are now added up at its sub-industry and rolled up once (they were added to its five
  groups one by one), a session at a time: 13 s of CPU, and no read waits more than about 2 s. The day's
  catch-up took 5.1 s and takes 2.2 s, the year of daily bars 3.8 and 1.0 s. The figures are the same: the tests
  compare every table with the plain sums.
- A click opens its level in one read (`level=next`). Without Wikipedia's industries each industry group is a
  chain of only children, and the page read them one after the other; the hover's read ahead warmed the first.
- With `activate = "always"`, a start in market hours answered with an empty market ("$0 traded") until today's
  bars were in; it says that it is loading, as a first use does.
- As CSV, a level with no groups below its parent gives its stocks (the file was empty).
- **Tests: 559 pass** (and 1 skipped on a clean copy).

**The US stocks view: its net against the tape (23 Dec 2026).** The open item "learn each stock's σ5" was tried
against the trades themselves first, on 1,290 stock-windows of 5 minutes:

- A learned σ5 (each stock's own level and the market's time-of-day profile, right out of sample) agreed no better
  with the signed trades (correlation 0.34 against 0.33): not built. Eight other formulas from 5-minute and 1-minute
  bars gave 0.35 at most one by one, and 0.36 all fitted together (out of sample): not built either.
- What was wrong was the size (section 3.10's table): the view's net dollars were further from the trades' net than
  a plain zero. They are 0.2 of what they were, so the net dollars in the notes above are five times today's; φ is
  shown in percent. Colours, flow z, arrows and every ratio to usual are unchanged: they compare the net with its
  own past. The day files say which size their nets were measured with, and older ones are read at today's (nothing
  is fetched again); the export's older rows are converted once.
- How a trade is signed mattered as much as the formula: by the quote at the trade's own time, buys that lifted the
  ask read as sells (an exchange stamps the new quote first). An exchange's trades are at the bid or the ask most
  often 0.05 ms before their time (58%, 54% at the time itself), off-exchange ones around 1 ms.
- A sector's colour and the arrows were then set against the trades as well (90 sector-sessions; section 3.10): a
  coloured circle is right about 7 times in 10 over an hour or a whole day (a first look at 20 sector-sessions had
  said 9 in 10 for a day), a solid arrow about 7 in 10 over an hour, a dashed one 6. What they mean, and that they
  do not forecast, is now said on the page.
- `python -m moneyflow.usmarket tape` measures it again (section 10's tools).
- The US ring reads more easily. An arrow is led clear of the other circles, their labels and the centre (the map's
  own bow ran through one circle in five and one label in four); a thick dashed arrow no longer looks solid; a label
  stays readable over an arrow, its name whole where there is room; "Unclassified" with next to no dollars is left to
  the table. Beside it, two short lines say what green and red mean; the long notes are folded under them.
- Outside regular hours the estimate was then checked too (22 sessions before the open and after the close, 13 nights;
  section 3.10): good before the open, weak after the close, not to be confirmed at night. "Right about 7 times in 10"
  stood on every window; each now says its own.
- A stock can be green and down (it gapped down, then rose while it traded): the page now says that a jump between
  sessions is in the return, not in the colour.
- The ring, once more: an arrow is as thick as its rotation is strong (it was its share of the arrows shown, so a weak
  one alone looked the strongest); the moving dots stay between the circles; a month's dollars read $12.94T, not
  $12944.81B; on a phone a sector's short name (Info Tech) instead of a cut one, at most 12 circles, and labels that
  touched moved apart; the centre's name whole, on two lines or (a phone) in smaller letters, instead of cut.
- A level with no arrow at all says why in a sentence (18 to 23 December: by price, three sectors rose clearly against
  the market, none fell clearly). A group's own reason says its price rose or fell (it said "was bought", also under a
  red circle).
- TODAY's strip under its usual range no longer turned up under 1W when its data came late, nor stayed away when one
  came back to TODAY from another window.
- 1H before the open (EXT, ALL) gave the whole pre-market's return, from yesterday's close, for the last hour's
  (24 December, 06:35 New York: +0.28%, 367 stocks up and 87 down; that hour itself: +0.04%, 174 and 108). It is
  the hour's own now; on twelve large stocks it equals the exchanges' bars to four decimals.
- A past session closed at the first print of its closing bucket, often a late ordinary trade and not the cross (Intel
  on 23 December: 57.905; its official close: 58.00). Of 43,317 closes in 28 sessions 5.4% were off by more than 0.1
  points, and a day's return of the market by up to 0.17. The anchors, the last session, 1W, 1M and the export read
  the official closes now, from daily bars that were fetched anyway.
- A figure that rounds to zero has no sign and no colour (never a red -0.0σ), whichever page shows the view; "Loading…"
  stands over the ring when a busy PC takes more than 1.5 seconds to answer (it was an empty card).
- Dollars just under a unit are rounded into it ($1.0M, not $1000K), on both pages.
- A new night whose first request comes back without a trade is asked again 5 minutes later during its first hour
  (it was an hour later: the last night would have stayed on screen until then).
- **Tests: 577 pass** (and 1 skipped on a clean copy).

**The US stocks view, seen live on Christmas Eve (24 Dec 2026).**
- After the 13:00 close the after-hours read "0.07x usual", its last hour 0.01x: at the same clock the other days had
  their regular afternoon. An early close is compared with its like now (section 3.10: 0.30x and 0.28x), the finished
  short session too (its auction stood against an ordinary 5 minutes), and other days' afternoons leave it out. The
  status line says "regular to 13:00", and ALL's "04:00-17:00"; the last hour of EXT and ALL says when its day is over
  ("to 17:00 · final"; it went on as "the last hour" until 20:00).
- The live estimate was about 20% too low all morning: IEX had 4.2% of the trading, 5.6% in the sessions before, and
  the learned shares move slowly. It follows the day now: the last hour's confirmed dollars against what IEX said of
  them, by sector, drawn to the market's and that to 1. In the hour before the close IEX's share rises (to 1.24 times
  the day's in the last 15 minutes): allowed for too, or the last hour would have read 8% too high. The median error
  of the dollars over 21 sessions (1,553 stocks, the regular session but its first 5 minutes; the 16-21 minutes not
  confirmed yet kept hidden from it):

  | | as it was | now |
  |---|---|---|
  | The market, 5 minutes | 7.8% | 5.0% |
  | The market, 20 minutes | 7.1% | 3.6% |
  | A sector, 5 minutes | 10.0% | 9.0% |
  | A sector, 20 minutes | 7.7% | 6.3% |
  | The market in the hour before the close, 5 minutes | 7.7% | 5.1% |
  | The market, a whole session | 3.1% | 1.0% |
  | Christmas Eve alone, the market, 20 minutes | 17.7% | 3.7% |

  The first 20 minutes after the open stay as they were (nothing is confirmed yet). A correction by the clock for the
  whole day was tried too: no better, and worse at the open.
- The sector funds' newest 16-21 minutes read about three times too high on the live lane: each fund was scaled up as
  if IEX had 2.5% of its trading, and IEX has 8% of these funds' (4 to 13% by fund; 29 sessions). A fund's last hour
  showed 1.59 times what had traded (the median), TODAY 2.2 times at 10:00 and 1.27 at 11:00; 0.97, 1.04 and 1.00 with
  each fund's own share, learned with the stocks' in the same requests. One fund's estimate stays rough: 28% off over
  20 minutes (IEX has 56 of its 830 trades in 5 minutes). Its net takes the time of day's usual move into account now,
  as the confirmed figure that replaces it does.
- The live estimate is the regular session's alone now. Before the open IEX has 0.15% of the dollars and after the close
  0.01% (about 5% in the session; 19 sessions), so the newest 20 minutes of EXT were next to nothing: on the live lane
  TODAY showed 0.81 to 0.91 of what had traded by then and 1H 0.42 to 0.77 (medians at 08:30, 09:00, 09:25, 16:30
  and 16:55 New York), which read as a quiet market. EXT shows confirmed data on either lane, 16-21 minutes late, and
  the status line says that there is no estimate; IEX is not asked for these hours. At the open the session's first
  minutes count from 09:31, though the pre-market's last ones are not confirmed yet.
- The answers come faster. Each read added up the same 1,556 stocks four or five times, each new minute again, longest
  at the end of a day; once is enough. 53 different reads of a finished day, side by side with the version before on a
  busy PC: 13 s in all instead of 103 s (EXT 0.25 s instead of 6.7 s, a week 0.3 s instead of 4 s), each of the 61,943
  values the same.
- `/api/v1/us/movers` with nothing more said gave two empty lists: it asked for flow z, which a stock has over 1W and
  1M only. It is by net dollars then. `/api/v1/us/export/{date}` has a session once its day is over; it waited for the
  next trading day (after Christmas Eve: Monday).
- A session has its official closes the same evening (it was the next trading morning, after a holiday weekend days
  later): 30 of 30 stocks to the cent the exchanges' own closing prints.
- `history?res=5m` called a bucket with nothing in it yet confirmed; it is confirmed once SIP's data reach it.
- TODAY's strip is drawn to the session's own end (13:00 on an early close; it kept a whole day's width).
- The view on its own (`python -m moneyflow.usmarket serve`): an address with a group in it (`/#/us/us:sec:45`) opens
  that group (it opened the market).
- **Tests: 585 pass** (and 1 skipped on a clean copy).

**The US stocks view: the sector funds trade by trade (25 Dec 2026).** With the user's OK, their single trades come over
the map's own Alpaca stream while someone watches the live estimate (section 3.10, Sector ETF activity).
- Alpaca's stream takes 30 channels: a symbol's trades are one, its quotes another, minute bars none. The map uses 12, the
  18 funds fill the rest. One more is refused (error 405) and what was there stays: tried on the real server.
- **The map's symbols come first.** The funds are asked for in a message of their own, only once Alpaca has confirmed the
  map's, and again so after each reconnect. A refusal, a map with more symbols of its own, or a fault in the view changes
  nothing for the map: nothing of the map's is given back, and the funds' trades never count as a sign of life of its own.
- A minute built from the trades is the bar Alpaca builds from them: over 12,162 minutes of two sessions the same open in
  all, the same close in 99.9% and the same volume in 99.8% (an odd lot counts by its dollars and sets no price).
- **What it brings,** over 7 sessions: the newest price shown is 16 s old instead of 58 s (the median), and 0.01 instead of
  0.02 percentage points from the market's (4 funds on 2 sessions). Fresher; the dollars and the net are as rough as before.
- The trades are laid over a copy of the funds' figures: what is saved and confirmed comes from Alpaca's bars alone.
- **Tests: 593 pass** (and 1 skipped on a clean copy).

**The US stocks view: how far to trust the live estimate's colours (25 Dec 2026).** Three sessions (16, 18 and 22 Dec) run
again minute by minute through the view's own live lane, its net set against the confirmed one:
- The newest 20 minutes: the same side 96% of the time for the market, 93% for the sectors, 89% for the industry groups, and
  about 10% too large. 1H, its last 20 minutes live: 98, 95 and 93%, and 2 to 4% too large.
- Tried and left out: a thin stock's bucket, estimated from its first minutes alone, brought up to its five minutes once
  they are over. Such buckets have 83% of their confirmed net now; they would have 73%.
- A first run took IEX to have 2.5% of every stock's dollars until it had learned their shares, some minutes later; the 1,500
  stocks' is 5.1 to 6.2% (28 sessions). It starts from 5.5% now.
- A test on the map's own object: the view finds its stream, and the map's default symbols leave room for all 18 funds.
- **Tests: 594 pass** (and 1 skipped on a clean copy).

**The US stocks view: the sector funds' net from their own trades (25 Dec 2026).** Their net from bars was set against
their trades (56 fund sessions of 15 to 22 December 2026, 4.7 million trades, each signed by the quote it met):
- It said little about them: a correlation of 0.25 over 5 minutes, 0.12 over an hour and -0.54 over a session (four
  dates only: anything from -0.74 to 0.09). On single stocks the same method has 0.38, 0.30 and 0.18 (section 3.10).
- Each trade signed by the last price change, no quotes needed: 0.84, 0.90 and 0.95. That is what the table shows now
  (section 3.10, Sector ETF activity). IEX's trades alone, the only ones without delay, do not do (0.21, 0.06, 0.21):
  the newest minutes stay the bars' estimate.
- **Tests: 601 pass** (and 1 skipped on a clean copy).

---

## 11. Limits: what is real-time and what is not

| Truly real-time (≤ 0.4 s) | Real-time **proxies** | Delayed or slow (labelled) |
|---|---|---|
| Bitcoin, Ether (Binance spot) | Nasdaq 100, S&P 500, the notable stock, gold, silver, oil: **Binance perpetual index prices**, not the cash index or ETF. Weekend prices are perpetual price discovery. | **VIX level: 15 min delayed** (licence) |
| Binance perpetual index and mark prices (1 s) | Bonds outside US hours: **TMF perpetual ÷ 3** (thin, about $2M/day) | **10Y yield: FRED daily close**, 1-2 business days old |
| DXY computed from OANDA FX (~0.3 s) | VIX direction: **UVXY perpetual** | **Stablecoin supply: hourly**; total crypto cap from CoinGecko is 5-10 min old (moved live by Binance prices) |
| TLT/HYG/IEF on IEX during US hours (~0.13 s) | Stablecoin share between CoinGecko polls: moved by a 5-coin basket | Headlines: depends on the publisher (FinancialJuice ~minutes; Finnhub 15-45 min) |
| Alpaca news stream | | Open interest: polled each minute; ETF flows: not available for free (see 4.3) |

More caveats:
- **The US stocks view** (section 3.10): its **confirmed** figures (SIP, every venue) are 16-21 minutes late
  (the free plan's embargo); the regular session's newest minutes are a **LIVE est.** from IEX, 4-6% of these
  stocks' trading (a minute old, scaled by each stock's own IEX share and today's, shaded, replaced when SIP
  arrives; its error is in the status line); net buying pressure is always an estimate (bulk-volume
  classification: every trade has a buyer and a seller). Its pre- and post-market are indicative only, and the
  night's colours are a weak guess.
- **IEX is one exchange.** Its prices are real-time, but its volume is a sample.
- **Outside US hours** the HYG/IEF credit component drops out of the risk meter.
- **After a restart, the dollar needs a first tick from all six FX pairs.** Usually that takes
  seconds. In the rollover lull just after 17:00 New York it took up to 11 minutes (24 Nov). Until
  then it shows ICE's last value, and from 15 s after the start's download it is computed from
  Yahoo's quotes of the pairs that have not ticked (the last hour's; a leg that has ticked uses its
  own), marked stale, and the Finnhub source lists the silent pairs ("no tick
  yet from …"). (The legs had no price before their first tick, so the node showed ICE's last value,
  10 minutes late.)
- **σ adapts to the recent regime.** After a volatile month the same % move earns a smaller σ.
- **Edges are inference.** Several assets falling while one rises will draw edges from all of
  them. The correlation weighting keeps co-moving pairs out, but it cannot prove causation.
- **Fed dates** come from the Fed's own page. An unscheduled meeting appears only once the Fed
  publishes it.
- **The notable-stock screen is a screen.** For stocks the map does not read yet, it uses hourly
  index bars, which cannot place where in an hour the variance came. On synthetic days with an
  opening burst, the node's σ ran 0.90 to 1.09 times the screen's by time of day (medians; single
  days 0.74 to 1.21, worst just before the open: section 10). A stock is picked on those numbers and
  confirmed on the map's own as soon as its history is in, before it is shown (1M: on its year); one
  the node's numbers do not confirm is dropped then (it showed until the next screen, 5 minutes). Its
  volume is the 24/7 perpetual's, not the stock exchange's, and the screen ranks candidates on the
  last whole clock hour's 1H volume ratio (a rolling hour for all of them would take 5-minute bars,
  12 times the data, every scan), where a shown pick's is the node's rolling hour. In 1H a move can fade between two screens,
  and the slot then says so. The reason text always quotes the node's numbers. Outside US hours a
  stock's perpetual trades thinly, and its overnight moves are perpetual price discovery (the
  map's caveat says so). Only large caps with a Binance perpetual (78 of the 138 configured) can
  be picked.
- **The one-off cap sees days, not events.** An earnings reaction that straddles the 17:00 roll
  (results at 16:05, the move running on after 17:00) is split over two days, and neither half
  may be twice any other day. It then raises σ for 20 trading days, as a volatile stretch would.
- **Trading-day σ assumes the default calendars.** An asset added with `enabled = true` gets one
  from its `hours` (US hours → NYSE days, FX hours → weekdays, otherwise every day); set
  `calendar` yourself if that is wrong for it.

### Known limitations

Every edge case the reviews found is fixed (the nineteenth round's note, section 10). What is left
cannot be done from inside the app, each for the reason given:

- **No independent time while offline.** Every clock sync checks NTP against Binance's HTTPS time
  (section 4.2). Offline, or with both NTP and that HTTPS host intercepted, there is nothing to check
  against: NTP is followed, as any clock would, until a sync reaches the HTTPS time (every 30 minutes
  and after a wake).
- **Finnhub allows one stream per key.** A second copy of the app (or another program with the same
  key) is refused. That copy's FX legs then have no live feed: the dollar is filled from Yahoo's quotes
  of the pairs every 5 minutes (one request a pair), its newest minutes unknown meanwhile, and its node
  reads stale. Run one copy (other apps can read this one's API).
- **Without an Alpaca key (or with the keys refused) the ETFs have no live feed:** Alpaca's IEX data
  needs a (free) key, and no other free source streams them. Their history comes from Yahoo's chart at
  the start; after that their steps are carried (asked each minute, Yahoo's chart would be the
  churn the seventeenth round removed), and the bonds node follows the TMF perpetual (section 3.6).
- **A forced end** (the process killed, a crash, a power cut) cannot save anything at that moment: the
  journal written each minute bounds the loss to about the last minute (section 9).
- **Logoff and shutdown** were tested through Windows' Restart Manager, which sends a running program
  the session's end the way a logoff or a shutdown does, and by sending the app's windows those
  messages; not by logging the PC off, which would end the session running the test.

---

## 12. Project layout

```
moneyflow/
  cli.py          run / read / keys / check
  engine.py       builds series from the config, runs connectors, seeds history, builds snapshots
  series.py       ring buffers, instruments, DXY, stablecoin share, stitched series
  stats.py        windows, σ estimators, volume, correlation, sparklines
  flow.py         edges, risk composite
  narrative.py    "what the flow says" rules
  fed.py          FOMC calendar parser and countdown
  news.py         RSS/Atom parsing, headline book
  server.py       REST, WebSocket, SSE, webhooks, dashboard
  clock.py        NTP-corrected clock, New York day roll, NYSE/FX/VIX calendars
  keys.py         .env loading (whitelist) and redaction
  history.py      on-disk grid cache
  latency.py      the `check` command
  client.py       a small Python client
  connectors/     binance, alpaca, finnhub, coinbase, hyperliquid, pollers (Cboe, CoinGecko,
                  DefiLlama, FRED, Fed, Forex Factory, Farside, RSS, Yahoo)
  static/         the dashboard (index.html, app.js, style.css)
  schema/         snapshot.schema.json
  default.toml    every option, documented
tests/            pytest suite + data/ (FOMC page excerpt; recorded frames stay local)
tools/            record.py, check_latency.py, measure_resources.py
examples/         client.py, webhook_receiver.py
start.ps1 / start.bat
```

US stocks view: `moneyflow/usmarket/` (its own package: `bvc.py` buckets and buying pressure, `tree.py`
the classification tree, `book.py` a trade date's buckets, `reads.py` and `tables.py` a window's figures
and their baselines, `sessions.py` its windows on the shared calendar, `taxonomy.py`, `universe.py`,
`store.py` its files, `budget.py`, `sources/` its own Alpaca client and the reference data, `service.py`,
`connector.py`, `host.py`, `api.py`, `probe.py`, `tape.py` the net against signed trades; then `daily.py` a year
of daily bars, `rotation.py` the arrows, `labels.py` Finnhub's labels and caps, `etf.py` the sector funds,
`signed.py` their net from their own trades, `tap.py` their trades from the map's stream, `sec.py` the SEC option,
`standalone.py` the view on its own), `moneyflow/schema/us.schema.json`, `moneyflow/static/us.js` and `us.css`
(loaded on the tab's first visit), `moneyflow/static/us.html` (the standalone page), `examples/us_client.py`,
`tools/us_validate_flow.py`.

## 13. License

[MIT](LICENSE). The license covers the code and documents in this repository. Market data is not
included: what the program downloads stays under each provider's terms (section 4).
