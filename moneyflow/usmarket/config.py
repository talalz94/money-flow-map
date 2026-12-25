"""`[us_market]`: the US view's settings, their defaults and their checks (config.validate calls check())."""
from __future__ import annotations

DEFAULTS: dict = {
    "enabled": False,                   # the kill switch: nothing of the module runs while false
    "activate": "on_use",               # on_use (first use of the tab or the API, then on for the run) | always | off
    "universe_size": 1500,              # the top N stocks by dollars traded (300..3000), plus always_include
    "always_include": ["sp500"],
    "alpaca_max_per_min": 40,           # the module's own cap on Alpaca requests (5..100); the key allows 200
    "history_sessions": 22,             # regular sessions of 5-minute history (22..60): 22 hold any 1M window
    "history_ext_hours": True,
    "classification": ["overrides", "gics_wikipedia", "peers", "finnhub_label"],
    "contact": "",                      # an optional contact for the Wikimedia/SEC User-Agents (local config only)
    "sec_user_agent": "",               # SEC is asked only when this is set
    "night": "auto",                    # auto (the night session, once this plan's data has shown its prints) | off
    "api_default_lane": "confirmed",    # other apps get confirmed (SIP) data unless they ask for the live estimate
    "edges_basis": "relative",          # rotation arrows: relative (to the market) | absolute | flow
    "fund_stream": True,                # the sector funds' trades from the map's own stream (its free channels: tap.py)
    "fund_trades": True,                # their net from their own SIP trades, 16-21 minutes late (signed.py)
}
CLASSIFIERS = {"overrides", "gics_wikipedia", "peers", "finnhub_label", "sec_sic", "ssga"}


def settings(cfg: dict) -> dict:
    """The defaults with the config's `[us_market]` over them."""
    u = cfg.get("us_market")
    return {**DEFAULTS, **(u if isinstance(u, dict) else {})}


def check(cfg: dict) -> str | None:
    """The first problem with `[us_market]`, or None (a wrong type is said, never a crash at start or a view turned
    on by a string: config.validate calls this on every start, the view on or off)."""
    u = cfg.get("us_market")
    if u is not None and not isinstance(u, dict):
        return "us_market must be a table: [us_market] with enabled = true under it"
    s = settings(cfg)
    for k in ("enabled", "history_ext_hours", "fund_stream", "fund_trades"):
        if not isinstance(s[k], bool):
            return f"us_market.{k} must be true or false (not in quotes)"
    for k in ("contact", "sec_user_agent"):
        if not isinstance(s[k], str):
            return f"us_market.{k} must be text in quotes"
    for k in ("classification", "always_include"):
        if not (isinstance(s[k], list) and all(isinstance(x, str) for x in s[k])):
            return f"us_market.{k} must be a list of names in quotes"
    rules = [
        (s["activate"] in ("on_use", "always", "off"), "activate must be on_use, always or off"),
        (isinstance(s["universe_size"], int) and 300 <= s["universe_size"] <= 3000, "universe_size must be 300..3000"),
        (isinstance(s["alpaca_max_per_min"], (int, float)) and 5 <= s["alpaca_max_per_min"] <= 100,
         "alpaca_max_per_min must be 5..100 (the key allows 200 a minute, shared with the map)"),
        (isinstance(s["history_sessions"], int) and not isinstance(s["history_sessions"], bool)
         and 22 <= s["history_sessions"] <= 60, "history_sessions must be 22..60 (a 1M window holds up to 22 sessions)"),
        (s["night"] in ("auto", "off"), "night must be auto or off"),
        (s["api_default_lane"] in ("confirmed", "live"), "api_default_lane must be confirmed or live"),
        (s["edges_basis"] in ("relative", "absolute", "flow"), "edges_basis must be relative, absolute or flow"),
        (isinstance(s["classification"], list) and set(s["classification"]) <= CLASSIFIERS,
         f"classification must list some of {sorted(CLASSIFIERS)}"),
        (isinstance(s["always_include"], list) and set(s["always_include"]) <= {"sp500"}, "always_include: sp500"),
    ]
    return next((f"us_market.{msg}" for ok, msg in rules if not ok), None)
