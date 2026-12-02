"""python -m moneyflow.usmarket probe [--config FILE]: the US view's tools (Phase 0: the probe)."""
from __future__ import annotations

import argparse
import asyncio
import sys
from pathlib import Path


def main(argv=None) -> int:
    from .. import clock, config as cfgmod
    from ..cli import load_keys
    from . import probe
    p = argparse.ArgumentParser(prog="python -m moneyflow.usmarket", description="The US stock-market view's tools.")
    p.add_argument("--config", action="append", help="extra TOML file(s) merged over the defaults")
    sub = p.add_subparsers(dest="cmd", required=True)
    pr = sub.add_parser("probe", help="check once what the Alpaca keys' plan gives the US view (read-only, REST only)")
    pr.add_argument("--config", action="append", dest="config_sub", help="(as --config, after the command)")
    args = p.parse_args(argv)
    args.config = (args.config or []) + (getattr(args, "config_sub", None) or [])
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(errors="replace")
        except (AttributeError, ValueError):
            pass
    try:
        paths = None
        if args.config:
            paths = [cfgmod.PROJECT_DIR / n for n in cfgmod.USER_FILES] + [Path(c) for c in args.config]
        cfg = cfgmod.load(paths)
    except cfgmod.ConfigError as e:
        print(f"config error: {e}", file=sys.stderr)
        return 2
    clock.set_us_23x5_first_trade_date(cfgmod.us_23x5_first_trade_date(cfg))
    keys = load_keys(cfg)
    if not keys.has("ALPACA_KEY_ID", "ALPACA_SECRET"):
        print("the probe needs the Alpaca keys (ALPACA_KEY_ID and ALPACA_SECRET in the configured .env files)",
              file=sys.stderr)
        return 2
    out = cfgmod.data_dir(cfg) / "cache" / "us"
    print("US view probe: the Alpaca plan's REST data (read-only; no key is printed)")
    asyncio.run(probe.run(cfg, keys, out_dir=out))
    print(f"saved {out / 'capabilities.json'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
