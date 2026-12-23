"""python -m moneyflow.usmarket probe|tape|serve [--config FILE]: the US view's tools.

  probe   check once what the Alpaca keys' plan gives the view (read-only, REST only; capabilities.json)
  tape    its net buying pressure against the trades themselves, on a sample (read-only, REST only; tape.jsonl)
  serve   the view on its own, in its own process (--port 8766): an option, never started by the map"""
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
    tp = sub.add_parser("tape", help="the view's net buying pressure against signed trades, on a sample of its history")
    tp.add_argument("--config", action="append", dest="config_sub", help="(as --config, after the command)")
    tp.add_argument("--stocks", type=int, default=24, help="how many sessions of single stocks to add (default 24, "
                    "about 20 minutes; 0: the comparison over those already in)")
    sv = sub.add_parser("serve", help="the US view on its own: its own process, port and page (/us.html)")
    sv.add_argument("--config", action="append", dest="config_sub", help="(as --config, after the command)")
    sv.add_argument("--host", default="127.0.0.1", help="the address to listen on (default 127.0.0.1)")
    sv.add_argument("--port", type=int, default=8766, help="the port (default 8766; the map's is 8765)")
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
        print(f"{args.cmd} needs the Alpaca keys (ALPACA_KEY_ID and ALPACA_SECRET in the configured .env files)",
              file=sys.stderr)
        return 2
    if args.cmd == "serve":
        from . import config as uscfg, standalone
        if uscfg.settings(cfg).get("activate") == "off":
            print("us_market.activate = off: nothing to serve", file=sys.stderr)
            return 2
        # beyond this PC only with a token, as the map's server (its config refuses one without the other): the
        # guard's Host check alone let any device on the LAN in with 'Host: localhost'
        scfg = dict(cfg.get("server") or {})
        if args.host not in ("127.0.0.1", "localhost", "::1") and not str(scfg.get("token") or "").strip():
            print(f"serving on {args.host} (beyond this PC) needs [server] token in your config: the same rule as the "
                  "map's server", file=sys.stderr)
            return 2
        cfg = {**cfg, "server": {**scfg, "host": args.host}}
        try:
            asyncio.run(standalone.serve(cfg, keys, cfgmod.data_dir(cfg), args.host, args.port))
        except KeyboardInterrupt:
            print("stopped")
        except OSError as e:
            print(f"could not serve on {args.host}:{args.port}: {e}", file=sys.stderr)
            return 1
        return 0
    out = cfgmod.data_dir(cfg) / "cache" / "us"
    if args.cmd == "tape":
        import aiohttp
        from . import tape
        from .sources.alpaca import AlpacaError
        print("US view against the tape: a sample of trades and quotes (read-only; no key is printed)")
        try:
            asyncio.run(tape.run(keys, out, max(0, args.stocks)))
        except KeyboardInterrupt:
            print("stopped: the ones so far are kept")
        except (AlpacaError, aiohttp.ClientError, OSError, asyncio.TimeoutError) as e:
            print(f"stopped: {str(e) or type(e).__name__} (the ones so far are kept)", file=sys.stderr)
            return 1
        return 0
    print("US view probe: the Alpaca plan's REST data (read-only; no key is printed)")
    asyncio.run(probe.run(cfg, keys, out_dir=out))
    print(f"saved {out / 'capabilities.json'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
