from __future__ import annotations

import argparse
from collections.abc import Sequence
from pathlib import Path

import uvicorn

from dst_say_pal.config import load_config

from .app import create_app


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="dst-say-pal-api", description="dst-say-pal FastAPI control server")
    sub = parser.add_subparsers(dest="command", required=True)
    serve = sub.add_parser("serve")
    serve.add_argument("-c", "--config", type=Path)
    serve.add_argument("--host")
    serve.add_argument("--port", type=int)
    serve.add_argument("--install-dir", type=Path)
    serve.add_argument("--klei-dir", type=Path)
    serve.add_argument("--cluster")
    serve.add_argument("--shard")
    serve.add_argument("--no-console-flag", action="store_true")
    auto_start = serve.add_mutually_exclusive_group()
    auto_start.add_argument("--auto-start-server", dest="auto_start_server", action="store_true", default=None)
    auto_start.add_argument("--no-auto-start-server", dest="auto_start_server", action="store_false")
    args = parser.parse_args(argv)

    if args.command == "serve":
        overrides = {
            "host": args.host,
            "port": args.port,
            "install_dir": args.install_dir,
            "klei_dir": args.klei_dir,
            "cluster": args.cluster,
            "shard": args.shard,
            "use_console_flag": False if args.no_console_flag else None,
            "auto_start_server": args.auto_start_server,
        }
        config = load_config(args.config, overrides)
        app = create_app(config, config_path=args.config, overrides=overrides)
        uvicorn.run(app, host=config.host, port=config.port, log_level="info")
        return 0

    parser.error(f"unknown command: {args.command}")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
