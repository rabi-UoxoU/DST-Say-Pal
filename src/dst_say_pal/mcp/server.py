from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
import logging
import os
import sys

from mcp.server.fastmcp import FastMCP

from dst_say_pal.control_client import DEFAULT_BASE_URL, DEFAULT_TIMEOUT, ControlClient
from dst_say_pal.mcp.results import LOGGER_NAME
from dst_say_pal.mcp.tools import ClientFactory, register_tools


DST_SAY_PAL_MCP_BASE_URL_ENV = "DST_SAY_PAL_MCP_BASE_URL"
DST_SAY_PAL_MCP_TIMEOUT_ENV = "DST_SAY_PAL_MCP_TIMEOUT"
SERVER_NAME = "dst-say-pal"
LOG_FORMAT = "%(levelname)s:%(name)s:%(message)s"


@dataclass(frozen=True)
class MCPServerConfig:
    base_url: str = DEFAULT_BASE_URL
    request_timeout: float = DEFAULT_TIMEOUT


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="dst-say-pal-mcp",
        description="Run the dst-say-pal MCP stdio adapter.",
    )
    parser.add_argument(
        "--base-url",
        dest="base_url",
        help="Base URL for the dst-say-pal HTTP API.",
    )
    parser.add_argument(
        "--timeout",
        dest="request_timeout",
        type=float,
        help="HTTP request timeout in seconds.",
    )
    return parser.parse_args(argv)


def _load_timeout(value: str | None, default: float) -> float:
    if value is None:
        return default
    try:
        return float(value)
    except ValueError as exc:
        raise ValueError(f"{DST_SAY_PAL_MCP_TIMEOUT_ENV} must be a float, got {value!r}") from exc


def load_config_from_env(
    environ: Mapping[str, str] = os.environ,
) -> MCPServerConfig:
    default_config = MCPServerConfig()
    return MCPServerConfig(
        base_url=environ.get(DST_SAY_PAL_MCP_BASE_URL_ENV, default_config.base_url),
        request_timeout=_load_timeout(
            environ.get(DST_SAY_PAL_MCP_TIMEOUT_ENV),
            default_config.request_timeout,
        ),
    )


def load_config(
    argv: Sequence[str] | None = None,
    environ: Mapping[str, str] = os.environ,
) -> MCPServerConfig:
    args = parse_args(argv)
    env_config = load_config_from_env(environ)
    return MCPServerConfig(
        base_url=args.base_url or env_config.base_url,
        request_timeout=args.request_timeout if args.request_timeout is not None else env_config.request_timeout,
    )


def configure_logging(level: int | str = logging.INFO) -> logging.Logger:
    logger = logging.getLogger(LOGGER_NAME)
    logger.handlers.clear()

    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(logging.Formatter(LOG_FORMAT))
    logger.addHandler(handler)

    logger.setLevel(level)
    logger.propagate = False
    return logger


def _default_client_factory(config: MCPServerConfig) -> ControlClient:
    return ControlClient(base_url=config.base_url, timeout=config.request_timeout)


def create_server(
    config: MCPServerConfig | None = None,
    client_factory: ClientFactory | None = None,
) -> FastMCP:
    server_config = config or MCPServerConfig()
    resolved_client_factory = client_factory or (lambda: _default_client_factory(server_config))
    server = FastMCP(SERVER_NAME)
    return register_tools(server, resolved_client_factory)


def main(
    argv: Sequence[str] | None = None,
    config: MCPServerConfig | None = None,
) -> int:
    server_config = config or load_config(argv)
    logger = configure_logging()
    logger.info("starting %s MCP stdio adapter", SERVER_NAME)

    server = create_server(server_config)
    server.run("stdio")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
