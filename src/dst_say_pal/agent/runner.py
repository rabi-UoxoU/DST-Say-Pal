from __future__ import annotations

import argparse
import asyncio
import logging
import sys
from collections.abc import Iterable
from pathlib import Path

from dst_say_pal.agent.bus import AgentEventBus, AgentEventBusConfig, EventOverflowPolicy
from dst_say_pal.agent.config import (
    AgentHostConfig,
    PluginConfig,
    load_agent_config,
)
from dst_say_pal.agent.context import ContextWindow
from dst_say_pal.agent.host import AgentHost
from dst_say_pal.agent.plugins_loader import load_plugins
from dst_say_pal.agent.plugins_runtime import PluginRuntime
from dst_say_pal.agent.state import InMemoryAgentState
from dst_say_pal.control_client import ControlClient


LOGGER_NAME = "dst_say_pal.agent"
LOG_FORMAT = "%(asctime)s [%(levelname)s] %(name)s: %(message)s"


def configure_logging(log_level: str | int = logging.INFO) -> logging.Logger:
    level = log_level
    if isinstance(log_level, str):
        level = logging.getLevelName(log_level.upper())
        if not isinstance(level, int):
            raise ValueError(f"unknown log level: {log_level}")
    logging.basicConfig(level=logging.WARNING, format=LOG_FORMAT, stream=sys.stderr)
    logging.getLogger().setLevel(logging.WARNING)
    logger = logging.getLogger(LOGGER_NAME)
    logger.setLevel(level)
    return logger


def parse_args(argv: Iterable[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the dst-say-pal Agent Host boundary.")
    parser.add_argument("--config", type=Path, default=None, help="Path to the agent JSON config file.")
    parser.add_argument("--log-level", default="INFO", help="Python logging level name, such as INFO or DEBUG.")
    return parser.parse_args(list(argv) if argv is not None else None)


def main(argv: Iterable[str] | None = None) -> int:
    args = parse_args(argv)
    logger = configure_logging(args.log_level)
    config = _config_from_args(args)

    logger.info("starting dst-say-pal Agent Host with message bus")
    try:
        asyncio.run(run_event_bus_until_cancelled(config))
    except KeyboardInterrupt:
        logger.info("dst-say-pal Agent Host stopped by interrupt")
    return 0


async def run_event_bus_until_cancelled(config: AgentHostConfig) -> None:
    host = build_long_running_host(config)
    await host.run_until_cancelled()


def build_long_running_host(config: AgentHostConfig) -> AgentHost:
    state = _state_from_config(config)
    context_window = ContextWindow()
    bus: AgentEventBus | None = None

    async def publish(event):
        if bus is None:
            raise RuntimeError("message bus is not initialized")
        return await bus.publish(event)

    runtime = PluginRuntime(
        publish=publish,
        logger=logging.getLogger("dst_say_pal.agent.plugins"),
        control_client_factory=lambda: ControlClient(config.api_base_url),
    )
    plugins = build_default_plugins(config, runtime)
    bus = AgentEventBus(
        plugins=plugins,
        state=state,
        config=AgentEventBusConfig(
            max_queue_size=config.message_bus.queue_size,
            overflow_policy=EventOverflowPolicy(config.message_bus.overflow_policy),
            plugin_timeout_seconds=config.message_bus.plugin_timeout_seconds,
            drain_on_shutdown=config.message_bus.drain_on_shutdown,
        ),
        context_window=context_window,
    )

    host = AgentHost(
        config=config,
        state=state,
        context_window=context_window,
        event_bus=bus,
        plugins=plugins,
    )
    return host


def build_default_plugins(config: AgentHostConfig, runtime: PluginRuntime) -> tuple[object, ...]:
    if config.plugins:
        return load_plugins(config.plugins, runtime)

    return load_plugins(
        (
            PluginConfig(
                type="chat_command_rules",
                settings={"command": "status", "action_name": "dst_status"},
            ),
        ),
        runtime,
    )


def _state_from_config(config: AgentHostConfig) -> InMemoryAgentState:
    return InMemoryAgentState()


def _config_from_args(args: argparse.Namespace) -> AgentHostConfig:
    if args.config is None:
        return AgentHostConfig()
    return load_agent_config(args.config)


if __name__ == "__main__":
    raise SystemExit(main())
