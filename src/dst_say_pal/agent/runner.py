from __future__ import annotations

import argparse
import asyncio
import json
import logging
import sys
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import TextIO

from dst_say_pal.agent.bus import AgentEventBus, AgentEventBusConfig, EventOverflowPolicy
from dst_say_pal.agent.config import (
    AgentHostConfig,
    PluginConfig,
    load_agent_config,
)
from dst_say_pal.agent.context import ContextWindow
from dst_say_pal.agent.decision import FakeDecisionProvider, ModelDecisionProvider
from dst_say_pal.agent.events import CandidateEvent, ChatTriggeredEvent
from dst_say_pal.agent.executor import ControlClientActionExecutor, FakeMCPActionExecutor, MCPActionExecutor
from dst_say_pal.agent.host import AgentHost, run_agent_pipeline
from dst_say_pal.agent.observation import ObservationTrigger, StatusObservationProvider, SustainedConditionDetector
from dst_say_pal.agent.policy import DEFAULT_ACTION_ALLOWLIST, AgentPolicy
from dst_say_pal.agent.plugin_loader import load_plugins
from dst_say_pal.agent.plugin_runtime import PluginRuntime
from dst_say_pal.agent.state import InMemoryAgentState, JsonFileAgentState
from dst_say_pal.agent.triggers import ChatTrigger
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


def run_once(
    event: CandidateEvent,
    *,
    decision_provider: ModelDecisionProvider,
    executor: MCPActionExecutor,
    policy: AgentPolicy,
    state: InMemoryAgentState,
    context: Mapping[str, object] | None = None,
) -> dict[str, object]:
    return run_agent_pipeline(
        event,
        decision_provider=decision_provider,
        executor=executor,
        policy=policy,
        state=state,
        context=context,
    )


def parse_args(argv: Iterable[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the dst-say-pal Agent Host boundary.")
    parser.add_argument("--config", type=Path, default=None, help="Path to the agent JSON config file.")
    parser.add_argument("--log-level", default="INFO", help="Python logging level name, such as INFO or DEBUG.")
    return parser.parse_args(list(argv) if argv is not None else None)


def main(argv: Iterable[str] | None = None, *, out: TextIO | None = None) -> int:
    args = parse_args(argv)
    logger = configure_logging(args.log_level)
    output = out or sys.stdout
    config = _config_from_args(args)

    logger.info("starting dst-say-pal Agent Host in long-running mode")
    if config.enable_event_bus:
        try:
            asyncio.run(run_event_bus_until_cancelled(config))
        except KeyboardInterrupt:
            logger.info("dst-say-pal Agent Host stopped by interrupt")
        return 0
    result = run_long_running_placeholder(config)
    print(json.dumps(result, ensure_ascii=False, sort_keys=True), file=output)
    return 0


def run_diagnostic(args: argparse.Namespace, config: AgentHostConfig) -> dict[str, object]:
    event = ChatTriggeredEvent.create(player=args.player, message=args.message)
    provider = FakeDecisionProvider([_stub_decision(args.action, args.announce_message)])
    executor = FakeMCPActionExecutor(failures=("dst_announce",) if args.fail_executor else ())
    policy = AgentPolicy(config.to_policy_config())
    state = _state_from_config(config)

    return run_once(
        event,
        decision_provider=provider,
        executor=executor,
        policy=policy,
        state=state,
        context={"mode": "diagnostic"},
    )


def run_long_running_placeholder(config: AgentHostConfig) -> dict[str, object]:
    host = build_long_running_host(config)
    return host.status()


async def run_event_bus_until_cancelled(config: AgentHostConfig) -> None:
    host = build_long_running_host(config)
    await host.run_until_cancelled()


def build_long_running_host(config: AgentHostConfig) -> AgentHost:
    state = _state_from_config(config)
    policy = AgentPolicy(config.to_policy_config())
    executor = ControlClientActionExecutor(lambda: ControlClient(config.api_base_url))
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
            max_queue_size=config.event_queue_size,
            overflow_policy=EventOverflowPolicy(config.event_overflow_policy),
            plugin_timeout_seconds=config.plugin_timeout_seconds,
            drain_on_shutdown=config.drain_event_bus_on_shutdown,
        ),
        context_window=context_window,
        policy=policy,
        executor=executor,
    )

    triggers = []
    if config.enable_chat_trigger:
        triggers.append(ChatTrigger(api_base_url=config.api_base_url, state=state))
    if config.enable_periodic_observation:
        triggers.append(
            ObservationTrigger(
                providers=(StatusObservationProvider(ControlClient(config.api_base_url)),),
                state=state,
                interval_seconds=config.observation_interval_seconds,
                detector=SustainedConditionDetector(
                    sustained_seconds=config.sustained_unhealthy_seconds,
                    cooldown_seconds=config.cooldown_seconds,
                ),
            )
        )
    host = AgentHost(
        config=config,
        decision_provider=FakeDecisionProvider(),
        executor=executor,
        policy=policy,
        state=state,
        context_window=context_window,
        triggers=tuple(triggers),
        event_bus=bus,
        plugins=plugins,
    )
    return host


def build_default_plugins(config: AgentHostConfig, runtime: PluginRuntime) -> tuple[object, ...]:
    if config.plugins:
        return load_plugins(config.plugins, runtime)

    plugin_configs: list[PluginConfig] = []
    if config.enable_rule_plugins:
        plugin_configs.append(
            PluginConfig(
                type="chat_command_rules",
                settings={"command": "status", "action_name": "dst_status"},
            )
        )
    if config.enable_llm_plugin:
        plugin_configs.append(
            PluginConfig(
                type="llm_decision",
                settings={"allowed_actions": sorted(config.action_allowlist)},
            )
        )
    return load_plugins(plugin_configs, runtime)


def _state_from_config(config: AgentHostConfig) -> InMemoryAgentState:
    if config.state_path is None:
        return InMemoryAgentState()
    return JsonFileAgentState.load(config.state_path)


def _config_from_args(args: argparse.Namespace) -> AgentHostConfig:
    if args.config is None:
        return AgentHostConfig()
    return load_agent_config(args.config)


def _stub_decision(action_name: str, announce_message: str) -> dict[str, object]:
    if action_name == "none":
        return {"action": None, "rationale": "stub no-op"}
    if action_name == "dst_status":
        return {"action": {"name": "dst_status", "arguments": {}}, "rationale": "stub status check"}
    return {
        "action": {"name": "dst_announce", "arguments": {"message": announce_message}},
        "rationale": "stub announcement",
    }


if __name__ == "__main__":
    raise SystemExit(main())
