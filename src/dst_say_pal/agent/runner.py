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
    DEFAULT_API_BASE_URL,
    DEFAULT_COOLDOWN_SECONDS,
    DEFAULT_OBSERVATION_INTERVAL_SECONDS,
    DEFAULT_SUSTAINED_UNHEALTHY_SECONDS,
    AgentHostConfig,
    parse_action_allowlist,
    parse_player_roles,
)
from dst_say_pal.agent.context import ContextWindow
from dst_say_pal.agent.decision import FakeDecisionProvider, ModelDecisionProvider
from dst_say_pal.agent.events import CandidateEvent, ChatTriggeredEvent
from dst_say_pal.agent.executor import ControlClientActionExecutor, FakeMCPActionExecutor, MCPActionExecutor
from dst_say_pal.agent.host import AgentHost, run_agent_pipeline
from dst_say_pal.agent.observation import ObservationTrigger, StatusObservationProvider, SustainedConditionDetector
from dst_say_pal.agent.policy import DEFAULT_ACTION_ALLOWLIST, AgentPolicy
from dst_say_pal.agent.plugin_llm import LLMDecisionPlugin
from dst_say_pal.agent.plugin_rules import ChatCommandRule, ChatCommandRulePlugin
from dst_say_pal.agent.state import InMemoryAgentState, JsonFileAgentState
from dst_say_pal.agent.triggers import ChatEventSource, ChatTrigger
from dst_say_pal.control_client import ControlClient


LOGGER_NAME = "dst_say_pal.agent"
LOG_FORMAT = "%(asctime)s [%(levelname)s] %(name)s: %(message)s"


def configure_logging() -> logging.Logger:
    logging.basicConfig(level=logging.INFO, format=LOG_FORMAT, stream=sys.stderr)
    return logging.getLogger(LOGGER_NAME)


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
    parser.add_argument("--mode", choices=["run", "diagnostic"], default="run")
    parser.add_argument("--api-base-url", default=DEFAULT_API_BASE_URL)
    parser.add_argument("--enable-chat-trigger", dest="enable_chat_trigger", action="store_true", default=True)
    parser.add_argument("--disable-chat-trigger", dest="enable_chat_trigger", action="store_false")
    parser.add_argument(
        "--enable-periodic-observation",
        dest="enable_periodic_observation",
        action="store_true",
        default=False,
    )
    parser.add_argument("--disable-periodic-observation", dest="enable_periodic_observation", action="store_false")
    parser.add_argument(
        "--observation-interval-seconds",
        type=float,
        default=DEFAULT_OBSERVATION_INTERVAL_SECONDS,
    )
    parser.add_argument(
        "--sustained-unhealthy-seconds",
        type=float,
        default=DEFAULT_SUSTAINED_UNHEALTHY_SECONDS,
    )
    parser.add_argument("--cooldown-seconds", type=float, default=DEFAULT_COOLDOWN_SECONDS)
    parser.add_argument("--dry-run", dest="dry_run", action="store_true", default=True)
    parser.add_argument("--execute", dest="dry_run", action="store_false", help="Disable dry-run execution guards.")
    parser.add_argument("--disable-mutating-actions", dest="mutating_actions_disabled", action="store_true", default=False)
    parser.add_argument("--allow-mutating-actions", dest="mutating_actions_disabled", action="store_false")
    parser.add_argument("--state-path", type=Path, default=None)
    parser.add_argument(
        "--action-allowlist",
        default=",".join(sorted(DEFAULT_ACTION_ALLOWLIST)),
        help="Comma-separated action names allowed after model decisions.",
    )
    parser.add_argument("--ignored-players", default="", help="Comma-separated players ignored before model calls.")
    parser.add_argument("--ignored-messages", default="", help="Comma-separated message substrings ignored before model calls.")
    parser.add_argument("--ignored-categories", default="", help="Comma-separated event categories ignored before model calls.")
    parser.add_argument(
        "--sensitive-action-policy",
        default="",
        help="Comma-separated sensitive actions explicitly eligible for authorized execution.",
    )
    parser.add_argument("--authorized-players", default="", help="Comma-separated players authorized for sensitive actions.")
    parser.add_argument("--player-roles", default="", help="Comma-separated player=role1|role2 entries for authorization.")
    parser.add_argument("--authorized-roles", default="", help="Comma-separated roles authorized for sensitive actions.")
    parser.add_argument("--max-actions-per-window", type=int, default=None)
    parser.add_argument("--action-frequency-window-seconds", type=float, default=60.0)
    parser.add_argument("--enable-event-bus", dest="enable_event_bus", action="store_true", default=False)
    parser.add_argument("--disable-event-bus", dest="enable_event_bus", action="store_false")
    parser.add_argument("--enable-chat-source", dest="enable_chat_source", action="store_true", default=True)
    parser.add_argument("--disable-chat-source", dest="enable_chat_source", action="store_false")
    parser.add_argument("--enable-server-log-source", dest="enable_server_log_source", action="store_true", default=False)
    parser.add_argument("--disable-server-log-source", dest="enable_server_log_source", action="store_false")
    parser.add_argument("--event-queue-size", type=int, default=100)
    parser.add_argument("--event-overflow-policy", choices=["reject", "drop_oldest", "drop_newest"], default="reject")
    parser.add_argument("--plugin-timeout-seconds", type=float, default=5.0)
    parser.add_argument("--drain-event-bus-on-shutdown", dest="drain_event_bus_on_shutdown", action="store_true", default=True)
    parser.add_argument("--cancel-event-bus-on-shutdown", dest="drain_event_bus_on_shutdown", action="store_false")
    parser.add_argument("--enable-rule-plugins", dest="enable_rule_plugins", action="store_true", default=True)
    parser.add_argument("--disable-rule-plugins", dest="enable_rule_plugins", action="store_false")
    parser.add_argument("--enable-llm-plugin", dest="enable_llm_plugin", action="store_true", default=False)
    parser.add_argument("--disable-llm-plugin", dest="enable_llm_plugin", action="store_false")
    parser.add_argument("--player", default="local-player")
    parser.add_argument("--message", default="hello from dst-say-pal-agent stub")
    parser.add_argument("--action", default="dst_announce", choices=["none", "dst_status", "dst_announce"])
    parser.add_argument("--announce-message", default="Agent dry-run announcement")
    parser.add_argument("--fail-executor", action="store_true", help="Make the stub executor return a structured failure.")
    return parser.parse_args(list(argv) if argv is not None else None)


def main(argv: Iterable[str] | None = None, *, out: TextIO | None = None) -> int:
    logger = configure_logging()
    args = parse_args(argv)
    output = out or sys.stdout
    config = _config_from_args(args)

    if args.mode == "run":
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

    logger.info("starting dst-say-pal Agent Host in diagnostic mode")
    result = run_diagnostic(args, config)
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
    if config.enable_event_bus:
        bus = AgentEventBus(
            plugins=build_default_plugins(config),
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
        event_sources = []
        if config.enable_chat_source:
            event_sources.append(ChatEventSource(api_base_url=config.api_base_url, bus=bus, state=state))
        return AgentHost(
            config=config,
            decision_provider=FakeDecisionProvider(),
            executor=executor,
            policy=policy,
            state=state,
            context_window=context_window,
            event_bus=bus,
            event_sources=tuple(event_sources),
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
    )
    return host


def build_default_plugins(config: AgentHostConfig) -> tuple[object, ...]:
    plugins: list[object] = []
    if config.enable_rule_plugins:
        plugins.append(ChatCommandRulePlugin([ChatCommandRule(command="status", action_name="dst_status")]))
    if config.enable_llm_plugin:
        plugins.append(
            LLMDecisionPlugin(
                provider=FakeDecisionProvider(),
                allowed_actions=config.action_allowlist,
            )
        )
    return tuple(plugins)


def _state_from_config(config: AgentHostConfig) -> InMemoryAgentState:
    if config.state_path is None:
        return InMemoryAgentState()
    return JsonFileAgentState.load(config.state_path)


def _config_from_args(args: argparse.Namespace) -> AgentHostConfig:
    return AgentHostConfig(
        api_base_url=args.api_base_url,
        enable_chat_trigger=args.enable_chat_trigger,
        enable_periodic_observation=args.enable_periodic_observation,
        observation_interval_seconds=args.observation_interval_seconds,
        sustained_unhealthy_seconds=args.sustained_unhealthy_seconds,
        cooldown_seconds=args.cooldown_seconds,
        dry_run=args.dry_run,
        mutating_actions_disabled=args.mutating_actions_disabled,
        state_path=args.state_path,
        action_allowlist=parse_action_allowlist(args.action_allowlist),
        ignored_players=parse_action_allowlist(args.ignored_players),
        ignored_messages=parse_action_allowlist(args.ignored_messages),
        ignored_categories=parse_action_allowlist(args.ignored_categories),
        sensitive_action_policy=parse_action_allowlist(args.sensitive_action_policy),
        authorized_players=parse_action_allowlist(args.authorized_players),
        player_roles=parse_player_roles(args.player_roles),
        authorized_roles=parse_action_allowlist(args.authorized_roles),
        max_actions_per_window=args.max_actions_per_window,
        action_frequency_window_seconds=args.action_frequency_window_seconds,
        enable_event_bus=args.enable_event_bus,
        enable_chat_source=args.enable_chat_source,
        enable_server_log_source=args.enable_server_log_source,
        event_queue_size=args.event_queue_size,
        event_overflow_policy=args.event_overflow_policy,
        plugin_timeout_seconds=args.plugin_timeout_seconds,
        drain_event_bus_on_shutdown=args.drain_event_bus_on_shutdown,
        enable_rule_plugins=args.enable_rule_plugins,
        enable_llm_plugin=args.enable_llm_plugin,
    )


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
