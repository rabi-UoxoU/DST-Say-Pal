from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any

from dst_say_pal.agent.config import PluginConfig
from dst_say_pal.agent.plugin_chat_llm import create_chat_llm_plugin
from dst_say_pal.agent.plugin_regex_rules import ChatCommandRule, ChatCommandRulePlugin
from dst_say_pal.agent.plugins_runtime import PluginRuntime
from dst_say_pal.agent.plugins_core import AgentPlugin, AgentPluginBase, PluginStatus
from dst_say_pal.agent.plugin_server_chat_log_source import ServerChatLogSourcePlugin
from dst_say_pal.agent.plugin_server_log_source import ServerLogSourcePlugin
from dst_say_pal.agent.plugin_server_update_check import ServerUpdateCheckConfig, ServerUpdateCheckPlugin


PluginFactory = Callable[[PluginConfig, PluginRuntime], AgentPlugin]


class PlaceholderPlugin(AgentPluginBase):
    def status(self) -> PluginStatus:
        return PluginStatus(state="idle", details={"placeholder": True})


def create_chat_command_rules_plugin(config: PluginConfig, runtime: PluginRuntime) -> AgentPlugin:
    settings = config.settings
    raw_rules = settings.get("rules")
    if raw_rules is None:
        rules = (
            ChatCommandRule(
                command=str(settings.get("command", "status")),
                action_name=str(settings.get("action_name", "dst_status")),
                arguments=_settings_mapping(settings.get("arguments", {}), "arguments"),
                rationale=_optional_string(settings.get("rationale"), "rationale"),
            ),
        )
    else:
        if not isinstance(raw_rules, list):
            raise ValueError("rules must be an array")
        rules = tuple(_parse_chat_command_rule(raw_rule, index) for index, raw_rule in enumerate(raw_rules))
    case_sensitive = settings.get("case_sensitive", False)
    if not isinstance(case_sensitive, bool):
        raise ValueError("case_sensitive must be a boolean")
    return ChatCommandRulePlugin(rules, runtime=runtime, case_sensitive=case_sensitive)


def create_server_chat_log_source_plugin(config: PluginConfig, runtime: PluginRuntime) -> AgentPlugin:
    settings = config.settings
    api_base_url = settings.get("api_base_url")
    if api_base_url is None:
        api_base_url = runtime.control_client_factory().base_url
    if not isinstance(api_base_url, str) or not api_base_url.strip():
        raise ValueError("api_base_url must be a non-empty string")
    return ServerChatLogSourcePlugin(
        runtime=runtime,
        api_base_url=api_base_url,
        initial_backoff_seconds=_positive_float(
            settings.get("initial_backoff_seconds", 1.0),
            "initial_backoff_seconds",
        ),
        max_backoff_seconds=_positive_float(
            settings.get("max_backoff_seconds", 30.0),
            "max_backoff_seconds",
        ),
    )


def create_server_log_source_plugin(config: PluginConfig, runtime: PluginRuntime) -> AgentPlugin:
    settings = config.settings
    return ServerLogSourcePlugin(
        runtime=runtime,
        poll_interval_seconds=_positive_float(
            settings.get("poll_interval_seconds", 1.0),
            "poll_interval_seconds",
        ),
        max_excerpt_length=_non_negative_int(
            settings.get("max_excerpt_length", 500),
            "max_excerpt_length",
        ),
    )


def create_server_update_check_plugin(config: PluginConfig, runtime: PluginRuntime) -> AgentPlugin:
    plugin = ServerUpdateCheckPlugin(
        config=ServerUpdateCheckConfig.from_settings(
            name="server-update-check",
            settings=config.settings,
        ),
        runtime=runtime,
    )
    return plugin


def create_placeholder_plugin(config: PluginConfig, runtime: PluginRuntime) -> AgentPlugin:
    return PlaceholderPlugin(plugin_type=config.type, name=config.type)


def _parse_chat_command_rule(raw_rule: object, index: int) -> ChatCommandRule:
    if not isinstance(raw_rule, Mapping):
        raise ValueError(f"rules[{index}] must be an object")
    command = raw_rule.get("command")
    action_name = raw_rule.get("action_name")
    if not isinstance(command, str) or not command.strip():
        raise ValueError(f"rules[{index}].command must be a non-empty string")
    if not isinstance(action_name, str) or not action_name.strip():
        raise ValueError(f"rules[{index}].action_name must be a non-empty string")
    arguments = _settings_mapping(raw_rule.get("arguments", {}), f"rules[{index}].arguments")
    if action_name == "dst_announce" and "category" in arguments:
        raise ValueError(f"rules[{index}].arguments.category is not supported")
    return ChatCommandRule(
        command=command,
        action_name=action_name,
        arguments=arguments,
        rationale=_optional_string(raw_rule.get("rationale"), f"rules[{index}].rationale"),
    )


def _settings_mapping(value: object, field_name: str) -> dict[str, Any]:
    if not isinstance(value, Mapping):
        raise ValueError(f"{field_name} must be an object")
    if not all(isinstance(key, str) for key in value):
        raise ValueError(f"{field_name} keys must be strings")
    return dict(value)


def _optional_string(value: object, field_name: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError(f"{field_name} must be a string")
    return value


def _positive_float(value: object, field_name: str) -> float:
    if not isinstance(value, int | float) or isinstance(value, bool):
        raise ValueError(f"{field_name} must be a number")
    parsed = float(value)
    if parsed <= 0:
        raise ValueError(f"{field_name} must be greater than zero")
    return parsed


def _non_negative_int(value: object, field_name: str) -> int:
    if not isinstance(value, int) or isinstance(value, bool):
        raise ValueError(f"{field_name} must be an integer")
    if value < 0:
        raise ValueError(f"{field_name} must be zero or greater")
    return value


BUILTIN_PLUGIN_REGISTRY: dict[str, PluginFactory] = {
    "server_chat_log_source": create_server_chat_log_source_plugin,
    "server_log_source": create_server_log_source_plugin,
    "chat_command_rules": create_chat_command_rules_plugin,
    "server_update_check": create_server_update_check_plugin,
    "chat_llm": create_chat_llm_plugin,
}

BUILTIN_PLUGIN_TYPES = frozenset(BUILTIN_PLUGIN_REGISTRY)
