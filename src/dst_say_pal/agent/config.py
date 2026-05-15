from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlparse


DEFAULT_API_BASE_URL = "http://127.0.0.1:8765"
DEFAULT_EVENT_QUEUE_SIZE = 100
DEFAULT_PLUGIN_TIMEOUT_SECONDS = 5.0
MESSAGE_BUS_OVERFLOW_POLICIES = frozenset({"reject", "drop_oldest", "drop_newest"})

_ALLOWED_TOP_LEVEL_CONFIG_KEYS = frozenset({"api_base_url", "message_bus", "plugins"})
_REJECTED_TOP_LEVEL_CONFIG_KEYS = frozenset(
    {
        "dry_run",
        "dry-run",
        "dryRun",
        "execute",
        "mutating_actions_disabled",
        "mutating-action-guard",
        "mutating_action_guard",
        "mutatingActionsDisabled",
        "disable_mutating_actions",
        "allow_mutating_actions",
        "action_allowlist",
        "action-allowlist",
        "actionAllowlist",
        "ignored_players",
        "ignored_messages",
        "ignored_categories",
        "sensitive_action_policy",
        "authorized_players",
        "player_roles",
        "authorized_roles",
        "max_actions_per_window",
        "action_frequency_window_seconds",
        "enable_chat_trigger",
        "disable_chat_trigger",
        "enable_periodic_observation",
        "disable_periodic_observation",
        "observation_interval_seconds",
        "sustained_unhealthy_seconds",
        "cooldown_seconds",
        "enable_event_bus",
        "disable_event_bus",
        "enable_chat_source",
        "disable_chat_source",
        "enable_server_log_source",
        "disable_server_log_source",
        "enable_rule_plugins",
        "disable_rule_plugins",
        "enable_llm_plugin",
        "disable_llm_plugin",
        "event_queue_size",
        "event_overflow_policy",
        "plugin_timeout_seconds",
        "drain_event_bus_on_shutdown",
        "module",
        "import_path",
        "entry_point",
        "package",
        "plugin",
        "plugin_type",
        "rules",
        "subscriptions",
    }
)
_PLUGIN_CONFIG_RESERVED_KEYS = frozenset({"type", "enabled", "settings"})


@dataclass(frozen=True, slots=True)
class MessageBusConfig:
    queue_size: int = DEFAULT_EVENT_QUEUE_SIZE
    overflow_policy: str = "reject"
    plugin_timeout_seconds: float = DEFAULT_PLUGIN_TIMEOUT_SECONDS
    drain_on_shutdown: bool = True

    def __post_init__(self) -> None:
        if self.queue_size < 1:
            raise ValueError("message_bus.queue_size must be greater than zero")
        if self.overflow_policy not in MESSAGE_BUS_OVERFLOW_POLICIES:
            raise ValueError("message_bus.overflow_policy must be reject, drop_oldest, or drop_newest")
        if self.plugin_timeout_seconds <= 0:
            raise ValueError("message_bus.plugin_timeout_seconds must be greater than zero")

    def to_safe_dict(self) -> dict[str, object]:
        return {
            "queue_size": self.queue_size,
            "overflow_policy": self.overflow_policy,
            "plugin_timeout_seconds": self.plugin_timeout_seconds,
            "drain_on_shutdown": self.drain_on_shutdown,
        }


@dataclass(frozen=True, slots=True)
class PluginConfig:
    type: str
    enabled: bool = True
    settings: Mapping[str, object] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not isinstance(self.type, str) or not self.type.strip():
            raise ValueError("plugin type must not be empty")
        object.__setattr__(self, "type", self.type.strip())
        if not isinstance(self.enabled, bool):
            raise ValueError("plugin enabled must be a boolean")
        object.__setattr__(self, "settings", dict(self.settings))

    def to_safe_dict(self) -> dict[str, object]:
        return {
            "type": self.type,
            "enabled": self.enabled,
            "settings": dict(self.settings),
        }


@dataclass(frozen=True, slots=True)
class AgentHostConfig:
    api_base_url: str = DEFAULT_API_BASE_URL
    message_bus: MessageBusConfig | None = None
    plugins: tuple[PluginConfig, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "api_base_url", self.api_base_url.rstrip("/"))
        message_bus = self.message_bus or MessageBusConfig()
        object.__setattr__(self, "message_bus", message_bus)
        object.__setattr__(self, "plugins", tuple(self.plugins))
        self.validate()

    def validate(self) -> None:
        parsed = urlparse(self.api_base_url)
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            raise ValueError("api_base_url must be an absolute http or https URL")

    def to_safe_dict(self) -> dict[str, object]:
        return {
            "api_base_url": self.api_base_url,
            "message_bus": self.message_bus.to_safe_dict() if self.message_bus is not None else None,
            "plugins": [plugin.to_safe_dict() for plugin in self.plugins],
        }


def load_agent_config(
    path: str | Path,
    *,
    known_plugin_types: Iterable[str] | None = None,
) -> AgentHostConfig:
    config_path = Path(path)
    try:
        raw_config = json.loads(config_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ValueError(f"agent config must be valid JSON: {exc.msg}") from exc

    if not isinstance(raw_config, Mapping):
        raise ValueError("agent config must be a JSON object")

    unknown_keys = set(raw_config) - _ALLOWED_TOP_LEVEL_CONFIG_KEYS
    rejected_keys = unknown_keys & _REJECTED_TOP_LEVEL_CONFIG_KEYS
    if rejected_keys:
        key = sorted(rejected_keys)[0]
        raise ValueError(f"top-level field {key!r} is not supported in agent JSON config")
    if unknown_keys:
        key = sorted(unknown_keys)[0]
        raise ValueError(f"unknown top-level field {key!r} in agent JSON config")

    if known_plugin_types is None:
        from dst_say_pal.agent.plugins_registry import BUILTIN_PLUGIN_TYPES

        known_plugin_types = BUILTIN_PLUGIN_TYPES

    message_bus = _parse_message_bus_config(raw_config.get("message_bus", {}))
    plugins = _parse_plugin_configs(raw_config.get("plugins"), known_plugin_types=known_plugin_types)

    return AgentHostConfig(
        api_base_url=_parse_api_base_url(raw_config.get("api_base_url", DEFAULT_API_BASE_URL)),
        message_bus=message_bus,
        plugins=plugins,
    )


def _parse_api_base_url(value: object) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError("api_base_url must be a non-empty string")
    return value.strip()


def _parse_message_bus_config(raw_message_bus: object) -> MessageBusConfig:
    if not isinstance(raw_message_bus, Mapping):
        raise ValueError("message_bus must be an object")
    if "enabled" in raw_message_bus:
        raise ValueError("message_bus.enabled is not supported")
    allowed_keys = {"queue_size", "overflow_policy", "plugin_timeout_seconds", "drain_on_shutdown"}
    unknown_keys = set(raw_message_bus) - allowed_keys
    if unknown_keys:
        key = sorted(str(key) for key in unknown_keys)[0]
        raise ValueError(f"unknown message_bus field {key!r}")
    return MessageBusConfig(
        queue_size=_parse_int(raw_message_bus.get("queue_size", DEFAULT_EVENT_QUEUE_SIZE), "message_bus.queue_size"),
        overflow_policy=_parse_string(
            raw_message_bus.get("overflow_policy", "reject"),
            "message_bus.overflow_policy",
        ),
        plugin_timeout_seconds=_parse_float(
            raw_message_bus.get("plugin_timeout_seconds", DEFAULT_PLUGIN_TIMEOUT_SECONDS),
            "message_bus.plugin_timeout_seconds",
        ),
        drain_on_shutdown=_parse_bool(
            raw_message_bus.get("drain_on_shutdown", True),
            "message_bus.drain_on_shutdown",
        ),
    )


def _parse_plugin_configs(
    raw_plugins: object,
    *,
    known_plugin_types: Iterable[str] | None,
) -> tuple[PluginConfig, ...]:
    if not isinstance(raw_plugins, list):
        raise ValueError("plugins must be an array")

    known_types = None if known_plugin_types is None else frozenset(known_plugin_types)
    plugins: list[PluginConfig] = []
    for index, raw_plugin in enumerate(raw_plugins):
        if not isinstance(raw_plugin, Mapping):
            raise ValueError(f"{_plugin_item_label(index, raw_plugin)} must be an object")
        label = _plugin_item_label(index, raw_plugin)
        plugin_type = raw_plugin.get("type")
        if not isinstance(plugin_type, str) or not plugin_type.strip():
            raise ValueError(f"{label} must include a non-empty type")
        plugin_type = plugin_type.strip()
        if known_types is not None and plugin_type not in known_types:
            raise ValueError(f"{label} has unknown plugin type {plugin_type!r}")

        enabled = _parse_bool(raw_plugin.get("enabled", True), f"{label} enabled")

        settings = _parse_plugin_settings(raw_plugin, label)
        plugins.append(
            PluginConfig(
                type=plugin_type,
                enabled=enabled,
                settings=settings,
            )
        )
    return tuple(plugins)


def _parse_plugin_settings(raw_plugin: Mapping[str, object], label: str) -> dict[str, object]:
    settings: dict[str, object] = {}
    nested_settings = raw_plugin.get("settings")
    if nested_settings is not None:
        if not isinstance(nested_settings, Mapping):
            raise ValueError(f"{label} settings must be an object")
        settings.update(dict(nested_settings))
    for key, value in raw_plugin.items():
        if key not in _PLUGIN_CONFIG_RESERVED_KEYS:
            settings[str(key)] = value
    return settings


def _plugin_item_label(index: int, raw_plugin: object) -> str:
    return f"plugin item at index {index}"


def _parse_string(value: object, field_name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field_name} must be a non-empty string")
    return value.strip()


def _parse_bool(value: object, field_name: str) -> bool:
    if not isinstance(value, bool):
        raise ValueError(f"{field_name} must be a boolean")
    return value


def _parse_int(value: object, field_name: str) -> int:
    if not isinstance(value, int) or isinstance(value, bool):
        raise ValueError(f"{field_name} must be an integer")
    return value


def _parse_float(value: object, field_name: str) -> float:
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        raise ValueError(f"{field_name} must be a number")
    return float(value)
