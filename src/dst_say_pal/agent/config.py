from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlparse

from dst_say_pal.agent.policy import AgentPolicyConfig, DEFAULT_ACTION_ALLOWLIST


DEFAULT_API_BASE_URL = "http://127.0.0.1:8765"
DEFAULT_OBSERVATION_INTERVAL_SECONDS = 30.0
DEFAULT_SUSTAINED_UNHEALTHY_SECONDS = 60.0
DEFAULT_COOLDOWN_SECONDS = 30.0
DEFAULT_EVENT_QUEUE_SIZE = 100
DEFAULT_PLUGIN_TIMEOUT_SECONDS = 5.0
MESSAGE_BUS_OVERFLOW_POLICIES = frozenset({"reject", "drop_oldest", "drop_newest"})

_ALLOWED_TOP_LEVEL_CONFIG_KEYS = frozenset({"api_base_url", "state_path", "message_bus", "plugins"})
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
_PLUGIN_CONFIG_RESERVED_KEYS = frozenset({"type", "name", "enabled", "settings"})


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
    name: str | None = None
    enabled: bool = True
    settings: Mapping[str, object] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not isinstance(self.type, str) or not self.type.strip():
            raise ValueError("plugin type must not be empty")
        object.__setattr__(self, "type", self.type.strip())
        if self.name is not None:
            if not isinstance(self.name, str) or not self.name.strip():
                raise ValueError("plugin name must be a non-empty string when provided")
            object.__setattr__(self, "name", self.name.strip())
        if not isinstance(self.enabled, bool):
            raise ValueError("plugin enabled must be a boolean")
        object.__setattr__(self, "settings", dict(self.settings))

    def to_safe_dict(self) -> dict[str, object]:
        return {
            "type": self.type,
            "name": self.name,
            "enabled": self.enabled,
            "settings": dict(self.settings),
        }


@dataclass(frozen=True, slots=True)
class AgentHostConfig:
    api_base_url: str = DEFAULT_API_BASE_URL
    state_path: Path | None = None
    message_bus: MessageBusConfig | None = None
    plugins: tuple[PluginConfig, ...] = ()

    # Compatibility surface for existing host/policy code until the plugin loader migration lands.
    enable_chat_trigger: bool = True
    enable_periodic_observation: bool = False
    observation_interval_seconds: float = DEFAULT_OBSERVATION_INTERVAL_SECONDS
    sustained_unhealthy_seconds: float = DEFAULT_SUSTAINED_UNHEALTHY_SECONDS
    cooldown_seconds: float = DEFAULT_COOLDOWN_SECONDS
    dry_run: bool = True
    mutating_actions_disabled: bool = False
    action_allowlist: frozenset[str] = DEFAULT_ACTION_ALLOWLIST
    ignored_players: frozenset[str] = frozenset()
    ignored_messages: frozenset[str] = frozenset()
    ignored_categories: frozenset[str] = frozenset()
    sensitive_action_policy: frozenset[str] = frozenset()
    authorized_players: frozenset[str] = frozenset()
    player_roles: Mapping[str, frozenset[str]] | None = None
    authorized_roles: frozenset[str] = frozenset()
    max_actions_per_window: int | None = None
    action_frequency_window_seconds: float = 60.0
    enable_event_bus: bool = False
    enable_chat_source: bool = True
    enable_server_log_source: bool = False
    event_queue_size: int = DEFAULT_EVENT_QUEUE_SIZE
    event_overflow_policy: str = "reject"
    plugin_timeout_seconds: float = DEFAULT_PLUGIN_TIMEOUT_SECONDS
    drain_event_bus_on_shutdown: bool = True
    enable_rule_plugins: bool = True
    enable_llm_plugin: bool = False

    def __post_init__(self) -> None:
        object.__setattr__(self, "api_base_url", self.api_base_url.rstrip("/"))
        if self.state_path is not None and not isinstance(self.state_path, Path):
            object.__setattr__(self, "state_path", Path(self.state_path))
        message_bus = self.message_bus or MessageBusConfig(
            queue_size=self.event_queue_size,
            overflow_policy=self.event_overflow_policy,
            plugin_timeout_seconds=self.plugin_timeout_seconds,
            drain_on_shutdown=self.drain_event_bus_on_shutdown,
        )
        object.__setattr__(self, "message_bus", message_bus)
        object.__setattr__(self, "event_queue_size", message_bus.queue_size)
        object.__setattr__(self, "event_overflow_policy", message_bus.overflow_policy)
        object.__setattr__(self, "plugin_timeout_seconds", message_bus.plugin_timeout_seconds)
        object.__setattr__(self, "drain_event_bus_on_shutdown", message_bus.drain_on_shutdown)
        object.__setattr__(self, "plugins", tuple(self.plugins))
        if self.plugins and any(plugin.enabled for plugin in self.plugins):
            object.__setattr__(self, "enable_event_bus", True)
        object.__setattr__(self, "action_allowlist", frozenset(self.action_allowlist))
        object.__setattr__(self, "ignored_players", frozenset(self.ignored_players))
        object.__setattr__(self, "ignored_messages", frozenset(self.ignored_messages))
        object.__setattr__(self, "ignored_categories", frozenset(self.ignored_categories))
        object.__setattr__(self, "sensitive_action_policy", frozenset(self.sensitive_action_policy))
        object.__setattr__(self, "authorized_players", frozenset(self.authorized_players))
        object.__setattr__(
            self,
            "player_roles",
            {
                str(player): frozenset(roles)
                for player, roles in (self.player_roles or {}).items()
            },
        )
        object.__setattr__(self, "authorized_roles", frozenset(self.authorized_roles))
        self.validate()

    def validate(self) -> None:
        parsed = urlparse(self.api_base_url)
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            raise ValueError("api_base_url must be an absolute http or https URL")
        if self.observation_interval_seconds <= 0:
            raise ValueError("observation_interval_seconds must be greater than zero")
        if self.sustained_unhealthy_seconds < 0:
            raise ValueError("sustained_unhealthy_seconds must be zero or greater")
        if self.cooldown_seconds < 0:
            raise ValueError("cooldown_seconds must be zero or greater")
        if not self.action_allowlist:
            raise ValueError("action_allowlist must not be empty")
        if any(not action.strip() for action in self.action_allowlist):
            raise ValueError("action_allowlist must not contain blank action names")
        if self.max_actions_per_window is not None and self.max_actions_per_window < 1:
            raise ValueError("max_actions_per_window must be greater than zero")
        if self.action_frequency_window_seconds <= 0:
            raise ValueError("action_frequency_window_seconds must be greater than zero")
        if self.event_queue_size < 1:
            raise ValueError("event_queue_size must be greater than zero")
        if self.event_overflow_policy not in MESSAGE_BUS_OVERFLOW_POLICIES:
            raise ValueError("event_overflow_policy must be reject, drop_oldest, or drop_newest")
        if self.plugin_timeout_seconds <= 0:
            raise ValueError("plugin_timeout_seconds must be greater than zero")

    def to_policy_config(self) -> AgentPolicyConfig:
        return AgentPolicyConfig(
            dry_run=self.dry_run,
            cooldown_seconds=self.cooldown_seconds,
            action_allowlist=self.action_allowlist,
            mutating_actions_disabled=self.mutating_actions_disabled,
            ignored_players=self.ignored_players,
            ignored_messages=self.ignored_messages,
            ignored_categories=self.ignored_categories,
            sensitive_action_policy=self.sensitive_action_policy,
            authorized_players=self.authorized_players,
            player_roles=self.player_roles or {},
            authorized_roles=self.authorized_roles,
            max_actions_per_window=self.max_actions_per_window,
            action_frequency_window_seconds=self.action_frequency_window_seconds,
        )

    def to_safe_dict(self) -> dict[str, object]:
        return {
            "api_base_url": self.api_base_url,
            "state_path": None if self.state_path is None else str(self.state_path),
            "message_bus": self.message_bus.to_safe_dict() if self.message_bus is not None else None,
            "plugins": [plugin.to_safe_dict() for plugin in self.plugins],
            "enable_chat_trigger": self.enable_chat_trigger,
            "enable_periodic_observation": self.enable_periodic_observation,
            "observation_interval_seconds": self.observation_interval_seconds,
            "sustained_unhealthy_seconds": self.sustained_unhealthy_seconds,
            "cooldown_seconds": self.cooldown_seconds,
            "dry_run": self.dry_run,
            "mutating_actions_disabled": self.mutating_actions_disabled,
            "action_allowlist": sorted(self.action_allowlist),
            "ignored_players": sorted(self.ignored_players),
            "ignored_messages": sorted(self.ignored_messages),
            "ignored_categories": sorted(self.ignored_categories),
            "sensitive_action_policy": sorted(self.sensitive_action_policy),
            "authorized_players": sorted(self.authorized_players),
            "player_roles": {player: sorted(roles) for player, roles in sorted((self.player_roles or {}).items())},
            "authorized_roles": sorted(self.authorized_roles),
            "max_actions_per_window": self.max_actions_per_window,
            "action_frequency_window_seconds": self.action_frequency_window_seconds,
            "enable_event_bus": self.enable_event_bus,
            "enable_chat_source": self.enable_chat_source,
            "enable_server_log_source": self.enable_server_log_source,
            "event_queue_size": self.event_queue_size,
            "event_overflow_policy": self.event_overflow_policy,
            "plugin_timeout_seconds": self.plugin_timeout_seconds,
            "drain_event_bus_on_shutdown": self.drain_event_bus_on_shutdown,
            "enable_rule_plugins": self.enable_rule_plugins,
            "enable_llm_plugin": self.enable_llm_plugin,
        }


def parse_action_allowlist(value: str | Iterable[str]) -> frozenset[str]:
    if isinstance(value, str):
        raw_actions = value.split(",")
    else:
        raw_actions = value
    return frozenset(action.strip() for action in raw_actions if action.strip())


def parse_player_roles(value: str | Iterable[str]) -> dict[str, frozenset[str]]:
    if isinstance(value, str):
        raw_entries = value.split(",")
    else:
        raw_entries = value

    player_roles: dict[str, frozenset[str]] = {}
    for entry in raw_entries:
        entry = entry.strip()
        if not entry:
            continue
        if "=" not in entry:
            raise ValueError("player_roles entries must use player=role1|role2 format")
        player, roles = entry.split("=", 1)
        player = player.strip()
        parsed_roles = frozenset(role.strip() for role in roles.split("|") if role.strip())
        if not player or not parsed_roles:
            raise ValueError("player_roles entries must include a player and at least one role")
        player_roles[player] = parsed_roles
    return player_roles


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
        from dst_say_pal.agent.plugin_registry import BUILTIN_PLUGIN_TYPES

        known_plugin_types = BUILTIN_PLUGIN_TYPES

    message_bus = _parse_message_bus_config(raw_config.get("message_bus", {}))
    plugins = _parse_plugin_configs(raw_config.get("plugins"), known_plugin_types=known_plugin_types)

    return AgentHostConfig(
        api_base_url=_parse_api_base_url(raw_config.get("api_base_url", DEFAULT_API_BASE_URL)),
        state_path=_parse_optional_path(raw_config.get("state_path")),
        message_bus=message_bus,
        plugins=plugins,
        enable_chat_trigger=False,
        enable_periodic_observation=False,
        enable_event_bus=any(plugin.enabled for plugin in plugins),
        enable_rule_plugins=False,
        enable_llm_plugin=False,
    )


def _parse_api_base_url(value: object) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError("api_base_url must be a non-empty string")
    return value.strip()


def _parse_optional_path(value: object) -> Path | None:
    if value is None:
        return None
    if not isinstance(value, str) or not value.strip():
        raise ValueError("state_path must be a non-empty string when provided")
    return Path(value)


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

        name = raw_plugin.get("name")
        if name is not None and (not isinstance(name, str) or not name.strip()):
            raise ValueError(f"{label} name must be a non-empty string when provided")
        enabled = _parse_bool(raw_plugin.get("enabled", True), f"{label} enabled")

        settings = _parse_plugin_settings(raw_plugin, label)
        plugins.append(
            PluginConfig(
                type=plugin_type,
                name=name.strip() if isinstance(name, str) else None,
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
    name = raw_plugin.get("name") if isinstance(raw_plugin, Mapping) else None
    if isinstance(name, str) and name.strip():
        return f"plugin item at index {index} (name={name.strip()!r})"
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
