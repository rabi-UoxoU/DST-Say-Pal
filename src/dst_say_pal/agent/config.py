from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlparse

from dst_say_pal.agent.policy import AgentPolicyConfig, DEFAULT_ACTION_ALLOWLIST


DEFAULT_API_BASE_URL = "http://127.0.0.1:8765"
DEFAULT_OBSERVATION_INTERVAL_SECONDS = 30.0
DEFAULT_SUSTAINED_UNHEALTHY_SECONDS = 60.0
DEFAULT_COOLDOWN_SECONDS = 30.0
DEFAULT_EVENT_QUEUE_SIZE = 100
DEFAULT_PLUGIN_TIMEOUT_SECONDS = 5.0


@dataclass(frozen=True, slots=True)
class AgentHostConfig:
    api_base_url: str = DEFAULT_API_BASE_URL
    enable_chat_trigger: bool = True
    enable_periodic_observation: bool = False
    observation_interval_seconds: float = DEFAULT_OBSERVATION_INTERVAL_SECONDS
    sustained_unhealthy_seconds: float = DEFAULT_SUSTAINED_UNHEALTHY_SECONDS
    cooldown_seconds: float = DEFAULT_COOLDOWN_SECONDS
    dry_run: bool = True
    mutating_actions_disabled: bool = False
    state_path: Path | None = None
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
        if not self.enable_event_bus and not self.enable_chat_trigger and not self.enable_periodic_observation:
            raise ValueError("at least one trigger must be enabled")
        if self.enable_event_bus and not (
            self.enable_chat_source or self.enable_server_log_source or self.enable_periodic_observation
        ):
            raise ValueError("at least one event source must be enabled when event bus is enabled")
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
        if self.event_overflow_policy not in {"reject", "drop_oldest", "drop_newest"}:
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
            "enable_chat_trigger": self.enable_chat_trigger,
            "enable_periodic_observation": self.enable_periodic_observation,
            "observation_interval_seconds": self.observation_interval_seconds,
            "sustained_unhealthy_seconds": self.sustained_unhealthy_seconds,
            "cooldown_seconds": self.cooldown_seconds,
            "dry_run": self.dry_run,
            "mutating_actions_disabled": self.mutating_actions_disabled,
            "state_path": None if self.state_path is None else str(self.state_path),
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
