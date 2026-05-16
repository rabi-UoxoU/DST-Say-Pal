from __future__ import annotations

import pytest

from dst_say_pal.agent.bus import EventPublishResult
from dst_say_pal.agent.config import PluginConfig
from dst_say_pal.agent.plugins_loader import PluginLoadError, load_plugins
from dst_say_pal.agent.plugins_registry import BUILTIN_PLUGIN_TYPES
from dst_say_pal.agent.plugins_runtime import PluginRuntime
from dst_say_pal.agent.plugins_core import AgentPluginBase
from dst_say_pal.agent.plugin_server_chat_log_source import ServerChatLogSourcePlugin
from dst_say_pal.agent.plugin_server_log_source import ServerLogSourcePlugin
from dst_say_pal.agent.plugin_chat_llm import ChatLlmPlugin


async def noop_publish(event) -> EventPublishResult:
    return EventPublishResult(True, event.event_id, "queued")


def runtime() -> PluginRuntime:
    return PluginRuntime(publish=noop_publish)


def test_builtin_registry_exposes_static_plugin_types() -> None:
    assert {
        "server_chat_log_source",
        "server_log_source",
        "chat_command_rules",
        "server_update_check",
        "chat_llm",
    } == BUILTIN_PLUGIN_TYPES
    assert "llm_decision" not in BUILTIN_PLUGIN_TYPES


def test_loader_preserves_order_and_skips_disabled_without_constructing() -> None:
    constructed: list[str] = []

    def factory(config: PluginConfig, plugin_runtime: PluginRuntime) -> AgentPluginBase:
        label = str(config.settings["label"])
        constructed.append(label)
        return AgentPluginBase(plugin_type=config.type, name=label)

    plugins = load_plugins(
        (
            PluginConfig(type="test", settings={"label": "first"}),
            PluginConfig(type="test", enabled=False, settings={"label": "disabled"}),
            PluginConfig(type="test", settings={"label": "second"}),
        ),
        runtime(),
        registry={"test": factory},
    )

    assert [plugin.name for plugin in plugins] == ["first", "second"]
    assert constructed == ["first", "second"]


def test_loader_rejects_unknown_plugin_type_with_index_and_type() -> None:
    with pytest.raises(PluginLoadError, match=r"index 0.*unknown plugin type 'module.Plugin'"):
        load_plugins((PluginConfig(type="module.Plugin", settings={"name": "mystery"}),), runtime(), registry={})


def test_builtin_loader_rejects_removed_llm_decision_plugin_type() -> None:
    with pytest.raises(PluginLoadError, match=r"unknown plugin type 'llm_decision'"):
        load_plugins((PluginConfig(type="llm_decision"),), runtime())


def test_loader_wraps_factory_errors_with_type_and_index() -> None:
    def factory(config: PluginConfig, plugin_runtime: PluginRuntime) -> AgentPluginBase:
        raise ValueError("bad interval")

    with pytest.raises(PluginLoadError, match=r"index 0.*type 'server_update_check'.*bad interval"):
        load_plugins(
            (PluginConfig(type="server_update_check", settings={"name": "broken"}),),
            runtime(),
            registry={"server_update_check": factory},
        )


def test_builtin_loader_creates_runtime_aware_source_and_rule_plugins() -> None:
    plugins = load_plugins(
        (
            PluginConfig(type="server_chat_log_source"),
            PluginConfig(type="server_log_source"),
            PluginConfig(type="chat_command_rules", settings={"command": "status", "action_name": "dst_status"}),
            PluginConfig(type="server_update_check", settings={"name": "configured-update-name"}),
        ),
        runtime(),
    )

    assert [plugin.type for plugin in plugins] == [
        "server_chat_log_source",
        "server_log_source",
        "chat_command_rules",
        "server_update_check",
    ]
    assert [plugin.name for plugin in plugins] == [
        "server-chat-log-source",
        "server-log-source",
        "chat-command-rules",
        "server-update-check",
    ]
    assert isinstance(plugins[0], ServerChatLogSourcePlugin)
    assert plugins[0].status().details["url"] == "ws://127.0.0.1:8765/server/stream/logs/chat"
    assert isinstance(plugins[1], ServerLogSourcePlugin)
    assert plugins[1].status().details["url"] == "ws://127.0.0.1:8765/server/stream/logs/server"
    assert "?" not in plugins[1].status().details["url"]
    assert not hasattr(plugins[2], "wrapped")
    assert hasattr(plugins[2], "accept_event")
    assert not hasattr(plugins[2], "handle")


def test_builtin_loader_creates_chat_llm_plugin() -> None:
    plugins = load_plugins(
        (
            PluginConfig(
                type="chat_llm",
                settings={
                    "activation_words": ["助手", "Pal", "帕鲁"],
                    "chat": {
                        "base_url": "https://api.example.test/v1",
                        "model": "chat-model",
                        "api_key": "secret-chat-key",
                    },
                    "embeddings": {
                        "base_url": "https://api.example.test/v1",
                        "model": "embedding-model",
                        "api_key": "secret-embedding-key",
                    },
                },
            ),
        ),
        runtime(),
    )

    assert len(plugins) == 1
    assert isinstance(plugins[0], ChatLlmPlugin)
    assert plugins[0].type == "chat_llm"
