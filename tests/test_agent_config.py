from __future__ import annotations

import json
from pathlib import Path

import pytest

from dst_say_pal.agent.config import AgentHostConfig, PluginConfig, load_agent_config


def write_config(path: Path, payload: object) -> Path:
    path.write_text(json.dumps(payload), encoding="utf-8")
    return path


def test_load_agent_config_reads_json_first_config(tmp_path: Path) -> None:
    path = write_config(
        tmp_path / "agent.json",
        {
            "api_base_url": "http://api.example.test:9999/",
            "message_bus": {
                "queue_size": 7,
                "overflow_policy": "drop_oldest",
                "plugin_timeout_seconds": 1.5,
                "drain_on_shutdown": False,
            },
            "plugins": [
                {
                    "type": "chat_command_rules",
                    "settings": {
                        "command": "status",
                        "action_name": "dst_status",
                    },
                },
                {
                    "type": "server_log_source",
                    "enabled": False,
                    "settings": {"subscriptions": ["dst.chat.message"]},
                },
            ],
        },
    )

    config = load_agent_config(path)

    assert config.api_base_url == "http://api.example.test:9999"
    assert not hasattr(config, "state_path")
    assert config.message_bus.queue_size == 7
    assert config.message_bus.overflow_policy == "drop_oldest"
    assert config.message_bus.plugin_timeout_seconds == 1.5
    assert config.message_bus.drain_on_shutdown is False
    assert config.plugins == (
        PluginConfig(
            type="chat_command_rules",
            enabled=True,
            settings={"command": "status", "action_name": "dst_status"},
        ),
        PluginConfig(
            type="server_log_source",
            enabled=False,
            settings={"subscriptions": ["dst.chat.message"]},
        ),
    )


def test_agent_host_config_safe_dict_does_not_expose_runtime_state_path() -> None:
    safe_config = AgentHostConfig().to_safe_dict()

    assert "state_path" not in safe_config


def test_agent_host_config_safe_dict_does_not_expose_legacy_pipeline_fields() -> None:
    safe_config = AgentHostConfig().to_safe_dict()

    assert set(safe_config) == {"api_base_url", "message_bus", "plugins"}
    assert "dry_run" not in safe_config
    assert "action_allowlist" not in safe_config
    assert "mutating_actions_disabled" not in safe_config


def test_agent_host_config_has_no_policy_config_adapter() -> None:
    config = AgentHostConfig()

    assert not hasattr(config, "to_policy_config")


def test_plugin_config_safe_dict_does_not_expose_configured_name() -> None:
    safe_config = PluginConfig(type="chat_command_rules", settings={"name": "custom"}).to_safe_dict()

    assert safe_config == {
        "type": "chat_command_rules",
        "enabled": True,
        "settings": {"name": "custom"},
    }


def test_plugin_config_safe_dict_redacts_nested_api_keys() -> None:
    safe_config = PluginConfig(
        type="chat_llm",
        settings={
            "chat": {"api_key": "secret-chat-key"},
            "embeddings": {"api_key": "secret-embedding-key"},
        },
    ).to_safe_dict()

    assert safe_config["settings"]["chat"]["api_key"] == "[REDACTED]"  # type: ignore[index]
    assert safe_config["settings"]["embeddings"]["api_key"] == "[REDACTED]"  # type: ignore[index]


def test_load_agent_config_rejects_message_bus_enabled(tmp_path: Path) -> None:
    path = write_config(tmp_path / "agent.json", {"message_bus": {"enabled": True}, "plugins": []})

    with pytest.raises(ValueError, match="message_bus.enabled"):
        load_agent_config(path)


@pytest.mark.parametrize(
    "field",
    ["dry_run", "dry-run", "action_allowlist", "action-allowlist", "mutating_actions_disabled", "rules"],
)
def test_load_agent_config_rejects_top_level_policy_and_plugin_fields(tmp_path: Path, field: str) -> None:
    path = write_config(tmp_path / "agent.json", {"message_bus": {}, "plugins": [], field: True})

    with pytest.raises(ValueError, match=field):
        load_agent_config(path)


def test_load_agent_config_treats_legacy_observation_fields_as_unknown(tmp_path: Path) -> None:
    path = write_config(
        tmp_path / "agent.json",
        {"message_bus": {}, "plugins": [], "observation_interval_seconds": 5},
    )

    with pytest.raises(ValueError, match=r"unknown top-level field 'observation_interval_seconds'"):
        load_agent_config(path)


def test_load_agent_config_rejects_missing_or_malformed_plugins(tmp_path: Path) -> None:
    path = write_config(tmp_path / "agent.json", {"message_bus": {}})

    with pytest.raises(ValueError, match="plugins must be an array"):
        load_agent_config(path)


def test_load_agent_config_malformed_plugin_error_includes_index_and_field(tmp_path: Path) -> None:
    path = write_config(
        tmp_path / "agent.json",
        {"message_bus": {}, "plugins": [{"name": "broken-plugin", "type": "  "}]},
    )

    with pytest.raises(ValueError, match=r"index 0.*type"):
        load_agent_config(path)


def test_load_agent_config_keeps_nested_name_as_regular_plugin_setting(tmp_path: Path) -> None:
    path = write_config(
        tmp_path / "agent.json",
        {"message_bus": {}, "plugins": [{"type": "chat_command_rules", "settings": {"name": "custom"}}]},
    )

    config = load_agent_config(path)

    assert config.plugins[0].settings["name"] == "custom"
    assert not hasattr(config.plugins[0], "name")


def test_load_agent_config_rejects_top_level_plugin_custom_fields(tmp_path: Path) -> None:
    path = write_config(
        tmp_path / "agent.json",
        {"message_bus": {}, "plugins": [{"type": "chat_command_rules", "name": "custom"}]},
    )

    with pytest.raises(ValueError, match="unknown plugin configuration field 'name'"):
        load_agent_config(path)


def test_load_agent_config_rejects_unknown_plugin_type_by_default(tmp_path: Path) -> None:
    path = write_config(tmp_path / "agent.json", {"message_bus": {}, "plugins": [{"type": "future_plugin"}]})

    with pytest.raises(ValueError, match="unknown plugin type"):
        load_agent_config(path)


def test_load_agent_config_can_optionally_reject_unknown_plugin_type(tmp_path: Path) -> None:
    path = write_config(tmp_path / "agent.json", {"message_bus": {}, "plugins": [{"type": "future_plugin"}]})

    with pytest.raises(ValueError, match="unknown plugin type"):
        load_agent_config(path, known_plugin_types={"chat_command_rules"})


def test_agent_config_example_loads() -> None:
    config_path = Path(__file__).resolve().parents[1] / "agent_config.json.example"

    config = load_agent_config(config_path)

    assert [plugin.type for plugin in config.plugins] == [
        "server_chat_log_source",
        "server_log_source",
        "chat_command_rules",
        "chat_llm",
        "server_update_check",
    ]
