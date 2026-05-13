from __future__ import annotations

import json
from pathlib import Path

import pytest

from dst_say_pal.config import PROJECT_ROOT, load_config


def test_missing_config_uses_project_runtime_defaults(tmp_path) -> None:
    config = load_config(tmp_path / "missing.json", environ={})

    assert config.install_dir == (
        Path.home() / ".local" / "share" / "Steam" / "steamapps" / "common" / "Don't Starve Together Dedicated Server"
    ).resolve()
    assert config.klei_dir == (PROJECT_ROOT / "runtime" / "data").resolve()
    assert config.cluster == "Cluster_1"
    assert config.shard == "Master"
    assert config.host == "127.0.0.1"
    assert config.port == 8765
    assert config.auto_start_server is True
    assert config.steamcmd_dir == (Path.home() / ".local" / "share" / "Steam" / "steamcmd").resolve()
    assert config.fix_server_workshop is True
    assert config.setup_mods is True


def test_config_file_environment_and_cli_overrides(tmp_path) -> None:
    config_path = tmp_path / "dst_api_config.json"
    config_path.write_text(
        json.dumps(
            {
                "install_dir": str(tmp_path / "install"),
                "klei_dir": str(tmp_path / "klei"),
                "cluster": "Cluster_1",
                "shard": "Master",
                "host": "127.0.0.1",
                "port": 8765,
                "auto_start_server": False,
                "steamcmd_dir": str(tmp_path / "steamcmd"),
                "fix_server_workshop": True,
                "setup_mods": True,
            }
        ),
        encoding="utf-8",
    )

    config = load_config(
        config_path,
        {"port": 9876, "shard": "Caves", "host": None, "auto_start_server": False},
        environ={
            "DST_SAY_PAL_INSTALL_DIR": str(tmp_path / "env-install"),
            "DST_SAY_PAL_PORT": "9999",
            "DST_SAY_PAL_AUTO_START_SERVER": "true",
            "DST_SAY_PAL_STEAMCMD_DIR": str(tmp_path / "env-steamcmd"),
            "DST_SAY_PAL_FIX_SERVER_WORKSHOP": "false",
            "DST_SAY_PAL_SETUP_MODS": "false",
        },
    )

    assert config.port == 9876
    assert config.shard == "Caves"
    assert config.host == "127.0.0.1"
    assert config.auto_start_server is False
    assert config.install_dir == (tmp_path / "env-install").resolve()
    assert config.klei_dir == (tmp_path / "klei").resolve()
    assert config.steamcmd_dir == (tmp_path / "env-steamcmd").resolve()
    assert config.fix_server_workshop is False
    assert config.setup_mods is False


def test_maintenance_config_cli_overrides_file_and_environment(tmp_path) -> None:
    config_path = tmp_path / "dst_api_config.json"
    config_path.write_text(
        json.dumps(
            {
                "steamcmd_dir": str(tmp_path / "file-steamcmd"),
                "fix_server_workshop": True,
                "setup_mods": True,
            }
        ),
        encoding="utf-8",
    )

    config = load_config(
        config_path,
        {
            "steamcmd_dir": tmp_path / "cli-steamcmd",
            "fix_server_workshop": True,
            "setup_mods": False,
        },
        environ={
            "DST_SAY_PAL_STEAMCMD_DIR": str(tmp_path / "env-steamcmd"),
            "DST_SAY_PAL_FIX_SERVER_WORKSHOP": "false",
            "DST_SAY_PAL_SETUP_MODS": "true",
        },
    )

    assert config.steamcmd_dir == (tmp_path / "cli-steamcmd").resolve()
    assert config.fix_server_workshop is True
    assert config.setup_mods is False


def test_legacy_steam_dir_sources_are_not_loaded(tmp_path) -> None:
    config = load_config(
        tmp_path / "missing.json",
        environ={"DST_SAY_PAL_STEAM_DIR": str(tmp_path / "legacy-steam")},
    )

    assert config.steamcmd_dir == (Path.home() / ".local" / "share" / "Steam" / "steamcmd").resolve()

    config_path = tmp_path / "dst_api_config.json"
    config_path.write_text(json.dumps({"steam_dir": str(tmp_path / "legacy-steam")}), encoding="utf-8")

    with pytest.raises(ValueError, match="unknown config field\\(s\\): steam_dir"):
        load_config(config_path, environ={})


def test_auto_start_server_config_file_and_environment_precedence(tmp_path) -> None:
    config_path = tmp_path / "dst_api_config.json"
    config_path.write_text(json.dumps({"auto_start_server": False}), encoding="utf-8")

    from_file = load_config(config_path, environ={})
    from_env = load_config(config_path, environ={"DST_SAY_PAL_AUTO_START_SERVER": "yes"})

    assert from_file.auto_start_server is False
    assert from_env.auto_start_server is True


def test_legacy_environment_prefix_is_not_loaded(tmp_path) -> None:
    config = load_config(
        tmp_path / "missing.json",
        environ={
            "DSTD_INSTALL_DIR": str(tmp_path / "legacy-install"),
            "DST_SAY_PAL_INSTALL_DIR": str(tmp_path / "new-install"),
        },
    )

    assert config.install_dir == (tmp_path / "new-install").resolve()


def test_config_rejects_invalid_boolean_and_port(tmp_path) -> None:
    with pytest.raises(ValueError, match="auto_start_server must be a boolean"):
        load_config(tmp_path / "missing.json", environ={"DST_SAY_PAL_AUTO_START_SERVER": "maybe"})

    with pytest.raises(ValueError, match="fix_server_workshop must be a boolean"):
        load_config(tmp_path / "missing.json", environ={"DST_SAY_PAL_FIX_SERVER_WORKSHOP": "maybe"})

    with pytest.raises(ValueError, match="setup_mods must be a boolean"):
        load_config(tmp_path / "missing.json", environ={"DST_SAY_PAL_SETUP_MODS": "maybe"})

    with pytest.raises(ValueError, match="port must be between 1 and 65535"):
        load_config(tmp_path / "missing.json", environ={"DST_SAY_PAL_PORT": "70000"})
