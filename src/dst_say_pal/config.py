from __future__ import annotations

import json
import os
from collections.abc import Mapping
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any


PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CONFIG_PATH = PROJECT_ROOT / "dst_api_config.json"
ENV_PREFIX = "DST_SAY_PAL_"

_ENV_TO_FIELD = {
    f"{ENV_PREFIX}INSTALL_DIR": "install_dir",
    f"{ENV_PREFIX}KLEI_DIR": "klei_dir",
    f"{ENV_PREFIX}CLUSTER": "cluster",
    f"{ENV_PREFIX}SHARD": "shard",
    f"{ENV_PREFIX}HOST": "host",
    f"{ENV_PREFIX}PORT": "port",
    f"{ENV_PREFIX}AUTO_START_SERVER": "auto_start_server",
    f"{ENV_PREFIX}STEAMCMD_DIR": "steamcmd_dir",
    f"{ENV_PREFIX}FIX_SERVER_WORKSHOP": "fix_server_workshop",
    f"{ENV_PREFIX}SETUP_MODS": "setup_mods",
}


@dataclass(frozen=True)
class DSTApiConfig:
    install_dir: Path = Path("~/.local/share/Steam/steamapps/common/Don't Starve Together Dedicated Server")
    klei_dir: Path = PROJECT_ROOT / "runtime" / "data"
    cluster: str = "Cluster_1"
    shard: str = "Master"
    host: str = "127.0.0.1"
    port: int = 8765
    auto_start_server: bool = True
    steamcmd_dir: Path = Path("~/.local/share/Steam/steamcmd")
    fix_server_workshop: bool = True
    setup_mods: bool = True

    def resolved(self) -> "DSTApiConfig":
        return replace(
            self,
            install_dir=self.install_dir.expanduser().resolve(),
            klei_dir=self.klei_dir.expanduser().resolve(),
            steamcmd_dir=self.steamcmd_dir.expanduser().resolve(),
        )


def load_config(
    path: Path | None = None,
    overrides: dict[str, Any] | None = None,
    environ: Mapping[str, str] = os.environ,
) -> DSTApiConfig:
    config_path = (path or DEFAULT_CONFIG_PATH).expanduser()
    data: dict[str, Any] = {}
    if config_path.exists():
        with config_path.open("r", encoding="utf-8") as fp:
            loaded = json.load(fp)
        if not isinstance(loaded, dict):
            raise ValueError(f"config file must contain an object: {config_path}")
        data.update(loaded)

    data.update(_load_env_overrides(environ))

    if overrides:
        data.update({key: value for key, value in overrides.items() if value is not None})

    return _coerce_config(data).resolved()


def _load_env_overrides(environ: Mapping[str, str]) -> dict[str, str]:
    return {field: environ[env_name] for env_name, field in _ENV_TO_FIELD.items() if env_name in environ}


def _coerce_config(data: dict[str, Any]) -> DSTApiConfig:
    coerced = dict(data)
    allowed_fields = DSTApiConfig.__dataclass_fields__
    unknown_fields = set(coerced) - set(allowed_fields)
    if unknown_fields:
        unknown = ", ".join(sorted(unknown_fields))
        raise ValueError(f"unknown config field(s): {unknown}")
    if "install_dir" in coerced:
        coerced["install_dir"] = Path(coerced["install_dir"])
    if "klei_dir" in coerced:
        coerced["klei_dir"] = Path(coerced["klei_dir"])
    if "steamcmd_dir" in coerced:
        coerced["steamcmd_dir"] = Path(coerced["steamcmd_dir"])
    if "port" in coerced:
        coerced["port"] = _coerce_port(coerced["port"])
    if "auto_start_server" in coerced:
        coerced["auto_start_server"] = _coerce_bool(coerced["auto_start_server"], "auto_start_server")
    if "fix_server_workshop" in coerced:
        coerced["fix_server_workshop"] = _coerce_bool(coerced["fix_server_workshop"], "fix_server_workshop")
    if "setup_mods" in coerced:
        coerced["setup_mods"] = _coerce_bool(coerced["setup_mods"], "setup_mods")

    return DSTApiConfig(**coerced)


def _coerce_port(value: Any) -> int:
    try:
        port = int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"port must be an integer, got {value!r}") from exc
    if not 1 <= port <= 65535:
        raise ValueError("port must be between 1 and 65535")
    return port


def _coerce_bool(value: Any, field_name: str) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        normalized = value.strip().lower()
        if normalized in {"1", "true", "yes", "on"}:
            return True
        if normalized in {"0", "false", "no", "off"}:
            return False
    raise ValueError(f"{field_name} must be a boolean")
