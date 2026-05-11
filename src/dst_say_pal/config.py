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
    f"{ENV_PREFIX}USE_CONSOLE_FLAG": "use_console_flag",
    f"{ENV_PREFIX}AUTO_START_SERVER": "auto_start_server",
}


@dataclass(frozen=True)
class DSTApiConfig:
    install_dir: Path = PROJECT_ROOT / "runtime" / "server"
    klei_dir: Path = PROJECT_ROOT / "runtime" / "data"
    cluster: str = "Cluster_1"
    shard: str = "Master"
    host: str = "127.0.0.1"
    port: int = 8765
    use_console_flag: bool = True
    auto_start_server: bool = True

    def resolved(self) -> "DSTApiConfig":
        return replace(
            self,
            install_dir=self.install_dir.expanduser().resolve(),
            klei_dir=self.klei_dir.expanduser().resolve(),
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
    if "install_dir" in coerced:
        coerced["install_dir"] = Path(coerced["install_dir"])
    if "klei_dir" in coerced:
        coerced["klei_dir"] = Path(coerced["klei_dir"])
    if "port" in coerced:
        coerced["port"] = _coerce_port(coerced["port"])
    if "use_console_flag" in coerced:
        coerced["use_console_flag"] = _coerce_bool(coerced["use_console_flag"], "use_console_flag")
    if "auto_start_server" in coerced:
        coerced["auto_start_server"] = _coerce_bool(coerced["auto_start_server"], "auto_start_server")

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
