from __future__ import annotations

import math
import re
from dataclasses import dataclass
from typing import Any, Literal


CompletionStrategy = Literal[
    "marker_only",
    "marker_with_health",
    "value_result",
    "world_reload",
    "world_regenerate",
    "process_exit",
]


_IDENTIFIER_RE = re.compile(r"^[A-Za-z0-9_.-]{1,128}$")


@dataclass(frozen=True)
class ConsoleCommand:
    name: str
    console_function: str
    risk: str
    changes_world: bool
    default_timeout: float
    completion_strategy: CompletionStrategy


COMMANDS: dict[str, ConsoleCommand] = {
    "announce": ConsoleCommand("announce", "c_announce", "low", False, 10.0, "marker_only"),
    "save": ConsoleCommand("save", "c_save", "medium", True, 30.0, "marker_with_health"),
    "rollback": ConsoleCommand("rollback", "c_rollback", "high", True, 180.0, "world_reload"),
    "reset": ConsoleCommand("reset", "c_reset", "high", True, 180.0, "world_reload"),
    "regenerate-world": ConsoleCommand(
        "regenerate-world", "c_regenerateworld", "critical", True, 360.0, "world_regenerate"
    ),
    "stop": ConsoleCommand("stop", "c_shutdown", "medium", True, 300.0, "process_exit"),
    "skip": ConsoleCommand("skip", "c_skip", "high", True, 60.0, "marker_with_health"),
    "gather-players": ConsoleCommand("gather-players", "c_gatherplayers", "medium", True, 15.0, "marker_with_health"),
    "count-prefabs": ConsoleCommand("count-prefabs", "c_countprefabs", "low", False, 15.0, "value_result"),
    "count-tagged": ConsoleCommand("count-tagged", "c_counttagged", "low", False, 15.0, "value_result"),
}


def lua_string(value: str) -> str:
    escaped: list[str] = ['"']
    for char in value:
        code = ord(char)
        if char == "\\":
            escaped.append("\\\\")
        elif char == '"':
            escaped.append('\\"')
        elif char == "\n":
            escaped.append("\\n")
        elif char == "\r":
            escaped.append("\\r")
        elif char == "\t":
            escaped.append("\\t")
        elif code < 32 or code == 127:
            escaped.append(f"\\{code:03d}")
        else:
            escaped.append(char)
    escaped.append('"')
    return "".join(escaped)


def lua_bool(value: bool) -> str:
    return "true" if value else "false"


def lua_optional_string(value: str | None) -> str:
    return "nil" if value is None else lua_string(value)


def validate_identifier(value: str, field_name: str) -> str:
    if not _IDENTIFIER_RE.fullmatch(value):
        raise ValueError(f"{field_name} must be 1-128 chars of A-Z, a-z, 0-9, underscore, dot, or dash")
    return value


def validate_positive_number(value: float, field_name: str) -> float:
    number = float(value)
    if not math.isfinite(number) or number <= 0:
        raise ValueError(f"{field_name} must be a positive finite number")
    return number


def validate_nonnegative_int(value: int, field_name: str) -> int:
    number = int(value)
    if number < 0:
        raise ValueError(f"{field_name} must be greater than or equal to 0")
    return number


def build_announce(message: str, interval: float | None = None, category: str | None = None) -> str:
    if len(message) > 500:
        raise ValueError("message must be 500 characters or fewer")
    if interval is not None:
        validate_positive_number(interval, "interval")
    if category is not None:
        validate_identifier(category, "category")
    args = [lua_string(message)]
    if interval is not None or category is not None:
        args.append("nil" if interval is None else repr(float(interval)))
    if category is not None:
        args.append(lua_string(category))
    return f"c_announce({', '.join(args)})"


def build_save() -> str:
    return "c_save()"


def build_rollback(days: int) -> str:
    return f"c_rollback({validate_nonnegative_int(days, 'days')})"


def build_reset() -> str:
    return "c_reset()"


def build_regenerate_world() -> str:
    return "c_regenerateworld()"


def build_shutdown(save: bool = True) -> str:
    return f"c_shutdown({lua_bool(save)})"


def build_skip(days: float) -> str:
    return f"c_skip({validate_positive_number(days, 'days')!r})"


def build_gather_players() -> str:
    return "c_gatherplayers()"


def build_count_prefabs(prefab: str) -> str:
    validate_identifier(prefab, "prefab")
    return f"__api_result = c_countprefabs({lua_string(prefab)}, false)"


def build_count_tagged(tag: str) -> str:
    validate_identifier(tag, "tag")
    return f"__api_result = c_counttagged({lua_string(tag)}, false)"


def build_command(command: str, params: dict[str, Any]) -> str:
    if command == "announce":
        return build_announce(
            message=str(params.get("message", "")),
            interval=params.get("interval"),
            category=params.get("category"),
        )
    if command == "save":
        return build_save()
    if command == "rollback":
        return build_rollback(int(params.get("days", 1)))
    if command == "reset":
        return build_reset()
    if command == "regenerate-world":
        return build_regenerate_world()
    if command == "stop":
        return build_shutdown(bool(params.get("save", True)))
    if command == "skip":
        return build_skip(float(params.get("days", 1)))
    if command == "gather-players":
        return build_gather_players()
    if command == "count-prefabs":
        return build_count_prefabs(str(params["prefab"]))
    if command == "count-tagged":
        return build_count_tagged(str(params["tag"]))
    raise ValueError(f"unknown command: {command}")
