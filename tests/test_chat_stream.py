from __future__ import annotations

import ast
from pathlib import Path

import pytest

from dst_say_pal.chat_stream import (
    ChatEvent,
    ChatMessageParser,
    normalize_log_line,
    stable_event_id,
    stable_line_hash,
)


def parse(line: str, log_path: Path, offset: int = 100):
    return ChatMessageParser().parse(line, log_path, offset, detected_at=1234.5)


def make_event(tmp_path: Path, message: str, offset: int) -> ChatEvent:
    event = parse(f"[00:12:34]: [Say] Wilson: {message}", tmp_path / "server_chat_log.txt", offset)
    assert event is not None
    return event


def test_chat_stream_module_does_not_use_console_control_paths() -> None:
    source_path = Path(__file__).parents[1] / "src" / "dst_say_pal" / "chat_stream.py"
    tree = ast.parse(source_path.read_text(encoding="utf-8"))

    forbidden_names = {"DSTManager", "build_command", "COMMANDS"}
    forbidden_attribute_calls = {"send_lua", "write", "writelines"}
    forbidden_imports = {"dst_say_pal.runtime", "dst_say_pal.commands"}
    seen_names = {node.id for node in ast.walk(tree) if isinstance(node, ast.Name)}
    seen_attribute_calls = {
        node.func.attr
        for node in ast.walk(tree)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
    }
    seen_imports = {
        alias.name
        for node in ast.walk(tree)
        if isinstance(node, ast.Import)
        for alias in node.names
    }
    seen_imports.update(
        node.module
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom) and node.module is not None
    )

    assert seen_names.isdisjoint(forbidden_names)
    assert seen_attribute_calls.isdisjoint(forbidden_attribute_calls)
    assert seen_imports.isdisjoint(forbidden_imports)


def test_chat_tailer_does_not_reference_runtime_log_cursor() -> None:
    source_path = Path(__file__).parents[1] / "src" / "dst_say_pal" / "chat_stream.py"
    tree = ast.parse(source_path.read_text(encoding="utf-8"))

    seen_names = {node.id for node in ast.walk(tree) if isinstance(node, ast.Name)}
    seen_attributes = {node.attr for node in ast.walk(tree) if isinstance(node, ast.Attribute)}

    assert "DSTRuntime" not in seen_names
    assert "log_cursor" not in seen_attributes


def test_parser_recognizes_chat_with_player_name_and_userid(tmp_path: Path) -> None:
    log_path = tmp_path / "server_chat_log.txt"

    event = parse("[00:12:34]: [Say] (KU_abc123) Wendy: hello from caves\n", log_path, 42)

    assert event is not None
    assert event.type == "chat"
    assert event.message == "hello from caves"
    assert event.detected_at == 1234.5
    assert event.player is not None
    assert event.player.name == "Wendy"
    assert event.player.userid == "KU_abc123"
    assert event.source.kind == "server_chat_log"
    assert event.source.path == str(log_path.resolve())
    assert event.source.offset == 42
    assert event.source.line_hash == stable_line_hash("[00:12:34]: [Say] (KU_abc123) Wendy: hello from caves")
    assert event.event_id == stable_event_id(log_path, 42, "[00:12:34]: [Say] (KU_abc123) Wendy: hello from caves")


def test_parser_recognizes_real_unicode_dst_chat_sample(tmp_path: Path) -> None:
    event = parse("[00:02:03]: [Say] (KU_jFYfgH7U) 東風谷夜喵: 好饿啊", tmp_path / "server_chat_log.txt")

    assert event is not None
    assert event.message == "好饿啊"
    assert event.player is not None
    assert event.player.name == "東風谷夜喵"
    assert event.player.userid == "KU_jFYfgH7U"


def test_parser_recognizes_chat_with_player_name_only(tmp_path: Path) -> None:
    event = parse("[00:12:34]: [Say] Wilson: message: with colon", tmp_path / "server_chat_log.txt")

    assert event is not None
    assert event.message == "message: with colon"
    assert event.player is not None
    assert event.player.name == "Wilson"
    assert event.player.userid is None


def test_parser_allows_missing_player_identity(tmp_path: Path) -> None:
    event = parse("[00:12:34]: [Say] hello without identity", tmp_path / "server_chat_log.txt")

    assert event is not None
    assert event.message == "hello without identity"
    assert event.player is None


@pytest.mark.parametrize(
    "line",
    [
        "[00:00:01]: __API_BEGIN__|api_123|status",
        "[00:00:01]: __API_RESULT__|api_123|{}",
        "[00:00:01]: __API_RETURN__|api_123|true|nil",
        "[00:00:01]: __API_HEALTH__|ready",
        "[00:00:01]: __API_READY__|ready",
        "[00:00:01]: Shutting down",
        "[00:00:01]: Registering master server in US lobby",
        "[00:00:01]: ModIndex: Load sequence finished",
        "[00:00:01]: Client authenticated: KU_abc123",
        "[00:00:01]: [Join Announcement] Wilson joined the game",
        "c_announce('hello')",
        "TheNet:Announce('hello')",
        "true",
    ],
)
def test_parser_filters_non_chat_lines(tmp_path: Path, line: str) -> None:
    assert parse(line, tmp_path / "server_chat_log.txt") is None


@pytest.mark.parametrize(
    "line",
    [
        "Traceback (most recent call last):",
        '  File "/tmp/app.py", line 1, in <module>',
        "RuntimeError: internal server error",
        "[00:00:01]: Registering master server in US lobby",
    ],
)
def test_parser_does_not_emit_raw_diagnostics_as_chat_events(tmp_path: Path, line: str) -> None:
    assert parse(line, tmp_path / "server_chat_log.txt") is None


def test_event_id_is_stable_for_same_path_offset_and_normalized_line(tmp_path: Path) -> None:
    log_path = tmp_path / "server_chat_log.txt"
    parser = ChatMessageParser()

    first = parser.parse("[00:12:34]: [Say] (KU_abc123) Wendy: hello\n", log_path, 5, detected_at=1.0)
    second = parser.parse("  [00:12:34]: [Say] (KU_abc123) Wendy: hello\r\n", log_path, 5, detected_at=2.0)

    assert first is not None
    assert second is not None
    assert first.event_id == second.event_id
    assert first.source.line_hash == second.source.line_hash


def test_event_id_changes_when_offset_or_line_changes(tmp_path: Path) -> None:
    log_path = tmp_path / "server_chat_log.txt"
    parser = ChatMessageParser()

    base = parser.parse("[00:12:34]: [Say] (KU_abc123) Wendy: hello", log_path, 5, detected_at=1.0)
    different_offset = parser.parse("[00:12:34]: [Say] (KU_abc123) Wendy: hello", log_path, 6, detected_at=1.0)
    different_line = parser.parse("[00:12:34]: [Say] (KU_abc123) Wendy: hello!", log_path, 5, detected_at=1.0)

    assert base is not None
    assert different_offset is not None
    assert different_line is not None
    assert base.event_id != different_offset.event_id
    assert base.event_id != different_line.event_id
    assert base.source.line_hash == different_offset.source.line_hash
    assert base.source.line_hash != different_line.source.line_hash


def test_normalize_log_line_strips_line_endings_and_outer_space() -> None:
    assert normalize_log_line("  [00:12:34]: [Say] Wilson: hi\r\n") == "[00:12:34]: [Say] Wilson: hi"


def test_negative_offset_is_rejected(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="offset"):
        parse("[00:12:34]: [Say] Wilson: hi", tmp_path / "server_chat_log.txt", offset=-1)
