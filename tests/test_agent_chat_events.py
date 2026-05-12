from __future__ import annotations

from typing import Any

from dst_say_pal.agent.chat_events import CHAT_SYSTEM_SOURCE, RawChatLogClassifier
from dst_say_pal.agent.event_model import (
    CHAT_MESSAGE_EVENT,
    SYSTEM_CHAT_DEATH_EVENT,
    SYSTEM_CHAT_JOIN_EVENT,
    SYSTEM_CHAT_LEAVE_EVENT,
    SYSTEM_CHAT_SKIN_EVENT,
    SYSTEM_CHAT_UNCATEGORIZED_EVENT,
    TRUNCATION_MARKER,
)
from dst_say_pal.chat_stream import normalize_log_line, normalize_log_path, stable_event_id, stable_line_hash


CHAT_LOG_PATH = "/tmp/server_chat_log.txt"


def raw_chat_line(line: str, *, offset: int = 10, detected_at: float = 123.5) -> dict[str, Any]:
    encoded = line.encode("utf-8")
    return {
        "type": "log_line",
        "source": "server_chat_log",
        "path": CHAT_LOG_PATH,
        "offset": offset,
        "next_offset": offset + len(encoded) + 1,
        "line": line,
        "line_hash": f"hash-{offset}",
        "detected_at": detected_at,
    }


def expected_system_cursor(line: str, *, offset: int = 10) -> dict[str, Any]:
    normalized_line = normalize_log_line(line)
    return {
        "event_id": stable_event_id(CHAT_LOG_PATH, offset, normalized_line),
        "path": normalize_log_path(CHAT_LOG_PATH),
        "offset": offset,
        "line_hash": stable_line_hash(normalized_line),
        "next_offset": offset + len(line.encode("utf-8")) + 1,
    }


def test_raw_chat_log_classifier_preserves_player_chat_agent_event_shape() -> None:
    event = RawChatLogClassifier().classify(
        raw_chat_line("[00:00:01]: [Say] (KU_abc) Wendy: help please", offset=10)
    )

    assert event is not None
    assert event.type == CHAT_MESSAGE_EVENT
    assert event.source == "chat-triggered"
    assert event.created_at == 123.5
    assert event.player == "Wendy"
    assert event.cursor == {
        "event_id": event.event_id,
        "path": CHAT_LOG_PATH,
        "offset": 10,
        "next_offset": 56,
        "line_hash": "hash-10",
    }
    assert event.payload == {
        "message": "help please",
        "player": {"name": "Wendy", "userid": "KU_abc"},
        "chat_event_id": event.event_id,
    }


def test_raw_chat_log_classifier_classifies_join_announcement() -> None:
    line = "[00:01:30]: [Join Announcement] 東風谷夜喵"

    event = RawChatLogClassifier().classify(raw_chat_line(line))

    assert event is not None
    assert event.type == SYSTEM_CHAT_JOIN_EVENT
    assert event.source == CHAT_SYSTEM_SOURCE
    assert event.event_id == stable_event_id(CHAT_LOG_PATH, 10, normalize_log_line(line))
    assert event.subject == "東風谷夜喵"
    assert event.player == "東風谷夜喵"
    assert event.cursor == expected_system_cursor(line)
    assert event.payload == {
        "category": "join",
        "tag": "Join Announcement",
        "line": line,
        "player": {"name": "東風谷夜喵"},
    }


def test_raw_chat_log_classifier_classifies_join_announcement_with_suffix() -> None:
    line = "[00:01:30]: [Join Announcement] Wilson joined the game"

    event = RawChatLogClassifier().classify(raw_chat_line(line))

    assert event is not None
    assert event.type == SYSTEM_CHAT_JOIN_EVENT
    assert event.subject == "Wilson"
    assert event.player == "Wilson"
    assert event.payload["category"] == "join"
    assert event.payload["player"] == {"name": "Wilson"}


def test_raw_chat_log_classifier_classifies_leave_announcement() -> None:
    line = "[00:03:30]: [Leave Announcement] Wilson left the game"

    event = RawChatLogClassifier().classify(raw_chat_line(line))

    assert event is not None
    assert event.type == SYSTEM_CHAT_LEAVE_EVENT
    assert event.source == CHAT_SYSTEM_SOURCE
    assert event.subject == "Wilson"
    assert event.player == "Wilson"
    assert event.cursor == expected_system_cursor(line)
    assert event.payload == {
        "category": "leave",
        "tag": "Leave Announcement",
        "line": line,
        "player": {"name": "Wilson"},
    }


def test_raw_chat_log_classifier_classifies_death_announcement() -> None:
    line = "[00:26:47]: [Death Announcement] 東風谷夜喵 was killed by Pig Man. She became a spooky ghost!"

    event = RawChatLogClassifier().classify(raw_chat_line(line))

    assert event is not None
    assert event.type == SYSTEM_CHAT_DEATH_EVENT
    assert event.subject == "東風谷夜喵"
    assert event.player == "東風谷夜喵"
    assert event.cursor == expected_system_cursor(line)
    assert event.payload == {
        "category": "death",
        "tag": "Death Announcement",
        "line": line,
        "victim": {"name": "東風谷夜喵"},
        "cause": "Pig Man",
        "ghost_text": "She became a spooky ghost!",
    }


def test_raw_chat_log_classifier_classifies_skin_announcement() -> None:
    line = "[00:04:55]: [Skin Announcement] 東風谷夜喵 feet_warly_candyman"

    event = RawChatLogClassifier().classify(raw_chat_line(line))

    assert event is not None
    assert event.type == SYSTEM_CHAT_SKIN_EVENT
    assert event.subject == "東風谷夜喵"
    assert event.player == "東風谷夜喵"
    assert event.cursor == expected_system_cursor(line)
    assert event.payload == {
        "category": "skin",
        "tag": "Skin Announcement",
        "line": line,
        "player": {"name": "東風谷夜喵"},
        "skin_item": "feet_warly_candyman",
    }


def test_raw_chat_log_classifier_preserves_unicode_player_name_verbatim() -> None:
    player_name = "東風谷夜喵"
    line = f"[00:01:30]: [Join Announcement] {player_name}"

    event = RawChatLogClassifier().classify(raw_chat_line(line))

    assert event is not None
    assert event.type == SYSTEM_CHAT_JOIN_EVENT
    assert event.subject == player_name
    assert event.player == player_name
    assert event.payload["player"]["name"] == player_name
    assert "?" not in event.subject
    assert "\\u" not in event.subject


def test_raw_chat_log_classifier_keeps_unknown_bracket_tag_as_uncategorized() -> None:
    line = "[00:02:03]: [Shard Announcement] caves are open"

    event = RawChatLogClassifier().classify(raw_chat_line(line))

    assert event is not None
    assert event.type == SYSTEM_CHAT_UNCATEGORIZED_EVENT
    assert event.payload == {
        "category": "uncategorized",
        "tag": "Shard Announcement",
        "line": line,
        "source": expected_system_cursor(line),
    }


def test_raw_chat_log_classifier_keeps_empty_line_as_uncategorized() -> None:
    event = RawChatLogClassifier().classify(raw_chat_line("", offset=22))

    assert event is not None
    assert event.type == SYSTEM_CHAT_UNCATEGORIZED_EVENT
    assert event.cursor == expected_system_cursor("", offset=22)
    assert event.payload == {
        "category": "uncategorized",
        "tag": None,
        "line": "",
        "source": expected_system_cursor("", offset=22),
    }


def test_raw_chat_log_classifier_keeps_plain_unknown_line_as_uncategorized() -> None:
    line = "plain raw server chat log text"

    event = RawChatLogClassifier().classify(raw_chat_line(line))

    assert event is not None
    assert event.type == SYSTEM_CHAT_UNCATEGORIZED_EVENT
    assert event.payload == {
        "category": "uncategorized",
        "tag": None,
        "line": line,
        "source": expected_system_cursor(line),
    }


def test_raw_chat_log_classifier_system_event_id_is_stable_for_normalized_line() -> None:
    base = "[00:01:30]: [Join Announcement] 東風谷夜喵"
    with_whitespace = f"  {base}\r\n"

    first = RawChatLogClassifier().classify(raw_chat_line(base, offset=42))
    second = RawChatLogClassifier().classify(raw_chat_line(with_whitespace, offset=42))

    assert first is not None
    assert second is not None
    expected_event_id = stable_event_id(CHAT_LOG_PATH, 42, normalize_log_line(base))
    assert first.event_id == expected_event_id
    assert second.event_id == expected_event_id
    assert first.cursor["line_hash"] == stable_line_hash(normalize_log_line(base))
    assert second.cursor["line_hash"] == stable_line_hash(normalize_log_line(base))


def test_raw_chat_log_classifier_bounds_system_payload_line() -> None:
    line = "[00:02:03]: [Shard Announcement] " + ("x" * 800)

    event = RawChatLogClassifier().classify(raw_chat_line(line))

    assert event is not None
    assert event.type == SYSTEM_CHAT_UNCATEGORIZED_EVENT
    assert isinstance(event.payload["line"], str)
    assert event.payload["line"].endswith(TRUNCATION_MARKER)
    assert event.payload["source"] == expected_system_cursor(line)


def test_raw_chat_log_classifier_death_payload_allows_missing_cause_and_ghost_text() -> None:
    line = "[00:26:47]: [Death Announcement] 東風谷夜喵"

    event = RawChatLogClassifier().classify(raw_chat_line(line))

    assert event is not None
    assert event.type == SYSTEM_CHAT_DEATH_EVENT
    assert event.payload == {
        "category": "death",
        "tag": "Death Announcement",
        "line": line,
        "victim": {"name": "東風谷夜喵"},
    }
