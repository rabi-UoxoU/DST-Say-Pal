from __future__ import annotations

import asyncio
import ast
import logging
from pathlib import Path

import pytest

from dst_say_pal.chat_stream import (
    ChatEvent,
    ChatEventHub,
    ChatLogTailer,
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


def drain_events(subscriber) -> list[ChatEvent]:
    events = []
    while not subscriber.queue.empty():
        events.append(subscriber.queue.get_nowait())
    return events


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


def test_hub_registers_and_unregisters_subscribers(tmp_path: Path) -> None:
    hub = ChatEventHub(default_queue_capacity=2)
    subscriber = hub.register()

    hub.broadcast(make_event(tmp_path, "queued", 1))

    assert hub.subscriber_count == 1
    assert subscriber.capacity == 2
    assert subscriber.active is True
    assert subscriber.queue.qsize() == 1
    assert hub.unregister(subscriber) is True
    assert hub.subscriber_count == 0
    assert subscriber.active is False
    assert subscriber.queue.empty()
    assert hub.unregister(subscriber) is False


def test_hub_uses_configured_subscriber_capacity() -> None:
    hub = ChatEventHub(default_queue_capacity=3)

    default_subscriber = hub.register()
    custom_subscriber = hub.register(capacity=5)

    assert default_subscriber.capacity == 3
    assert default_subscriber.queue.maxsize == 3
    assert custom_subscriber.capacity == 5
    assert custom_subscriber.queue.maxsize == 5


def test_hub_broadcasts_to_multiple_subscribers_in_order(tmp_path: Path) -> None:
    hub = ChatEventHub(default_queue_capacity=4)
    first = hub.register()
    second = hub.register()
    events = [make_event(tmp_path, f"message {index}", index) for index in range(3)]

    for event in events:
        hub.broadcast(event)

    assert drain_events(first) == events
    assert drain_events(second) == events
    assert first.dropped_count == 0
    assert second.dropped_count == 0


def test_hub_drops_oldest_pending_event_when_subscriber_queue_overflows(tmp_path: Path) -> None:
    hub = ChatEventHub(default_queue_capacity=2)
    subscriber = hub.register()
    events = [make_event(tmp_path, f"message {index}", index) for index in range(4)]

    for event in events:
        hub.broadcast(event)

    assert drain_events(subscriber) == events[-2:]
    assert subscriber.dropped_count == 2


def test_hub_isolates_full_and_failing_subscribers(tmp_path: Path) -> None:
    class FailingQueue:
        def put_nowait(self, _event: ChatEvent) -> None:
            raise RuntimeError("queue failed")

    hub = ChatEventHub(default_queue_capacity=1)
    slow = hub.register()
    failing = hub.register()
    healthy = hub.register(capacity=2)
    failing.queue = FailingQueue()
    first = make_event(tmp_path, "first", 1)
    second = make_event(tmp_path, "second", 2)

    hub.broadcast(first)
    hub.broadcast(second)

    assert drain_events(slow) == [second]
    assert slow.dropped_count == 1
    assert failing.failed_count == 2
    assert isinstance(failing.last_error, RuntimeError)
    assert drain_events(healthy) == [first, second]
    assert healthy.dropped_count == 0


def test_tailer_starts_at_current_file_end_without_replaying_history(tmp_path: Path) -> None:
    async def run() -> None:
        log_path = tmp_path / "server_chat_log.txt"
        log_path.write_text("[00:00:01]: [Say] Wilson: historical\n", encoding="utf-8")
        hub = ChatEventHub()
        subscriber = hub.register()
        tailer = ChatLogTailer(log_path, ChatMessageParser(), hub, poll_interval=0.01)

        await tailer.start()
        await asyncio.sleep(0.02)
        await tailer.stop()

        assert subscriber.queue.empty()
        assert tailer.cursor == log_path.stat().st_size
        assert tailer.is_running is False

    asyncio.run(run())


def test_tailer_reads_appended_lines_with_offsets(tmp_path: Path) -> None:
    log_path = tmp_path / "server_chat_log.txt"
    prefix = "[00:00:01]: starting server\n"
    log_path.write_text(prefix, encoding="utf-8")
    hub = ChatEventHub()
    subscriber = hub.register()
    tailer = ChatLogTailer(log_path, ChatMessageParser(), hub)
    tailer.cursor = log_path.stat().st_size
    first_offset = tailer.cursor
    first_line = "[00:00:02]: [Say] Wilson: first\n"
    second_offset = first_offset + len(first_line.encode("utf-8"))
    second_line = "[00:00:03]: [Say] (KU_abc123) Wendy: second\n"

    with log_path.open("a", encoding="utf-8") as log_file:
        log_file.write(first_line)
        log_file.write(second_line)

    tailer.poll_once()

    events = drain_events(subscriber)
    assert [event.message for event in events] == ["first", "second"]
    assert [event.source.offset for event in events] == [first_offset, second_offset]
    assert tailer.cursor == log_path.stat().st_size


def test_tailer_waits_for_complete_line_before_advancing_cursor(tmp_path: Path) -> None:
    log_path = tmp_path / "server_chat_log.txt"
    log_path.write_text("", encoding="utf-8")
    hub = ChatEventHub()
    subscriber = hub.register()
    tailer = ChatLogTailer(log_path, ChatMessageParser(), hub)

    partial = "[00:02:03]: [Say] (KU_jFYfgH7U) 東風谷夜喵: "
    log_path.write_text(partial, encoding="utf-8")
    tailer.poll_once()

    assert subscriber.queue.empty()
    assert tailer.cursor == 0

    log_path.write_text(partial + "好饿啊\n", encoding="utf-8")
    tailer.poll_once()

    event = subscriber.queue.get_nowait()
    assert event.message == "好饿啊"
    assert event.player is not None
    assert event.player.name == "東風谷夜喵"
    assert event.source.offset == 0
    assert tailer.cursor == log_path.stat().st_size


def test_tailer_keeps_running_when_file_is_missing_then_reads_created_file(tmp_path: Path) -> None:
    async def run() -> None:
        log_path = tmp_path / "missing" / "server_chat_log.txt"
        hub = ChatEventHub()
        subscriber = hub.register()
        tailer = ChatLogTailer(log_path, ChatMessageParser(), hub, poll_interval=0.01)

        await tailer.start()
        await asyncio.sleep(0.02)
        assert tailer.is_running is True
        assert subscriber.queue.empty()

        log_path.parent.mkdir()
        log_path.write_text("[00:00:01]: [Say] Wilson: created later\n", encoding="utf-8")
        event = await asyncio.wait_for(subscriber.queue.get(), timeout=0.5)
        await tailer.stop()

        assert event.message == "created later"
        assert event.source.offset == 0

    asyncio.run(run())


def test_tailer_background_loop_recovers_after_internal_exception(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    class FailingOnceTailer(ChatLogTailer):
        def __init__(self, *args, **kwargs) -> None:
            super().__init__(*args, **kwargs)
            self.fail_next_poll = True

        def poll_once(self) -> None:
            if self.fail_next_poll:
                self.fail_next_poll = False
                raise RuntimeError("temporary poll failure")
            super().poll_once()

    async def run() -> None:
        log_path = tmp_path / "server_chat_log.txt"
        log_path.write_text("", encoding="utf-8")
        hub = ChatEventHub()
        subscriber = hub.register()
        tailer = FailingOnceTailer(log_path, ChatMessageParser(), hub, poll_interval=0.01)
        caplog.set_level(logging.ERROR, logger="dst_say_pal.chat_stream")

        await tailer.start()
        await asyncio.sleep(0.03)
        assert tailer.is_running is True

        log_path.write_text("[00:00:01]: [Say] Wilson: recovered\n", encoding="utf-8")
        event = await asyncio.wait_for(subscriber.queue.get(), timeout=0.5)
        await tailer.stop()

        assert event.message == "recovered"

    asyncio.run(run())
    assert "Chat log tailer poll failed" in caplog.text
    assert "temporary poll failure" in caplog.text


def test_tailer_logs_parser_exception_and_continues_to_next_line(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    class FailingFirstParser(ChatMessageParser):
        def __init__(self) -> None:
            self.calls = 0

        def parse(self, line, log_path, offset, detected_at=None):
            self.calls += 1
            if self.calls == 1:
                raise ValueError("parser failed")
            return super().parse(line, log_path, offset, detected_at)

    log_path = tmp_path / "server_chat_log.txt"
    first_line = "[00:00:01]: [Say] Wilson: lost to parser error\n"
    second_line = "[00:00:02]: [Say] Wendy: still parsed\n"
    log_path.write_text(first_line + second_line, encoding="utf-8")
    hub = ChatEventHub()
    subscriber = hub.register()
    tailer = ChatLogTailer(log_path, FailingFirstParser(), hub)
    caplog.set_level(logging.ERROR, logger="dst_say_pal.chat_stream")

    tailer.poll_once()

    events = drain_events(subscriber)
    assert [event.message for event in events] == ["still parsed"]
    assert tailer.cursor == log_path.stat().st_size
    assert "Chat log parser failed" in caplog.text
    assert "parser failed" in caplog.text


def test_tailer_resets_cursor_after_truncation_or_rotation(tmp_path: Path) -> None:
    log_path = tmp_path / "server_chat_log.txt"
    original = "[00:00:01]: [Say] Wilson: original line that is longer\n"
    log_path.write_text(original, encoding="utf-8")
    hub = ChatEventHub()
    subscriber = hub.register()
    tailer = ChatLogTailer(log_path, ChatMessageParser(), hub)
    tailer.cursor = log_path.stat().st_size

    log_path.write_text("[00:00:02]: [Say] Wendy: new\n", encoding="utf-8")
    tailer.poll_once()

    events = drain_events(subscriber)
    assert [event.message for event in events] == ["new"]
    assert events[0].source.offset == 0
    assert tailer.cursor == log_path.stat().st_size


def test_tailer_suppresses_duplicate_event_ids(tmp_path: Path) -> None:
    log_path = tmp_path / "server_chat_log.txt"
    line = "[00:00:01]: [Say] Wilson: duplicate\n"
    log_path.write_text(line, encoding="utf-8")
    hub = ChatEventHub()
    subscriber = hub.register()
    tailer = ChatLogTailer(log_path, ChatMessageParser(), hub)

    tailer.poll_once()
    tailer.cursor = 0
    tailer.poll_once()

    events = drain_events(subscriber)
    assert [event.message for event in events] == ["duplicate"]


def test_tailer_seen_event_ids_are_bounded(tmp_path: Path) -> None:
    log_path = tmp_path / "server_chat_log.txt"
    hub = ChatEventHub()
    subscriber = hub.register()
    tailer = ChatLogTailer(log_path, ChatMessageParser(), hub, max_seen_event_ids=1)
    first_line = "[00:00:01]: [Say] Wilson: first\n"
    second_line = "[00:00:02]: [Say] Wilson: second\n"
    log_path.write_text(first_line + second_line, encoding="utf-8")

    tailer.poll_once()
    tailer.cursor = 0
    log_path.write_text(first_line, encoding="utf-8")
    tailer.poll_once()

    events = drain_events(subscriber)
    assert [event.message for event in events] == ["first", "second", "first"]


def test_tailer_stop_cleans_up_background_task(tmp_path: Path) -> None:
    async def run() -> None:
        log_path = tmp_path / "server_chat_log.txt"
        log_path.write_text("", encoding="utf-8")
        hub = ChatEventHub()
        subscriber = hub.register()
        tailer = ChatLogTailer(log_path, ChatMessageParser(), hub, poll_interval=0.01)

        await tailer.start()
        assert tailer.is_running is True
        await tailer.stop()

        log_path.write_text("[00:00:01]: [Say] Wilson: after stop\n", encoding="utf-8")
        await asyncio.sleep(0.02)
        assert tailer.is_running is False
        assert subscriber.queue.empty()

    asyncio.run(run())
