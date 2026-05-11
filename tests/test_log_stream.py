from __future__ import annotations

import asyncio
import hashlib
from pathlib import Path

from dst_say_pal.log_stream import RawLogEventHub, RawLogLine, RawLogTailer, read_raw_log


def make_line(tmp_path: Path, line: str, *, source: str = "server_log", offset: int = 0) -> RawLogLine:
    encoded = f"{line}\n".encode("utf-8")
    return RawLogLine(
        source=source,
        path=str(tmp_path / f"{source}.txt"),
        offset=offset,
        next_offset=offset + len(encoded),
        line=line,
        line_hash=hashlib.sha256(line.encode("utf-8")).hexdigest(),
        detected_at=123.0,
    )


def test_read_raw_log_returns_complete_lines_with_metadata(tmp_path: Path) -> None:
    log_path = tmp_path / "server_log.txt"
    log_path.write_bytes(b"first\nsecond\n")

    response = read_raw_log(log_path, "server_log", detected_at=123.0)

    assert response.source == "server_log"
    assert response.path == str(log_path.resolve(strict=False))
    assert response.offset == 0
    assert response.next_offset == len(b"first\nsecond\n")
    assert response.truncated is False
    assert [line.line for line in response.lines] == ["first", "second"]
    assert [line.offset for line in response.lines] == [0, len(b"first\n")]
    assert [line.next_offset for line in response.lines] == [len(b"first\n"), len(b"first\nsecond\n")]
    assert response.lines[0].line_hash == hashlib.sha256(b"first").hexdigest()
    assert response.lines[0].detected_at == 123.0


def test_read_raw_log_resumes_from_offset_and_honors_limit(tmp_path: Path) -> None:
    log_path = tmp_path / "server_log.txt"
    log_path.write_bytes(b"first\nsecond\nthird\n")
    offset = len(b"first\n")

    response = read_raw_log(log_path, "server_log", offset=offset, limit=1)

    assert [line.line for line in response.lines] == ["second"]
    assert response.lines[0].offset == offset
    assert response.next_offset == len(b"first\nsecond\n")


def test_read_raw_log_holds_partial_trailing_line(tmp_path: Path) -> None:
    log_path = tmp_path / "server_log.txt"
    log_path.write_bytes(b"complete\npartial")

    response = read_raw_log(log_path, "server_log")

    assert [line.line for line in response.lines] == ["complete"]
    assert response.next_offset == len(b"complete\n")

    partial_response = read_raw_log(log_path, "server_log", offset=response.next_offset)
    assert partial_response.lines == []
    assert partial_response.next_offset == response.next_offset


def test_read_raw_log_resets_when_requested_offset_exceeds_file_size(tmp_path: Path) -> None:
    log_path = tmp_path / "server_log.txt"
    log_path.write_bytes(b"new\n")

    response = read_raw_log(log_path, "server_log", offset=99)

    assert response.truncated is True
    assert response.offset == 0
    assert response.next_offset == len(b"new\n")
    assert [line.line for line in response.lines] == ["new"]


def test_read_raw_log_missing_file_returns_empty_with_stable_offset(tmp_path: Path) -> None:
    log_path = tmp_path / "missing_server_log.txt"

    response = read_raw_log(log_path, "server_log", offset=42)

    assert response.lines == []
    assert response.offset == 42
    assert response.next_offset == 42
    assert response.truncated is False
    assert response.path == str(log_path.resolve(strict=False))


def test_raw_log_hub_broadcasts_to_multiple_source_filtered_subscribers(tmp_path: Path) -> None:
    async def run() -> None:
        hub = RawLogEventHub(default_queue_capacity=2)
        all_logs = hub.register()
        chat_only = hub.register(sources=("server_chat_log",))
        server_line = make_line(tmp_path, "server", source="server_log")
        chat_line = make_line(tmp_path, "chat", source="server_chat_log")

        hub.broadcast(server_line)
        hub.broadcast(chat_line)

        assert await asyncio.wait_for(all_logs.queue.get(), timeout=0.1) == server_line
        assert await asyncio.wait_for(all_logs.queue.get(), timeout=0.1) == chat_line
        assert await asyncio.wait_for(chat_only.queue.get(), timeout=0.1) == chat_line
        assert chat_only.queue.empty()

    asyncio.run(run())


def test_raw_log_hub_drops_oldest_for_slow_subscriber(tmp_path: Path) -> None:
    async def run() -> None:
        hub = RawLogEventHub(default_queue_capacity=1)
        slow = hub.register()
        fast = hub.register(capacity=3)
        first = make_line(tmp_path, "first", offset=0)
        second = make_line(tmp_path, "second", offset=len(b"first\n"))

        hub.broadcast(first)
        hub.broadcast(second)

        assert slow.dropped_count == 1
        assert await asyncio.wait_for(slow.queue.get(), timeout=0.1) == second
        assert await asyncio.wait_for(fast.queue.get(), timeout=0.1) == first
        assert await asyncio.wait_for(fast.queue.get(), timeout=0.1) == second

    asyncio.run(run())


def test_raw_log_tailer_starts_at_file_end_and_broadcasts_appended_complete_lines(tmp_path: Path) -> None:
    async def run() -> None:
        log_path = tmp_path / "server_log.txt"
        log_path.write_text("old\n", encoding="utf-8")
        hub = RawLogEventHub()
        subscriber = hub.register()
        tailer = RawLogTailer(log_path, "server_log", hub, poll_interval=0.01)

        await tailer.start()
        try:
            assert tailer.cursor == len(b"old\n")
            log_path.write_text("old\nnew\npartial", encoding="utf-8")
            tailer.poll_once()
            line = await asyncio.wait_for(subscriber.queue.get(), timeout=0.1)
            assert line.line == "new"
            assert line.offset == len(b"old\n")
            assert line.next_offset == len(b"old\nnew\n")
            assert subscriber.queue.empty()
        finally:
            await tailer.stop()

    asyncio.run(run())
