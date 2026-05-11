from __future__ import annotations

import asyncio
from collections.abc import Iterable
from dataclasses import dataclass, field
import hashlib
import itertools
import logging
import time
from pathlib import Path
import threading
from typing import Literal

from pydantic import BaseModel, Field


logger = logging.getLogger(__name__)

RawLogSource = Literal["server_log", "server_chat_log"]


class RawLogLine(BaseModel):
    type: Literal["log_line"] = "log_line"
    source: RawLogSource
    path: str
    offset: int = Field(ge=0)
    next_offset: int = Field(ge=0)
    line: str
    line_hash: str
    detected_at: float


class RawLogReadResponse(BaseModel):
    source: RawLogSource
    path: str
    offset: int = Field(ge=0)
    next_offset: int = Field(ge=0)
    truncated: bool = False
    lines: list[RawLogLine]


@dataclass(slots=True)
class RawLogSubscriber:
    subscriber_id: str
    queue: asyncio.Queue[RawLogLine]
    capacity: int
    sources: frozenset[RawLogSource] | None = None
    dropped_count: int = 0
    failed_count: int = 0
    active: bool = True
    last_error: Exception | None = field(default=None, repr=False)


class RawLogEventHub:
    def __init__(self, default_queue_capacity: int = 100) -> None:
        if default_queue_capacity <= 0:
            raise ValueError("default_queue_capacity must be positive")
        self.default_queue_capacity = default_queue_capacity
        self._subscribers: dict[str, RawLogSubscriber] = {}
        self._ids = itertools.count(1)
        self._lock = threading.RLock()

    @property
    def subscriber_count(self) -> int:
        with self._lock:
            return len(self._subscribers)

    @property
    def subscribers(self) -> tuple[RawLogSubscriber, ...]:
        with self._lock:
            return tuple(self._subscribers.values())

    def register(
        self,
        *,
        capacity: int | None = None,
        sources: Iterable[RawLogSource] | None = None,
    ) -> RawLogSubscriber:
        queue_capacity = self.default_queue_capacity if capacity is None else capacity
        if queue_capacity <= 0:
            raise ValueError("subscriber queue capacity must be positive")

        source_filter = None if sources is None else frozenset(sources)
        subscriber = RawLogSubscriber(
            subscriber_id=f"raw_log_subscriber_{next(self._ids)}",
            queue=asyncio.Queue(maxsize=queue_capacity),
            capacity=queue_capacity,
            sources=source_filter,
        )
        with self._lock:
            self._subscribers[subscriber.subscriber_id] = subscriber
        logger.debug("Registered raw log subscriber %s", subscriber.subscriber_id)
        return subscriber

    def unregister(self, subscriber: RawLogSubscriber | str) -> bool:
        subscriber_id = subscriber if isinstance(subscriber, str) else subscriber.subscriber_id
        with self._lock:
            removed = self._subscribers.pop(subscriber_id, None)
        if removed is None:
            return False

        removed.active = False
        self._drain_queue(removed.queue)
        logger.debug("Unregistered raw log subscriber %s", removed.subscriber_id)
        return True

    def broadcast(self, line: RawLogLine) -> None:
        with self._lock:
            subscribers = tuple(self._subscribers.values())

        for subscriber in subscribers:
            self._deliver(subscriber, line)

    def _deliver(self, subscriber: RawLogSubscriber, line: RawLogLine) -> None:
        if not subscriber.active:
            return
        if subscriber.sources is not None and line.source not in subscriber.sources:
            return

        try:
            subscriber.queue.put_nowait(line)
            return
        except asyncio.QueueFull:
            self._drop_oldest(subscriber)
        except Exception as exc:  # pragma: no cover - defensive for custom queue failures
            subscriber.failed_count += 1
            subscriber.last_error = exc
            logger.warning(
                "Raw log delivery failed for subscriber %s: %s",
                subscriber.subscriber_id,
                exc,
            )
            return

        try:
            subscriber.queue.put_nowait(line)
        except Exception as exc:  # pragma: no cover - defensive for custom queue failures
            subscriber.failed_count += 1
            subscriber.last_error = exc
            logger.warning(
                "Raw log delivery failed after overflow handling for subscriber %s: %s",
                subscriber.subscriber_id,
                exc,
            )

    def _drop_oldest(self, subscriber: RawLogSubscriber) -> None:
        try:
            subscriber.queue.get_nowait()
            subscriber.dropped_count += 1
        except asyncio.QueueEmpty:
            return
        except Exception as exc:  # pragma: no cover - defensive for custom queue failures
            subscriber.failed_count += 1
            subscriber.last_error = exc
            logger.warning(
                "Raw log overflow handling failed for subscriber %s: %s",
                subscriber.subscriber_id,
                exc,
            )

    def _drain_queue(self, queue: asyncio.Queue[RawLogLine]) -> None:
        while True:
            try:
                queue.get_nowait()
            except asyncio.QueueEmpty:
                return


class RawLogTailer:
    def __init__(
        self,
        log_path: str | Path,
        source: RawLogSource,
        hub: RawLogEventHub,
        *,
        poll_interval: float = 1.0,
        read_limit: int = 1000,
    ) -> None:
        if poll_interval <= 0:
            raise ValueError("poll_interval must be positive")
        if read_limit <= 0:
            raise ValueError("read_limit must be positive")

        self.log_path = Path(log_path)
        self.source = source
        self.hub = hub
        self.cursor = 0
        self.poll_interval = poll_interval
        self.read_limit = read_limit
        self._stop_event: asyncio.Event | None = None
        self._task: asyncio.Task[None] | None = None

    @property
    def is_running(self) -> bool:
        return self._task is not None and not self._task.done()

    async def start(self, *, offset: int | None = None) -> None:
        if self.is_running:
            return

        self.cursor = self._current_file_size() if offset is None else offset
        self._stop_event = asyncio.Event()
        self._task = asyncio.create_task(self._run(), name=f"{self.source}-tailer")
        logger.info("Started raw log tailer for %s at offset %s", self.log_path, self.cursor)

    async def stop(self) -> None:
        task = self._task
        stop_event = self._stop_event
        if task is None:
            return

        if stop_event is not None:
            stop_event.set()
        await task
        self._task = None
        self._stop_event = None
        logger.info("Stopped raw log tailer for %s", self.log_path)

    async def _run(self) -> None:
        assert self._stop_event is not None

        while not self._stop_event.is_set():
            try:
                self.poll_once()
            except Exception:
                logger.exception("Raw log tailer poll failed for %s", self.log_path)
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=self.poll_interval)
            except asyncio.TimeoutError:
                pass

    def poll_once(self) -> None:
        response = read_raw_log(
            self.log_path,
            self.source,
            offset=self.cursor,
            limit=self.read_limit,
        )
        self.cursor = response.next_offset
        for line in response.lines:
            self.hub.broadcast(line)

    def _current_file_size(self) -> int:
        try:
            return self.log_path.stat().st_size
        except FileNotFoundError:
            return 0


def read_raw_log(
    path: str | Path,
    source: RawLogSource,
    *,
    offset: int = 0,
    limit: int = 200,
    detected_at: float | None = None,
) -> RawLogReadResponse:
    if offset < 0:
        raise ValueError("offset must be non-negative")
    if limit < 0:
        raise ValueError("limit must be non-negative")

    log_path = Path(path).expanduser().resolve(strict=False)
    if not log_path.exists():
        return RawLogReadResponse(
            source=source,
            path=str(log_path),
            offset=offset,
            next_offset=offset,
            truncated=False,
            lines=[],
        )

    size = log_path.stat().st_size
    truncated = offset > size
    read_offset = 0 if truncated else offset

    if limit == 0:
        return RawLogReadResponse(
            source=source,
            path=str(log_path),
            offset=read_offset,
            next_offset=read_offset,
            truncated=truncated,
            lines=[],
        )

    now = time.time() if detected_at is None else detected_at
    lines: list[RawLogLine] = []
    next_offset = read_offset

    with log_path.open("rb") as fp:
        fp.seek(read_offset)
        data = fp.read()

    cursor = read_offset
    for chunk in data.splitlines(keepends=True):
        complete = chunk.endswith(b"\n")
        if not complete:
            break

        raw_line = _strip_line_ending(chunk)
        line_next_offset = cursor + len(chunk)
        lines.append(
            RawLogLine(
                source=source,
                path=str(log_path),
                offset=cursor,
                next_offset=line_next_offset,
                line=raw_line.decode("utf-8", errors="replace"),
                line_hash=hashlib.sha256(raw_line).hexdigest(),
                detected_at=now,
            )
        )
        next_offset = line_next_offset
        cursor = line_next_offset
        if len(lines) >= limit:
            break

    return RawLogReadResponse(
        source=source,
        path=str(log_path),
        offset=read_offset,
        next_offset=next_offset,
        truncated=truncated,
        lines=lines,
    )


def _strip_line_ending(chunk: bytes) -> bytes:
    if chunk.endswith(b"\r\n"):
        return chunk[:-2]
    if chunk.endswith(b"\n"):
        return chunk[:-1]
    return chunk
