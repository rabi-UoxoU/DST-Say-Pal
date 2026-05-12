from __future__ import annotations

import asyncio
from collections import deque
import hashlib
import itertools
import logging
import re
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, Field


logger = logging.getLogger(__name__)


class ChatPlayer(BaseModel):
    name: str | None = None
    userid: str | None = None


class ChatEventSource(BaseModel):
    kind: Literal["server_chat_log"] = "server_chat_log"
    path: str
    offset: int = Field(ge=0)
    line_hash: str


class ChatEvent(BaseModel):
    type: Literal["chat"] = "chat"
    event_id: str
    message: str
    detected_at: float
    source: ChatEventSource
    player: ChatPlayer | None = None


@dataclass(slots=True)
class ChatEventSubscriber:
    subscriber_id: str
    queue: asyncio.Queue[ChatEvent]
    capacity: int
    dropped_count: int = 0
    failed_count: int = 0
    active: bool = True
    last_error: Exception | None = field(default=None, repr=False)


class ChatEventHub:
    def __init__(self, default_queue_capacity: int = 100) -> None:
        if default_queue_capacity <= 0:
            raise ValueError("default_queue_capacity must be positive")
        self.default_queue_capacity = default_queue_capacity
        self._subscribers: dict[str, ChatEventSubscriber] = {}
        self._ids = itertools.count(1)
        self._lock = threading.RLock()

    @property
    def subscriber_count(self) -> int:
        with self._lock:
            return len(self._subscribers)

    @property
    def subscribers(self) -> tuple[ChatEventSubscriber, ...]:
        with self._lock:
            return tuple(self._subscribers.values())

    def register(self, capacity: int | None = None) -> ChatEventSubscriber:
        queue_capacity = self.default_queue_capacity if capacity is None else capacity
        if queue_capacity <= 0:
            raise ValueError("subscriber queue capacity must be positive")

        subscriber = ChatEventSubscriber(
            subscriber_id=f"chat_subscriber_{next(self._ids)}",
            queue=asyncio.Queue(maxsize=queue_capacity),
            capacity=queue_capacity,
        )
        with self._lock:
            self._subscribers[subscriber.subscriber_id] = subscriber
        logger.debug("Registered chat event subscriber %s", subscriber.subscriber_id)
        return subscriber

    def unregister(self, subscriber: ChatEventSubscriber | str) -> bool:
        subscriber_id = subscriber if isinstance(subscriber, str) else subscriber.subscriber_id
        with self._lock:
            removed = self._subscribers.pop(subscriber_id, None)
        if removed is None:
            return False

        removed.active = False
        self._drain_queue(removed.queue)
        logger.debug("Unregistered chat event subscriber %s", removed.subscriber_id)
        return True

    def broadcast(self, event: ChatEvent) -> None:
        with self._lock:
            subscribers = tuple(self._subscribers.values())

        for subscriber in subscribers:
            self._deliver(subscriber, event)

    def _deliver(self, subscriber: ChatEventSubscriber, event: ChatEvent) -> None:
        if not subscriber.active:
            return

        try:
            subscriber.queue.put_nowait(event)
            return
        except asyncio.QueueFull:
            self._drop_oldest(subscriber)
        except Exception as exc:  # pragma: no cover - defensive for custom queue failures
            subscriber.failed_count += 1
            subscriber.last_error = exc
            logger.warning(
                "Chat event delivery failed for subscriber %s: %s",
                subscriber.subscriber_id,
                exc,
            )
            return

        try:
            subscriber.queue.put_nowait(event)
        except Exception as exc:  # pragma: no cover - defensive for custom queue failures
            subscriber.failed_count += 1
            subscriber.last_error = exc
            logger.warning(
                "Chat event delivery failed after overflow handling for subscriber %s: %s",
                subscriber.subscriber_id,
                exc,
            )

    def _drop_oldest(self, subscriber: ChatEventSubscriber) -> None:
        try:
            subscriber.queue.get_nowait()
            subscriber.dropped_count += 1
        except asyncio.QueueEmpty:
            return
        except Exception as exc:  # pragma: no cover - defensive for custom queue failures
            subscriber.failed_count += 1
            subscriber.last_error = exc
            logger.warning(
                "Chat event overflow handling failed for subscriber %s: %s",
                subscriber.subscriber_id,
                exc,
            )

    def _drain_queue(self, queue: asyncio.Queue[ChatEvent]) -> None:
        while True:
            try:
                queue.get_nowait()
            except asyncio.QueueEmpty:
                return


class ChatLogTailer:
    def __init__(
        self,
        log_path: str | Path,
        parser: ChatMessageParser,
        hub: ChatEventHub,
        poll_interval: float = 1.0,
        max_seen_event_ids: int = 1000,
    ) -> None:
        if poll_interval <= 0:
            raise ValueError("poll_interval must be positive")
        if max_seen_event_ids <= 0:
            raise ValueError("max_seen_event_ids must be positive")

        self.log_path = Path(log_path)
        self.parser = parser
        self.hub = hub
        self.cursor = 0
        self.poll_interval = poll_interval
        self._max_seen_event_ids = max_seen_event_ids
        self._seen_event_ids: set[str] = set()
        self._seen_event_order: deque[str] = deque()
        self._stop_event: asyncio.Event | None = None
        self._task: asyncio.Task[None] | None = None

    @property
    def is_running(self) -> bool:
        return self._task is not None and not self._task.done()

    async def start(self) -> None:
        if self.is_running:
            return

        self.cursor = self._current_file_size()
        self._stop_event = asyncio.Event()
        self._task = asyncio.create_task(self._run(), name="chat-log-tailer")
        logger.info("Started chat log tailer for %s at offset %s", self.log_path, self.cursor)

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
        logger.info("Stopped chat log tailer for %s", self.log_path)

    async def _run(self) -> None:
        assert self._stop_event is not None

        while not self._stop_event.is_set():
            try:
                self.poll_once()
            except Exception:
                logger.exception("Chat log tailer poll failed for %s", self.log_path)
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=self.poll_interval)
            except asyncio.TimeoutError:
                pass

    def poll_once(self) -> None:
        try:
            size = self.log_path.stat().st_size
        except FileNotFoundError:
            logger.debug("Chat log file is not available yet: %s", self.log_path)
            return

        if size < self.cursor:
            logger.info(
                "Chat log size moved behind cursor for %s; resetting offset from %s to 0",
                self.log_path,
                self.cursor,
            )
            self.cursor = 0
        if size == self.cursor:
            return

        with self.log_path.open("rb") as log_file:
            log_file.seek(self.cursor)
            data = log_file.read(size - self.cursor)

        offset = self.cursor
        for raw_line in data.splitlines(keepends=True):
            if not raw_line.endswith((b"\n", b"\r")):
                break
            line = raw_line.decode("utf-8", errors="replace")
            try:
                event = self.parser.parse(line, self.log_path, offset)
            except Exception:
                logger.exception("Chat log parser failed at %s offset %s", self.log_path, offset)
                offset += len(raw_line)
                continue

            if event is not None and self._mark_seen(event.event_id):
                try:
                    self.hub.broadcast(event)
                except Exception:
                    logger.exception(
                        "Chat event broadcast failed for %s at offset %s",
                        self.log_path,
                        offset,
                    )
            offset += len(raw_line)

        self.cursor = offset

    def _current_file_size(self) -> int:
        try:
            return self.log_path.stat().st_size
        except FileNotFoundError:
            return 0

    def _mark_seen(self, event_id: str) -> bool:
        if event_id in self._seen_event_ids:
            return False

        self._seen_event_ids.add(event_id)
        self._seen_event_order.append(event_id)
        while len(self._seen_event_order) > self._max_seen_event_ids:
            expired = self._seen_event_order.popleft()
            self._seen_event_ids.discard(expired)
        return True


_API_MARKER_RE = re.compile(r"__API_[A-Z_]*__")
_TIMESTAMP_PREFIX_RE = re.compile(r"^\[[^\]]+\]:\s*")
_CHAT_TAGS = r"(?:Say|Whisper|Team\s+Say|TeamSay)"
_USERID_RE = r"(?P<userid>[A-Z]{2}_[A-Za-z0-9_-]+)"

_CHAT_PATTERNS = (
    re.compile(
        rf"^(?:\[[^\]]+\]:\s*)?\[{_CHAT_TAGS}\]\s*"
        rf"\({_USERID_RE}\)\s*(?P<name>[^:]+?)\s*:\s*(?P<message>.+)$",
        re.IGNORECASE,
    ),
    re.compile(
        rf"^(?:\[[^\]]+\]:\s*)?\[{_CHAT_TAGS}\]\s*"
        rf"(?P<name>[^:()\[\]]+?)\s*:\s*(?P<message>.+)$",
        re.IGNORECASE,
    ),
    re.compile(
        rf"^(?:\[[^\]]+\]:\s*)?\[{_CHAT_TAGS}\]\s*(?P<message>.+)$",
        re.IGNORECASE,
    ),
)

_NON_CHAT_PATTERNS = tuple(
    re.compile(pattern, re.IGNORECASE)
    for pattern in (
        r"^\[[^\]]+\]:\s*$",
        r"^\[[^\]]+\]:\s*(?:running|starting|shutting down|server paused|server resumed)\b",
        r"\b(?:Sim paused|Sim unpaused|Registering master server|Token retrieved|Serializing user session)\b",
        r"\b(?:Loading prefab|UnloadFrontendAssets|Reset() returning|World generated|Spawn request)\b",
        r"\b(?:ModIndex|workshop|dedicated_server_mods_setup|Known mod index)\b",
        r"\b(?:Client authenticated|Client disconnected|Connection failed|Network tick|Steam)\b",
        r"\b(?:__API_BEGIN__|__API_RESULT__|__API_RETURN__|__API_HEALTH__|__API_READY__)\b",
        r"^\s*(?:c_|TheNet:|TheWorld:|ConsoleCommand|RemoteCommand|return\s|true\b|false\b|nil\b)",
    )
)


def normalize_log_line(line: str) -> str:
    return line.replace("\r\n", "\n").replace("\r", "\n").rstrip("\n").strip()


def normalize_log_path(log_path: str | Path) -> str:
    return str(Path(log_path).expanduser().resolve(strict=False))


def stable_line_hash(normalized_line: str) -> str:
    return hashlib.sha256(normalized_line.encode("utf-8")).hexdigest()


def stable_event_id(log_path: str | Path, offset: int, normalized_line: str) -> str:
    path = normalize_log_path(log_path)
    material = f"{path}\0{offset}\0{normalized_line}".encode("utf-8")
    return f"chat_{hashlib.sha256(material).hexdigest()}"


class ChatMessageParser:
    def parse(
        self,
        line: str,
        log_path: str | Path,
        offset: int,
        detected_at: float | None = None,
    ) -> ChatEvent | None:
        normalized_line = normalize_log_line(line)
        if offset < 0:
            raise ValueError("offset must be non-negative")
        if not normalized_line:
            return None
        if self._is_non_chat(normalized_line):
            return None

        parsed = self._parse_chat_line(normalized_line)
        if parsed is None:
            return None

        message, player = parsed
        if not message:
            return None

        line_hash = stable_line_hash(normalized_line)
        source = ChatEventSource(
            path=normalize_log_path(log_path),
            offset=offset,
            line_hash=line_hash,
        )
        return ChatEvent(
            event_id=stable_event_id(log_path, offset, normalized_line),
            message=message,
            detected_at=time.time() if detected_at is None else detected_at,
            source=source,
            player=player,
        )

    def _is_non_chat(self, normalized_line: str) -> bool:
        if _API_MARKER_RE.search(normalized_line):
            return True
        if any(pattern.search(normalized_line) for pattern in _NON_CHAT_PATTERNS):
            return True

        body = _TIMESTAMP_PREFIX_RE.sub("", normalized_line)
        if body.startswith("[") and not re.match(rf"^\[{_CHAT_TAGS}\]", body, re.IGNORECASE):
            return True
        return False

    def _parse_chat_line(self, normalized_line: str) -> tuple[str, ChatPlayer | None] | None:
        for pattern in _CHAT_PATTERNS:
            match = pattern.match(normalized_line)
            if match is None:
                continue

            message = match.group("message").strip()
            name = self._clean_identity(match.groupdict().get("name"))
            userid = self._clean_identity(match.groupdict().get("userid"))
            player = ChatPlayer(name=name, userid=userid) if name or userid else None
            return message, player

        return None

    def _clean_identity(self, value: str | None) -> str | None:
        if value is None:
            return None
        cleaned = value.strip()
        return cleaned or None
