from __future__ import annotations

import hashlib
import re
import time
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, Field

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
