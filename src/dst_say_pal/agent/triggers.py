from __future__ import annotations

import json
from collections.abc import Awaitable, Callable, Mapping
from typing import Protocol
from urllib.parse import urlparse, urlunparse

from dst_say_pal.agent.chat_events import RawChatLogClassifier
from dst_say_pal.agent.event_model import AgentEvent


class ChatWebSocket(Protocol):
    async def recv(self) -> str | bytes: ...

    async def close(self) -> None: ...


ChatWebSocketConnector = Callable[[str], Awaitable[ChatWebSocket]]
CHAT_LOG_STREAM_PATH = "/server/stream/logs/chat"


def chat_websocket_url(api_base_url: str) -> str:
    parsed = urlparse(api_base_url.rstrip("/"))
    if parsed.scheme == "http":
        scheme = "ws"
    elif parsed.scheme == "https":
        scheme = "wss"
    else:
        raise ValueError("api_base_url must use http or https")
    if not parsed.netloc:
        raise ValueError("api_base_url must include a network location")
    return urlunparse((scheme, parsed.netloc, CHAT_LOG_STREAM_PATH, "", "", ""))


async def default_websocket_connector(url: str) -> ChatWebSocket:
    import websockets

    return await websockets.connect(url)


def raw_chat_agent_event_from_websocket_message(raw_message: str | bytes | Mapping[str, object]) -> AgentEvent | None:
    payload = _decode_chat_payload(raw_message)
    return RawChatLogClassifier().classify(payload)


def _decode_chat_payload(raw_message: str | bytes | Mapping[str, object]) -> dict[str, object]:
    if isinstance(raw_message, Mapping):
        return dict(raw_message)
    if isinstance(raw_message, bytes):
        raw_message = raw_message.decode("utf-8")
    decoded = json.loads(raw_message)
    if not isinstance(decoded, Mapping):
        raise ValueError("chat event payload must be an object")
    return dict(decoded)
