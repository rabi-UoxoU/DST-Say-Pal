from __future__ import annotations

import asyncio
import hashlib
import json
import math
import re
import sqlite3
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections import deque
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

from dst_say_pal.agent.config import PluginConfig
from dst_say_pal.agent.context import redact_sensitive
from dst_say_pal.agent.event_model import CHAT_MESSAGE_EVENT, AgentEvent
from dst_say_pal.agent.plugins_core import AgentPlugin, AgentPluginBase, PluginAck, PluginContext, PluginStatus
from dst_say_pal.agent.plugins_runtime import CapabilityCallContext, PluginRuntime


DEFAULT_SYSTEM_PROMPT = (
    "你是 DST 服务器聊天助手，请用简洁中文回答玩家问题。涉及服务器规则和本服信息时优先依据"
    "知识库内容，不要编造规则。"
)
DEFAULT_RAG_FALLBACK = "当前 RAG 不可用或知识库为空，请明确告知玩家无法基于知识库回答，并仅提供通用建议。"
DEFAULT_KNOWLEDGE_DIR = "./knowledge/md"
DEFAULT_SQLITE_INDEX_PATH = "./knowledge/index.db"
DEFAULT_MAX_PROMPT_CHARS = 8000
_SQLITE_PROVIDER = "sqlite"
_TRUNCATED = "...[truncated]"


JsonPostTransport = Callable[
    [str, Mapping[str, str], Mapping[str, Any], float],
    Awaitable[tuple[int, Mapping[str, str], bytes]],
]


class ChatClient(Protocol):
    async def complete(self, messages: Sequence[Mapping[str, str]]) -> "ModelTextResult": ...


class EmbeddingClient(Protocol):
    async def embed(self, text: str) -> "EmbeddingResult": ...


@dataclass(frozen=True, slots=True)
class ChatProviderConfig:
    base_url: str
    model: str
    api_key: str | None = None
    timeout_seconds: float = 20.0
    temperature: float = 0.2

    def to_safe_dict(self) -> dict[str, Any]:
        return {
            "base_url": self.base_url,
            "model": self.model,
            "api_key_configured": bool(self.api_key and self.api_key.strip()),
            "timeout_seconds": self.timeout_seconds,
            "temperature": self.temperature,
        }


@dataclass(frozen=True, slots=True)
class EmbeddingsProviderConfig:
    base_url: str | None = None
    model: str | None = None
    api_key: str | None = None
    timeout_seconds: float = 20.0

    def configured(self) -> bool:
        return bool(self.base_url and self.model)

    def to_safe_dict(self) -> dict[str, Any]:
        return {
            "base_url": self.base_url,
            "model": self.model,
            "api_key_configured": bool(self.api_key and self.api_key.strip()),
            "timeout_seconds": self.timeout_seconds,
        }


@dataclass(frozen=True, slots=True)
class RagIndexConfig:
    provider: str = _SQLITE_PROVIDER
    path: str = DEFAULT_SQLITE_INDEX_PATH

    def to_safe_dict(self) -> dict[str, Any]:
        return {"provider": self.provider, "path": self.path}


@dataclass(frozen=True, slots=True)
class RagConfig:
    enabled: bool = True
    fallback_text: str = DEFAULT_RAG_FALLBACK
    knowledge_dir: str = DEFAULT_KNOWLEDGE_DIR
    top_k: int = 4
    min_similarity: float = 0.0
    max_snippet_chars: int = 3000
    chunk_target_size: int = 900
    chunk_overlap: int = 120
    index: RagIndexConfig = field(default_factory=RagIndexConfig)

    def to_safe_dict(self) -> dict[str, Any]:
        return {
            "enabled": self.enabled,
            "fallback_text": _bound_text(self.fallback_text, 120),
            "knowledge_dir": self.knowledge_dir,
            "top_k": self.top_k,
            "min_similarity": self.min_similarity,
            "max_snippet_chars": self.max_snippet_chars,
            "chunk_target_size": self.chunk_target_size,
            "chunk_overlap": self.chunk_overlap,
            "index": self.index.to_safe_dict(),
        }


@dataclass(frozen=True, slots=True)
class RecentChatConfig:
    enabled: bool = True
    max_items: int = 8
    max_chars: int = 1200

    def to_safe_dict(self) -> dict[str, Any]:
        return {
            "enabled": self.enabled,
            "max_items": self.max_items,
            "max_chars": self.max_chars,
        }


@dataclass(frozen=True, slots=True)
class ChatLlmConfig:
    activation_words: tuple[str, ...]
    activation_window_seconds: float = 120.0
    per_player_cooldown_seconds: float = 0.0
    max_input_length: int = 500
    max_reply_length: int = 300
    send_timeout_seconds: float = 10.0
    system_prompt: str = DEFAULT_SYSTEM_PROMPT
    chat: ChatProviderConfig | None = None
    embeddings: EmbeddingsProviderConfig = field(default_factory=EmbeddingsProviderConfig)
    rag: RagConfig = field(default_factory=RagConfig)
    recent_chat: RecentChatConfig = field(default_factory=RecentChatConfig)

    @classmethod
    def from_settings(cls, settings: Mapping[str, object]) -> "ChatLlmConfig":
        if not isinstance(settings, Mapping):
            raise ValueError("chat_llm settings must be an object")
        activation_words = _parse_activation_words(settings.get("activation_words"))
        chat = _parse_chat_config(_mapping_or_empty(settings.get("chat"), "chat"))
        embeddings = _parse_embeddings_config(_mapping_or_empty(settings.get("embeddings"), "embeddings"))
        rag = _parse_rag_config(_mapping_or_empty(settings.get("rag"), "rag"))
        recent_chat = _parse_recent_chat_config(_mapping_or_empty(settings.get("recent_chat"), "recent_chat"))

        return cls(
            activation_words=activation_words,
            activation_window_seconds=_positive_float(
                settings.get("activation_window_seconds", 120.0),
                "activation_window_seconds",
            ),
            per_player_cooldown_seconds=_non_negative_float(
                settings.get("per_player_cooldown_seconds", 0.0),
                "per_player_cooldown_seconds",
            ),
            max_input_length=_positive_int(settings.get("max_input_length", 500), "max_input_length"),
            max_reply_length=_positive_int(settings.get("max_reply_length", 300), "max_reply_length"),
            send_timeout_seconds=_positive_float(
                settings.get("send_timeout_seconds", 10.0),
                "send_timeout_seconds",
            ),
            system_prompt=_string_or_default(settings.get("system_prompt"), DEFAULT_SYSTEM_PROMPT, "system_prompt"),
            chat=chat,
            embeddings=embeddings,
            rag=rag,
            recent_chat=recent_chat,
        )

    def to_safe_dict(self) -> dict[str, Any]:
        return {
            "activation_words": list(self.activation_words),
            "activation_window_seconds": self.activation_window_seconds,
            "per_player_cooldown_seconds": self.per_player_cooldown_seconds,
            "max_input_length": self.max_input_length,
            "max_reply_length": self.max_reply_length,
            "send_timeout_seconds": self.send_timeout_seconds,
            "system_prompt": _bound_text(self.system_prompt, 120),
            "chat": self.chat.to_safe_dict() if self.chat is not None else None,
            "embeddings": self.embeddings.to_safe_dict(),
            "rag": self.rag.to_safe_dict(),
            "recent_chat": self.recent_chat.to_safe_dict(),
        }


@dataclass(frozen=True, slots=True)
class ModelTextResult:
    ok: bool
    text: str | None = None
    error_type: str | None = None


@dataclass(frozen=True, slots=True)
class EmbeddingResult:
    ok: bool
    vector: tuple[float, ...] = ()
    error_type: str | None = None


class OpenAIChatClient:
    def __init__(
        self,
        config: ChatProviderConfig,
        *,
        transport: JsonPostTransport | None = None,
        max_reply_length: int = 300,
    ) -> None:
        self.config = config
        self.transport = transport or _stdlib_json_post
        self.max_reply_length = max_reply_length

    async def complete(self, messages: Sequence[Mapping[str, str]]) -> ModelTextResult:
        if self.config.api_key is None or not self.config.api_key.strip():
            return ModelTextResult(ok=False, error_type="missing_api_key")
        payload = {
            "model": self.config.model,
            "messages": [{"role": item.get("role", ""), "content": item.get("content", "")} for item in messages],
            "temperature": self.config.temperature,
            "stream": False,
        }
        result = await _post_openai_json(
            transport=self.transport,
            url=_join_openai_path(self.config.base_url, "/chat/completions"),
            api_key=self.config.api_key,
            payload=payload,
            timeout=self.config.timeout_seconds,
        )
        if not result.ok:
            return ModelTextResult(ok=False, error_type=result.error_type)
        try:
            choices = result.data.get("choices")
            if not isinstance(choices, list) or not choices:
                return ModelTextResult(ok=False, error_type="missing_choices")
            first = choices[0]
            if not isinstance(first, Mapping):
                return ModelTextResult(ok=False, error_type="malformed_choice")
            message = first.get("message")
            if not isinstance(message, Mapping):
                return ModelTextResult(ok=False, error_type="missing_message")
            text = message.get("content")
            if not isinstance(text, str) or not text.strip():
                return ModelTextResult(ok=False, error_type="empty_reply")
            return ModelTextResult(ok=True, text=_sanitize_model_reply(text, self.max_reply_length))
        except Exception:
            return ModelTextResult(ok=False, error_type="malformed_json")


class OpenAIEmbeddingClient:
    def __init__(
        self,
        config: EmbeddingsProviderConfig,
        *,
        transport: JsonPostTransport | None = None,
    ) -> None:
        self.config = config
        self.transport = transport or _stdlib_json_post

    async def embed(self, text: str) -> EmbeddingResult:
        if not self.config.configured():
            return EmbeddingResult(ok=False, error_type="embeddings_not_configured")
        if self.config.api_key is None or not self.config.api_key.strip():
            return EmbeddingResult(ok=False, error_type="missing_api_key")
        assert self.config.base_url is not None
        assert self.config.model is not None
        payload = {"model": self.config.model, "input": text}
        result = await _post_openai_json(
            transport=self.transport,
            url=_join_openai_path(self.config.base_url, "/embeddings"),
            api_key=self.config.api_key,
            payload=payload,
            timeout=self.config.timeout_seconds,
        )
        if not result.ok:
            return EmbeddingResult(ok=False, error_type=result.error_type)
        try:
            data = result.data.get("data")
            if not isinstance(data, list) or not data:
                return EmbeddingResult(ok=False, error_type="missing_embeddings")
            first = data[0]
            if not isinstance(first, Mapping):
                return EmbeddingResult(ok=False, error_type="malformed_embedding")
            embedding = first.get("embedding")
            if not isinstance(embedding, list) or not embedding:
                return EmbeddingResult(ok=False, error_type="empty_embedding")
            vector = tuple(float(value) for value in embedding)
            if not vector:
                return EmbeddingResult(ok=False, error_type="empty_embedding")
            return EmbeddingResult(ok=True, vector=vector)
        except Exception:
            return EmbeddingResult(ok=False, error_type="malformed_json")


@dataclass(frozen=True, slots=True)
class _OpenAIJsonResult:
    ok: bool
    data: Mapping[str, Any] = field(default_factory=dict)
    error_type: str | None = None


async def _post_openai_json(
    *,
    transport: JsonPostTransport,
    url: str,
    api_key: str,
    payload: Mapping[str, Any],
    timeout: float,
) -> _OpenAIJsonResult:
    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
        "Accept": "application/json",
    }
    try:
        status, _headers, body = await transport(url, headers, payload, timeout)
    except TimeoutError:
        return _OpenAIJsonResult(ok=False, error_type="timeout")
    except Exception:
        return _OpenAIJsonResult(ok=False, error_type="http_error")
    if status < 200 or status >= 300:
        return _OpenAIJsonResult(ok=False, error_type="http_error")
    if not body:
        return _OpenAIJsonResult(ok=False, error_type="empty_response")
    try:
        decoded = json.loads(body.decode("utf-8"))
    except Exception:
        return _OpenAIJsonResult(ok=False, error_type="malformed_json")
    if not isinstance(decoded, Mapping):
        return _OpenAIJsonResult(ok=False, error_type="malformed_json")
    return _OpenAIJsonResult(ok=True, data=decoded)


async def _stdlib_json_post(
    url: str,
    headers: Mapping[str, str],
    payload: Mapping[str, Any],
    timeout: float,
) -> tuple[int, Mapping[str, str], bytes]:
    def _request() -> tuple[int, Mapping[str, str], bytes]:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        request = urllib.request.Request(url, data=data, headers=dict(headers), method="POST")
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                return response.status, dict(response.headers.items()), response.read()
        except urllib.error.HTTPError as exc:
            return exc.code, dict(exc.headers.items()), b""
        except TimeoutError:
            raise
        except Exception as exc:
            if isinstance(exc, TimeoutError):
                raise
            raise

    return await asyncio.to_thread(_request)


@dataclass(frozen=True, slots=True)
class KnowledgeFile:
    source_file: str
    path: Path
    mtime_ns: int
    size_bytes: int
    content_hash: str
    text: str


@dataclass(frozen=True, slots=True)
class MarkdownChunk:
    chunk_id: str
    source_file: str
    heading_path: str
    ordinal: int
    text: str
    text_hash: str
    content_hash: str
    mtime_ns: int


@dataclass(frozen=True, slots=True)
class KnowledgeScanResult:
    files: tuple[KnowledgeFile, ...]
    diagnostics: tuple[str, ...] = ()
    directory_missing: bool = False


class MarkdownKnowledgeStore:
    def __init__(self, knowledge_dir: str | Path) -> None:
        self.knowledge_dir = Path(knowledge_dir)

    def scan(self) -> KnowledgeScanResult:
        base = self.knowledge_dir
        if not base.exists():
            return KnowledgeScanResult(files=(), directory_missing=True)
        if not base.is_dir():
            return KnowledgeScanResult(files=(), diagnostics=("knowledge_dir_not_directory",))

        files: list[KnowledgeFile] = []
        diagnostics: list[str] = []
        base_resolved = base.resolve()
        for path in sorted(base.rglob("*.md")):
            try:
                if not path.is_file():
                    continue
                resolved = path.resolve()
                if base_resolved not in resolved.parents and resolved != base_resolved:
                    continue
                stat = path.stat()
                text = path.read_text(encoding="utf-8")
                rel = resolved.relative_to(base_resolved).as_posix()
                files.append(
                    KnowledgeFile(
                        source_file=rel,
                        path=resolved,
                        mtime_ns=stat.st_mtime_ns,
                        size_bytes=stat.st_size,
                        content_hash=_sha256_text(text),
                        text=text,
                    )
                )
            except Exception as exc:
                diagnostics.append(_bound_text(f"read_failed:{path.name}:{type(exc).__name__}", 160))
        return KnowledgeScanResult(files=tuple(files), diagnostics=tuple(diagnostics))


class MarkdownChunker:
    def __init__(self, *, target_size: int = 900, overlap: int = 120) -> None:
        if target_size <= 0:
            raise ValueError("target_size must be greater than zero")
        if overlap < 0:
            raise ValueError("overlap must be zero or greater")
        if overlap >= target_size:
            raise ValueError("overlap must be smaller than target_size")
        self.target_size = target_size
        self.overlap = overlap

    def chunk_file(self, file: KnowledgeFile) -> tuple[MarkdownChunk, ...]:
        sections = _split_markdown_sections(file.text)
        chunks: list[MarkdownChunk] = []
        ordinal = 0
        for heading_path, units in sections:
            heading_text = " > ".join(heading_path)
            prefix = f"{heading_text}\n\n" if heading_text else ""
            for text in self._pack_units(prefix, units):
                normalized = _normalize_chunk_text(text)
                if not normalized:
                    continue
                text_hash = _sha256_text(normalized)
                chunk_id = hashlib.sha256(
                    f"{file.source_file}\n{heading_text}\n{normalized}".encode("utf-8")
                ).hexdigest()[:24]
                chunks.append(
                    MarkdownChunk(
                        chunk_id=chunk_id,
                        source_file=file.source_file,
                        heading_path=heading_text,
                        ordinal=ordinal,
                        text=normalized,
                        text_hash=text_hash,
                        content_hash=file.content_hash,
                        mtime_ns=file.mtime_ns,
                    )
                )
                ordinal += 1
        return tuple(chunks)

    def _pack_units(self, prefix: str, units: Sequence[str]) -> list[str]:
        packed: list[str] = []
        current = prefix
        for unit in units:
            unit = unit.strip()
            if not unit:
                continue
            candidate = f"{current}\n\n{unit}".strip() if current.strip() else unit
            if len(candidate) <= self.target_size:
                current = candidate
                continue
            if current.strip() and current.strip() != prefix.strip():
                packed.append(current)
                current = prefix
            if len(unit) <= self.target_size:
                current = f"{prefix}\n\n{unit}".strip() if prefix else unit
            else:
                packed.extend(
                    f"{prefix}\n\n{part}".strip() if prefix else part
                    for part in _split_long_text(unit, self.target_size, self.overlap)
                )
                current = prefix
        if current.strip() and current.strip() != prefix.strip():
            packed.append(current)
        return packed


@dataclass(frozen=True, slots=True)
class SearchResult:
    chunk_id: str
    source_file: str
    heading_path: str
    text: str
    similarity: float

    def to_prompt_snippet(self, max_chars: int) -> str:
        heading = f" | {self.heading_path}" if self.heading_path else ""
        return _bound_text(f"[{self.source_file}{heading}]\n{self.text}", max_chars)


class SQLiteVectorIndex:
    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)

    def initialize(self) -> None:
        with self._connect() as con:
            con.executescript(
                """
                PRAGMA foreign_keys = ON;
                CREATE TABLE IF NOT EXISTS index_meta (
                  key TEXT PRIMARY KEY,
                  value TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS files (
                  source_file TEXT PRIMARY KEY,
                  mtime_ns INTEGER,
                  size_bytes INTEGER NOT NULL,
                  content_hash TEXT NOT NULL,
                  last_indexed_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS chunks (
                  chunk_id TEXT PRIMARY KEY,
                  source_file TEXT NOT NULL,
                  heading_path TEXT NOT NULL,
                  ordinal INTEGER NOT NULL,
                  text_hash TEXT NOT NULL,
                  content_hash TEXT NOT NULL,
                  mtime_ns INTEGER,
                  text TEXT NOT NULL,
                  embedding_json TEXT NOT NULL,
                  embedding_dim INTEGER NOT NULL,
                  updated_at REAL NOT NULL,
                  FOREIGN KEY(source_file) REFERENCES files(source_file) ON DELETE CASCADE
                );
                CREATE INDEX IF NOT EXISTS idx_files_hash ON files(content_hash);
                CREATE INDEX IF NOT EXISTS idx_chunks_source ON chunks(source_file);
                CREATE INDEX IF NOT EXISTS idx_chunks_hash ON chunks(content_hash);
                CREATE INDEX IF NOT EXISTS idx_chunks_text_hash ON chunks(text_hash);
                """
            )

    def status(self) -> dict[str, Any]:
        try:
            with self._connect() as con:
                file_count = con.execute("SELECT COUNT(*) FROM files").fetchone()[0]
                chunk_count = con.execute("SELECT COUNT(*) FROM chunks").fetchone()[0]
                last_rebuild = self.get_meta("last_rebuild_at", con=con)
                last_error = self.get_meta("last_rebuild_error", con=con)
            return {
                "indexed_file_count": int(file_count),
                "chunk_count": int(chunk_count),
                "last_rebuild_time": float(last_rebuild) if last_rebuild else None,
                "last_rebuild_error": last_error,
            }
        except Exception as exc:
            return {
                "indexed_file_count": 0,
                "chunk_count": 0,
                "last_rebuild_time": None,
                "last_rebuild_error": _bound_text(type(exc).__name__, 80),
            }

    def get_file_meta(self) -> dict[str, tuple[int, int, str]]:
        with self._connect() as con:
            rows = con.execute("SELECT source_file, mtime_ns, size_bytes, content_hash FROM files").fetchall()
        return {str(row[0]): (int(row[1] or 0), int(row[2]), str(row[3])) for row in rows}

    def existing_embedding(self, chunk: MarkdownChunk) -> tuple[float, ...] | None:
        with self._connect() as con:
            row = con.execute(
                "SELECT embedding_json FROM chunks WHERE chunk_id = ? AND text_hash = ?",
                (chunk.chunk_id, chunk.text_hash),
            ).fetchone()
        if row is None:
            return None
        try:
            values = json.loads(row[0])
            if not isinstance(values, list):
                return None
            return tuple(float(value) for value in values)
        except Exception:
            return None

    def replace_file_chunks(
        self,
        file: KnowledgeFile,
        chunks_with_embeddings: Sequence[tuple[MarkdownChunk, Sequence[float]]],
    ) -> None:
        with self._connect() as con:
            con.execute("PRAGMA foreign_keys = ON")
            expected_dim: int | None = None
            if chunks_with_embeddings:
                expected_dim = len(tuple(float(value) for value in chunks_with_embeddings[0][1]))
                self._ensure_dimension(con, expected_dim)
            con.execute("DELETE FROM chunks WHERE source_file = ?", (file.source_file,))
            con.execute(
                """
                INSERT INTO files(source_file, mtime_ns, size_bytes, content_hash, last_indexed_at)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(source_file) DO UPDATE SET
                  mtime_ns=excluded.mtime_ns,
                  size_bytes=excluded.size_bytes,
                  content_hash=excluded.content_hash,
                  last_indexed_at=excluded.last_indexed_at
                """,
                (file.source_file, file.mtime_ns, file.size_bytes, file.content_hash, time.time()),
            )
            for chunk, embedding in chunks_with_embeddings:
                vector = tuple(float(value) for value in embedding)
                if expected_dim is not None and len(vector) != expected_dim:
                    raise ValueError("embedding dimensionality changed within one index rebuild")
                con.execute(
                    """
                    INSERT INTO chunks(
                      chunk_id, source_file, heading_path, ordinal, text_hash, content_hash,
                      mtime_ns, text, embedding_json, embedding_dim, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        chunk.chunk_id,
                        chunk.source_file,
                        chunk.heading_path,
                        chunk.ordinal,
                        chunk.text_hash,
                        chunk.content_hash,
                        chunk.mtime_ns,
                        chunk.text,
                        json.dumps(list(vector), separators=(",", ":")),
                        len(vector),
                        time.time(),
                    ),
                )

    def delete_files_not_in(self, source_files: set[str]) -> None:
        with self._connect() as con:
            existing = {row[0] for row in con.execute("SELECT source_file FROM files").fetchall()}
            for source_file in sorted(existing - source_files):
                con.execute("DELETE FROM files WHERE source_file = ?", (source_file,))

    def search(self, query_vector: Sequence[float], *, top_k: int, min_similarity: float) -> tuple[SearchResult, ...]:
        if top_k <= 0:
            return ()
        q = tuple(float(value) for value in query_vector)
        if not q:
            return ()
        with self._connect() as con:
            expected_dim = self.get_meta("embedding_dim", con=con)
            if expected_dim is not None and int(expected_dim) != len(q):
                return ()
            rows = con.execute(
                "SELECT chunk_id, source_file, heading_path, text, embedding_json FROM chunks"
            ).fetchall()
        results: list[SearchResult] = []
        for chunk_id, source_file, heading_path, text, embedding_json in rows:
            try:
                vector = tuple(float(value) for value in json.loads(embedding_json))
            except Exception:
                continue
            if len(vector) != len(q):
                continue
            similarity = _cosine_similarity(q, vector)
            if similarity < min_similarity:
                continue
            results.append(
                SearchResult(
                    chunk_id=str(chunk_id),
                    source_file=str(source_file),
                    heading_path=str(heading_path),
                    text=str(text),
                    similarity=similarity,
                )
            )
        results.sort(key=lambda item: item.similarity, reverse=True)
        return tuple(results[:top_k])

    def set_meta(self, key: str, value: str, *, con: sqlite3.Connection | None = None) -> None:
        if con is not None:
            con.execute(
                "INSERT INTO index_meta(key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (key, value),
            )
            return
        with self._connect() as own_con:
            self.set_meta(key, value, con=own_con)

    def get_meta(self, key: str, *, con: sqlite3.Connection | None = None) -> str | None:
        if con is not None:
            row = con.execute("SELECT value FROM index_meta WHERE key = ?", (key,)).fetchone()
            return None if row is None else str(row[0])
        with self._connect() as own_con:
            return self.get_meta(key, con=own_con)

    def _connect(self) -> sqlite3.Connection:
        if self.path.parent != Path("."):
            self.path.parent.mkdir(parents=True, exist_ok=True)
        return sqlite3.connect(self.path)

    def _ensure_dimension(self, con: sqlite3.Connection, dimension: int) -> None:
        row = con.execute("SELECT value FROM index_meta WHERE key = 'embedding_dim'").fetchone()
        if row is None:
            con.execute("INSERT INTO index_meta(key, value) VALUES ('embedding_dim', ?)", (str(dimension),))
            return
        existing = int(row[0])
        if existing == dimension:
            return
        con.execute("DELETE FROM chunks")
        con.execute("DELETE FROM files")
        con.execute(
            "INSERT INTO index_meta(key, value) VALUES ('embedding_dim', ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (str(dimension),),
        )


@dataclass(frozen=True, slots=True)
class RagRetrieveResult:
    snippets: tuple[SearchResult, ...] = ()
    fallback_text: str | None = None
    reason: str = "ok"

    @property
    def using_fallback(self) -> bool:
        return self.fallback_text is not None


class RagService:
    def __init__(
        self,
        config: RagConfig,
        *,
        store: MarkdownKnowledgeStore,
        chunker: MarkdownChunker,
        index: SQLiteVectorIndex,
        embeddings: EmbeddingClient,
        runtime: PluginRuntime | None = None,
    ) -> None:
        self.config = config
        self.store = store
        self.chunker = chunker
        self.index = index
        self.embeddings = embeddings
        self.runtime = runtime
        self.last_error: str | None = None
        self.last_rebuild_time: float | None = None
        self.degraded_reason: str | None = None

    async def rebuild_if_needed(self) -> None:
        if not self.config.enabled:
            return
        if not self._embeddings_available():
            self.degraded_reason = "embeddings_unavailable"
            return
        try:
            scan = await _maybe_run_blocking(self.runtime, self.store.scan)
            if scan.directory_missing:
                self.degraded_reason = "knowledge_dir_missing"
                self._log_warning("chat_llm knowledge directory missing; treating knowledge base as empty")
                return
            self.index.initialize()
            existing = await _maybe_run_blocking(self.runtime, self.index.get_file_meta)
            scanned_sources = {file.source_file for file in scan.files}
            await _maybe_run_blocking(self.runtime, self.index.delete_files_not_in, scanned_sources)
            for file in scan.files:
                current_meta = (file.mtime_ns, file.size_bytes, file.content_hash)
                if existing.get(file.source_file) == current_meta:
                    continue
                chunks = self.chunker.chunk_file(file)
                embedded: list[tuple[MarkdownChunk, Sequence[float]]] = []
                for chunk in chunks:
                    reused = await _maybe_run_blocking(self.runtime, self.index.existing_embedding, chunk)
                    if reused is not None:
                        embedded.append((chunk, reused))
                        continue
                    result = await self.embeddings.embed(_bound_text(chunk.text, self.config.max_snippet_chars))
                    if not result.ok:
                        self.degraded_reason = result.error_type or "embedding_failed"
                        self.last_error = self.degraded_reason
                        self.index.set_meta("last_rebuild_error", self.last_error)
                        return
                    embedded.append((chunk, result.vector))
                await _maybe_run_blocking(self.runtime, self.index.replace_file_chunks, file, embedded)
            self.last_rebuild_time = time.time()
            self.last_error = None
            self.degraded_reason = None
            self.index.set_meta("last_rebuild_at", str(self.last_rebuild_time))
            self.index.set_meta("last_rebuild_error", "")
            if scan.diagnostics:
                self.index.set_meta("last_rebuild_error", ";".join(scan.diagnostics[:3]))
        except Exception as exc:
            self.last_error = _bound_text(type(exc).__name__, 120)
            self.degraded_reason = "index_rebuild_failed"
            try:
                self.index.set_meta("last_rebuild_error", self.last_error)
            except Exception:
                pass

    async def retrieve(self, prompt: str) -> RagRetrieveResult:
        if not self.config.enabled:
            return self._fallback("rag_disabled")
        if not self._embeddings_available():
            return self._fallback("embeddings_unavailable")
        result = await self.embeddings.embed(_bound_text(prompt, 2000))
        if not result.ok:
            return self._fallback(result.error_type or "embedding_failed")
        try:
            snippets = await _maybe_run_blocking(
                self.runtime,
                self.index.search,
                result.vector,
                top_k=self.config.top_k,
                min_similarity=self.config.min_similarity,
            )
        except Exception:
            return self._fallback("index_search_failed")
        if not snippets:
            return self._fallback("no_relevant_knowledge")
        return RagRetrieveResult(snippets=snippets, reason="retrieved")

    def status(self) -> dict[str, Any]:
        index_status = self.index.status()
        return {
            **index_status,
            "enabled": self.config.enabled,
            "degraded_reason": self.degraded_reason,
            "last_error": self.last_error or index_status.get("last_rebuild_error") or None,
        }

    def _fallback(self, reason: str) -> RagRetrieveResult:
        return RagRetrieveResult(fallback_text=self.config.fallback_text, reason=reason)

    def _embeddings_available(self) -> bool:
        config = getattr(self.embeddings, "config", None)
        if not isinstance(config, EmbeddingsProviderConfig):
            return True
        return config.configured() and bool(config.api_key and config.api_key.strip())

    def _log_warning(self, message: str) -> None:
        if self.runtime is not None:
            self.runtime.logger.warning(message, extra={"agent_event": "chat_llm_rag_warning"})


@dataclass(frozen=True, slots=True)
class RecentChatItem:
    role: str
    text: str
    created_at: float


@dataclass(slots=True)
class PlayerConversationState:
    player_key: str
    active_until: float | None = None
    last_accepted_at: float | None = None
    recent_chat: deque[RecentChatItem] = field(default_factory=deque)

    def active(self, now: float) -> bool:
        return self.active_until is not None and now <= self.active_until


class PromptBuilder:
    def __init__(self, config: ChatLlmConfig, *, max_prompt_chars: int = DEFAULT_MAX_PROMPT_CHARS) -> None:
        self.config = config
        self.max_prompt_chars = max_prompt_chars

    def build(
        self,
        *,
        player_name: str | None,
        prompt: str,
        recent_chat: Sequence[RecentChatItem],
        rag: RagRetrieveResult,
    ) -> tuple[dict[str, str], ...]:
        safe_prompt = str(redact_sensitive(_bound_text(prompt, self.config.max_input_length)))
        system = (
            f"{self.config.system_prompt}\n"
            "回答必须简洁、中文优先。服务器规则、本服配置和活动说明必须优先依据 Markdown 知识片段；"
            "如果没有相关知识片段，不要编造服务器规则。不要输出 API key、token、本地路径或原始日志。"
        )
        context_parts: list[str] = []
        if player_name:
            context_parts.append(f"当前玩家：{redact_sensitive(player_name, max_text_length=80)}")
        recent_text = self._format_recent_chat(recent_chat)
        if recent_text:
            context_parts.append(f"当前玩家最近对话：\n{recent_text}")
        if rag.using_fallback:
            context_parts.append(f"RAG fallback：\n{redact_sensitive(rag.fallback_text or '', max_text_length=600)}")
        else:
            context_parts.append(f"Markdown 知识片段：\n{self._format_snippets(rag.snippets)}")
        context = "\n\n".join(str(part) for part in context_parts if str(part).strip())
        context = _bound_text(context, max(1000, self.max_prompt_chars - len(system) - len(safe_prompt) - 200))
        user = f"{context}\n\n玩家问题：\n{safe_prompt}".strip()
        return (
            {"role": "system", "content": _bound_text(system, 2000)},
            {"role": "user", "content": _bound_text(user, self.max_prompt_chars)},
        )

    def _format_recent_chat(self, recent_chat: Sequence[RecentChatItem]) -> str:
        if not self.config.recent_chat.enabled:
            return ""
        lines: list[str] = []
        used = 0
        for item in reversed(recent_chat):
            label = "玩家" if item.role == "player" else "助手"
            text = str(redact_sensitive(item.text, max_text_length=300))
            line = f"{label}: {text}"
            if used + len(line) > self.config.recent_chat.max_chars:
                break
            lines.append(line)
            used += len(line)
        return "\n".join(reversed(lines))

    def _format_snippets(self, snippets: Sequence[SearchResult]) -> str:
        if not snippets:
            return ""
        remaining = self.config.rag.max_snippet_chars
        parts: list[str] = []
        for result in snippets[: self.config.rag.top_k]:
            if remaining <= 0:
                break
            text = str(redact_sensitive(result.to_prompt_snippet(remaining), max_text_length=remaining))
            parts.append(text)
            remaining -= len(text)
        return "\n\n".join(parts)


class ChatLlmPlugin(AgentPluginBase):
    type = "chat_llm"
    name = "chat-llm"
    subscriptions = frozenset({CHAT_MESSAGE_EVENT})

    def __init__(
        self,
        config: ChatLlmConfig,
        *,
        runtime: PluginRuntime | None = None,
        chat_client: ChatClient | None = None,
        embeddings_client: EmbeddingClient | None = None,
        rag_service: RagService | None = None,
        prompt_builder: PromptBuilder | None = None,
    ) -> None:
        super().__init__(plugin_type=self.type, name=self.name, subscriptions=self.subscriptions)
        self.config = config
        self.runtime = runtime
        self.chat_client = chat_client or (
            OpenAIChatClient(config.chat, max_reply_length=config.max_reply_length) if config.chat is not None else None
        )
        self.embeddings_client = embeddings_client or OpenAIEmbeddingClient(config.embeddings)
        self.rag_service = rag_service or self._build_rag_service()
        self.prompt_builder = prompt_builder or PromptBuilder(config)
        self._states: dict[str, PlayerConversationState] = {}
        self._tasks: set[asyncio.Task[None]] = set()
        self._index_task: asyncio.Task[None] | None = None
        self._last_event_reason: str | None = None
        self._last_error: str | None = None
        self._started = False

    async def start(self) -> None:
        self._states = {}
        self._started = True
        if self.config.rag.enabled:
            self._index_task = asyncio.create_task(self._run_index_rebuild(), name="chat-llm-rag-index")

    async def stop(self) -> None:
        self._started = False
        pending = list(self._tasks)
        if self._index_task is not None:
            pending.append(self._index_task)
        for task in pending:
            if not task.done():
                task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        self._tasks.clear()
        self._index_task = None

    def status(self) -> PluginStatus:
        rag_status = self.rag_service.status() if self.rag_service is not None else {}
        state = "idle"
        if self._index_task is not None and not self._index_task.done():
            state = "indexing"
        if self._last_error or rag_status.get("degraded_reason"):
            state = "degraded"
        return PluginStatus(
            state=state,
            details=redact_sensitive(
                {
                    "config": self.config.to_safe_dict(),
                    "players_in_memory": len(self._states),
                    "in_flight": len([task for task in self._tasks if not task.done()]),
                    "last_event_reason": self._last_event_reason,
                    "last_error": self._last_error,
                    "rag": rag_status,
                }
            ),
        )

    async def accept_event(self, event: AgentEvent, context: PluginContext) -> PluginAck:
        if event.type != CHAT_MESSAGE_EVENT:
            return PluginAck.ignored(reason="unsupported_event_type")
        message = event.payload.get("message")
        if not isinstance(message, str) or not message.strip():
            self._last_event_reason = "chat_message_missing"
            return PluginAck.ignored(reason="chat_message_missing")
        prompt = _normalize_text(message)
        if not prompt:
            self._last_event_reason = "blank_prompt"
            return PluginAck.rejected(reason="blank_prompt")
        if len(prompt) > self.config.max_input_length:
            self._last_event_reason = "input_too_long"
            return PluginAck.rejected(reason="input_too_long", details={"max_input_length": self.config.max_input_length})

        now = self._now()
        player_key = _player_key(event)
        player_name = _player_name(event)
        state = self._state_for(player_key) if player_key is not None else None
        activated = self._contains_activation_word(prompt)
        active = state.active(now) if state is not None else False
        if state is not None and self._cooldown_active(state, now):
            self._last_event_reason = "cooldown"
            return PluginAck.ignored(reason="cooldown")
        if not activated and not active:
            self._last_event_reason = "standby"
            return PluginAck.ignored(reason="standby")

        if state is not None:
            state.active_until = now + self.config.activation_window_seconds
            state.last_accepted_at = now
        work_id = f"chat-llm-{uuid.uuid4().hex[:12]}"
        task = asyncio.create_task(
            self._handle_accepted(
                event=event,
                context=context,
                player_key=player_key,
                player_name=player_name,
                prompt=prompt,
            ),
            name=work_id,
        )
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        self._last_event_reason = "accepted"
        return PluginAck.accepted(
            reason="activation_word_matched" if activated else "active_conversation",
            work_id=work_id,
            details={"player_key_present": player_key is not None},
        )

    async def _handle_accepted(
        self,
        *,
        event: AgentEvent,
        context: PluginContext,
        player_key: str | None,
        player_name: str | None,
        prompt: str,
    ) -> None:
        try:
            rag = await self.rag_service.retrieve(prompt) if self.rag_service is not None else RagRetrieveResult(
                fallback_text=self.config.rag.fallback_text,
                reason="rag_unavailable",
            )
            recent = tuple(self._states[player_key].recent_chat) if player_key is not None and player_key in self._states else ()
            messages = self.prompt_builder.build(
                player_name=player_name,
                prompt=prompt,
                recent_chat=recent,
                rag=rag,
            )
            if self.chat_client is None:
                self._last_error = "chat_not_configured"
                return
            chat = await self.chat_client.complete(messages)
            if not chat.ok or chat.text is None:
                self._last_error = chat.error_type or "chat_failed"
                return
            reply = _sanitize_model_reply(chat.text, self.config.max_reply_length)
            if not reply:
                self._last_error = "empty_reply"
                return
            if self.runtime is None or self.runtime.capabilities is None:
                self._last_error = "capabilities_unavailable"
                return
            capability_context = CapabilityCallContext(
                plugin_name=self.name,
                correlation_id=context.correlation_id,
                event_id=event.event_id,
            )
            send_result = await self.runtime.capabilities.chat.send(
                reply,
                timeout=self.config.send_timeout_seconds,
                context=capability_context,
            )
            if not send_result.ok:
                self._last_error = send_result.error_type or "chat_send_failed"
                return
            if player_key is not None and player_key in self._states:
                state = self._states[player_key]
                state.active_until = self._now() + self.config.activation_window_seconds
                self._record_recent(state, "player", prompt)
                self._record_recent(state, "assistant", reply)
            self._last_error = None
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._last_error = _bound_text(type(exc).__name__, 120)
            if self.runtime is not None:
                self.runtime.logger.warning(
                    "chat_llm background work failed: %s",
                    self._last_error,
                    extra={"agent_event": "chat_llm_background_failed"},
                )

    async def _run_index_rebuild(self) -> None:
        try:
            await self.rag_service.rebuild_if_needed()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._last_error = _bound_text(type(exc).__name__, 120)

    def _build_rag_service(self) -> RagService:
        index = SQLiteVectorIndex(self.config.rag.index.path)
        return RagService(
            self.config.rag,
            store=MarkdownKnowledgeStore(self.config.rag.knowledge_dir),
            chunker=MarkdownChunker(
                target_size=self.config.rag.chunk_target_size,
                overlap=self.config.rag.chunk_overlap,
            ),
            index=index,
            embeddings=self.embeddings_client,
            runtime=self.runtime,
        )

    def _state_for(self, player_key: str) -> PlayerConversationState:
        state = self._states.get(player_key)
        if state is None:
            state = PlayerConversationState(player_key=player_key)
            self._states[player_key] = state
        return state

    def _contains_activation_word(self, text: str) -> bool:
        folded = text.casefold()
        return any(word.casefold() in folded for word in self.config.activation_words)

    def _cooldown_active(self, state: PlayerConversationState, now: float) -> bool:
        last = state.last_accepted_at
        return last is not None and now - last < self.config.per_player_cooldown_seconds

    def _record_recent(self, state: PlayerConversationState, role: str, text: str) -> None:
        if not self.config.recent_chat.enabled:
            return
        state.recent_chat.append(RecentChatItem(role=role, text=_bound_text(text, 500), created_at=self._now()))
        while len(state.recent_chat) > self.config.recent_chat.max_items:
            state.recent_chat.popleft()

    def _now(self) -> float:
        clock = self.runtime.clock if self.runtime is not None else None
        monotonic = getattr(clock, "monotonic", None)
        if callable(monotonic):
            return float(monotonic())
        if clock is not None:
            return float(clock.time())
        return time.monotonic()


def create_chat_llm_plugin(config: PluginConfig, runtime: PluginRuntime) -> AgentPlugin:
    return ChatLlmPlugin(ChatLlmConfig.from_settings(config.settings), runtime=runtime)


def _parse_chat_config(raw: Mapping[str, object]) -> ChatProviderConfig | None:
    if not raw:
        return None
    base_url = _absolute_http_url(raw.get("base_url"), "chat.base_url")
    model = _required_string(raw.get("model"), "chat.model")
    return ChatProviderConfig(
        base_url=base_url,
        model=model,
        api_key=_optional_stripped_string(raw.get("api_key"), "chat.api_key"),
        timeout_seconds=_positive_float(raw.get("timeout_seconds", 20.0), "chat.timeout_seconds"),
        temperature=_float(raw.get("temperature", 0.2), "chat.temperature"),
    )


def _parse_embeddings_config(raw: Mapping[str, object]) -> EmbeddingsProviderConfig:
    if not raw:
        return EmbeddingsProviderConfig()
    base_url = _absolute_http_url(raw.get("base_url"), "embeddings.base_url")
    model = _required_string(raw.get("model"), "embeddings.model")
    return EmbeddingsProviderConfig(
        base_url=base_url,
        model=model,
        api_key=_optional_stripped_string(raw.get("api_key"), "embeddings.api_key"),
        timeout_seconds=_positive_float(raw.get("timeout_seconds", 20.0), "embeddings.timeout_seconds"),
    )


def _parse_rag_config(raw: Mapping[str, object]) -> RagConfig:
    enabled = _bool(raw.get("enabled", True), "rag.enabled")
    index_raw = _mapping_or_empty(raw.get("index"), "rag.index")
    provider = _string_or_default(index_raw.get("provider"), _SQLITE_PROVIDER, "rag.index.provider")
    if provider != _SQLITE_PROVIDER:
        raise ValueError("rag.index.provider must be sqlite")
    top_k = _positive_int(raw.get("top_k", 4), "rag.top_k")
    if enabled and top_k <= 0:
        raise ValueError("rag.top_k must be greater than zero when rag is enabled")
    chunk_target_size = _positive_int(raw.get("chunk_target_size", 900), "rag.chunk_target_size")
    chunk_overlap = _non_negative_int(raw.get("chunk_overlap", 120), "rag.chunk_overlap")
    if chunk_overlap >= chunk_target_size:
        raise ValueError("rag.chunk_overlap must be smaller than rag.chunk_target_size")
    return RagConfig(
        enabled=enabled,
        fallback_text=_string_or_default(raw.get("fallback_text"), DEFAULT_RAG_FALLBACK, "rag.fallback_text"),
        knowledge_dir=_string_or_default(raw.get("knowledge_dir"), DEFAULT_KNOWLEDGE_DIR, "rag.knowledge_dir"),
        top_k=top_k,
        min_similarity=_float(raw.get("min_similarity", 0.0), "rag.min_similarity"),
        max_snippet_chars=_positive_int(raw.get("max_snippet_chars", 3000), "rag.max_snippet_chars"),
        chunk_target_size=chunk_target_size,
        chunk_overlap=chunk_overlap,
        index=RagIndexConfig(
            provider=provider,
            path=_string_or_default(index_raw.get("path"), DEFAULT_SQLITE_INDEX_PATH, "rag.index.path"),
        ),
    )


def _parse_recent_chat_config(raw: Mapping[str, object]) -> RecentChatConfig:
    enabled = _bool(raw.get("enabled", True), "recent_chat.enabled")
    max_items = _positive_int(raw.get("max_items", 8), "recent_chat.max_items")
    max_chars = _positive_int(raw.get("max_chars", 1200), "recent_chat.max_chars")
    if enabled and max_items <= 0:
        raise ValueError("recent_chat.max_items must be greater than zero when enabled")
    if enabled and max_chars <= 0:
        raise ValueError("recent_chat.max_chars must be greater than zero when enabled")
    return RecentChatConfig(enabled=enabled, max_items=max_items, max_chars=max_chars)


def _parse_activation_words(value: object) -> tuple[str, ...]:
    if not isinstance(value, list):
        raise ValueError("activation_words must be an array")
    words = tuple(item.strip() for item in value if isinstance(item, str) and item.strip())
    if not words:
        raise ValueError("activation_words must contain at least one non-empty string")
    return words


def _mapping_or_empty(value: object, field_name: str) -> Mapping[str, object]:
    if value is None:
        return {}
    if not isinstance(value, Mapping):
        raise ValueError(f"{field_name} must be an object")
    return value


def _required_string(value: object, field_name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field_name} must be a non-empty string")
    return value.strip()


def _string_or_default(value: object, default: str, field_name: str) -> str:
    if value is None:
        return default
    return _required_string(value, field_name)


def _optional_stripped_string(value: object, field_name: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError(f"{field_name} must be a string")
    stripped = value.strip()
    return stripped or None


def _absolute_http_url(value: object, field_name: str) -> str:
    parsed_value = _required_string(value, field_name).rstrip("/")
    parsed = urllib.parse.urlparse(parsed_value)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError(f"{field_name} must be an absolute http or https URL")
    return parsed_value


def _positive_float(value: object, field_name: str) -> float:
    parsed = _float(value, field_name)
    if parsed <= 0:
        raise ValueError(f"{field_name} must be greater than zero")
    return parsed


def _non_negative_float(value: object, field_name: str) -> float:
    parsed = _float(value, field_name)
    if parsed < 0:
        raise ValueError(f"{field_name} must be zero or greater")
    return parsed


def _float(value: object, field_name: str) -> float:
    if not isinstance(value, int | float) or isinstance(value, bool):
        raise ValueError(f"{field_name} must be a number")
    return float(value)


def _positive_int(value: object, field_name: str) -> int:
    if not isinstance(value, int) or isinstance(value, bool):
        raise ValueError(f"{field_name} must be an integer")
    if value <= 0:
        raise ValueError(f"{field_name} must be greater than zero")
    return value


def _non_negative_int(value: object, field_name: str) -> int:
    if not isinstance(value, int) or isinstance(value, bool):
        raise ValueError(f"{field_name} must be an integer")
    if value < 0:
        raise ValueError(f"{field_name} must be zero or greater")
    return value


def _bool(value: object, field_name: str) -> bool:
    if not isinstance(value, bool):
        raise ValueError(f"{field_name} must be a boolean")
    return value


def _join_openai_path(base_url: str, path: str) -> str:
    return f"{base_url.rstrip('/')}{path}"


def _normalize_text(text: str) -> str:
    return " ".join(text.replace("\x00", "").split())


def _normalize_chunk_text(text: str) -> str:
    cleaned = text.replace("\x00", "").strip()
    cleaned = re.sub(r"\n{3,}", "\n\n", cleaned)
    return cleaned


def _sanitize_model_reply(text: str, max_length: int) -> str:
    redacted = str(redact_sensitive(_normalize_text(text), max_text_length=max_length))
    return _bound_text(redacted, max_length).strip()


def _bound_text(text: str, max_chars: int) -> str:
    if len(text) <= max_chars:
        return text
    if max_chars <= len(_TRUNCATED):
        return text[:max_chars]
    return f"{text[: max_chars - len(_TRUNCATED)]}{_TRUNCATED}"


def _sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _split_markdown_sections(text: str) -> list[tuple[tuple[str, ...], list[str]]]:
    sections: list[tuple[tuple[str, ...], list[str]]] = []
    heading_stack: list[tuple[int, str]] = []
    current_units: list[str] = []
    in_code = False
    code_buffer: list[str] = []
    paragraph: list[str] = []

    def flush_paragraph() -> None:
        if paragraph:
            current_units.append("\n".join(paragraph).strip())
            paragraph.clear()

    def flush_section() -> None:
        flush_paragraph()
        if code_buffer:
            current_units.append("\n".join(code_buffer).strip())
            code_buffer.clear()
        if current_units:
            sections.append((tuple(title for _level, title in heading_stack), list(current_units)))
            current_units.clear()

    for line in text.splitlines():
        stripped = line.strip()
        if stripped.startswith("```") or stripped.startswith("~~~"):
            flush_paragraph()
            code_buffer.append(line)
            in_code = not in_code
            if not in_code:
                current_units.append("\n".join(code_buffer).strip())
                code_buffer.clear()
            continue
        if in_code:
            code_buffer.append(line)
            continue
        if stripped.startswith("#"):
            level = len(stripped) - len(stripped.lstrip("#"))
            if 1 <= level <= 6 and len(stripped) > level and stripped[level].isspace():
                flush_section()
                title = stripped[level:].strip()
                while heading_stack and heading_stack[-1][0] >= level:
                    heading_stack.pop()
                heading_stack.append((level, title))
                continue
        if not stripped:
            flush_paragraph()
            continue
        if stripped.startswith(("- ", "* ", "+ ", "> ")) or stripped[0:2].isdigit() or "|" in stripped:
            flush_paragraph()
            current_units.append(line)
        else:
            paragraph.append(line)
    flush_section()
    if not sections and current_units:
        sections.append(((), current_units))
    return sections


def _split_long_text(text: str, target_size: int, overlap: int) -> list[str]:
    parts: list[str] = []
    start = 0
    while start < len(text):
        end = min(len(text), start + target_size)
        parts.append(text[start:end])
        if end >= len(text):
            break
        start = max(end - overlap, start + 1)
    return parts


def _cosine_similarity(left: Sequence[float], right: Sequence[float]) -> float:
    dot = sum(a * b for a, b in zip(left, right, strict=True))
    left_norm = math.sqrt(sum(a * a for a in left))
    right_norm = math.sqrt(sum(b * b for b in right))
    if left_norm == 0 or right_norm == 0:
        return 0.0
    return dot / (left_norm * right_norm)


def _player_key(event: AgentEvent) -> str | None:
    player_payload = event.payload.get("player")
    if isinstance(player_payload, Mapping):
        userid = player_payload.get("userid")
        if isinstance(userid, str) and userid.strip():
            return f"userid:{userid.strip()}"
        name = player_payload.get("name")
        if isinstance(name, str) and name.strip():
            return f"name:{name.strip()}"
    if event.player and event.player.strip():
        return f"name:{event.player.strip()}"
    return None


def _player_name(event: AgentEvent) -> str | None:
    player_payload = event.payload.get("player")
    if isinstance(player_payload, Mapping):
        name = player_payload.get("name")
        if isinstance(name, str) and name.strip():
            return name.strip()
    if event.player and event.player.strip():
        return event.player.strip()
    return None


async def _maybe_run_blocking(runtime: PluginRuntime | None, function: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Any:
    if runtime is not None:
        return await runtime.run_blocking(function, *args, **kwargs)
    return await asyncio.to_thread(function, *args, **kwargs)
