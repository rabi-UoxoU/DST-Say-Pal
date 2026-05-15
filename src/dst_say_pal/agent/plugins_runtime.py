from __future__ import annotations

import asyncio
import logging
import random as random_module
import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from typing import Any, Protocol, TypeVar

from dst_say_pal.agent.bus import EventPublishResult
from dst_say_pal.agent.context import redact_sensitive
from dst_say_pal.agent.event_model import AgentEvent
from dst_say_pal.control_client import ControlClient, ControlClientError


class Clock(Protocol):
    def time(self) -> float: ...


@dataclass(frozen=True, slots=True)
class DefaultClock:
    def time(self) -> float:
        return time.time()

    def monotonic(self) -> float:
        return time.monotonic()


_T = TypeVar("_T")

EventPublisher = Callable[[AgentEvent], Awaitable[EventPublishResult]]
Sleep = Callable[[float], Awaitable[None]]
ControlClientFactory = Callable[[], ControlClient]
RunBlocking = Callable[..., Awaitable[Any]]


@dataclass(frozen=True, slots=True)
class CapabilityCallContext:
    plugin_name: str
    correlation_id: str | None = None
    event_id: str | None = None


@dataclass(frozen=True, slots=True)
class CapabilityResult:
    ok: bool
    capability: str
    operation: str
    elapsed_ms: float
    response: Mapping[str, Any] | None = None
    error_type: str | None = None


class ChatCapabilities(Protocol):
    async def reply(
        self,
        message: str,
        *,
        category: str = "agent",
        timeout: float = 10.0,
        context: CapabilityCallContext | None = None,
    ) -> CapabilityResult: ...


class ServerCapabilities(Protocol):
    async def status(self, *, context: CapabilityCallContext | None = None) -> CapabilityResult: ...


@dataclass(frozen=True, slots=True)
class AgentCapabilities:
    chat: ChatCapabilities
    server: ServerCapabilities


async def default_sleep(delay: float) -> None:
    await asyncio.sleep(delay)


async def default_run_blocking(function: Callable[..., _T], /, *args: Any, **kwargs: Any) -> _T:
    return await asyncio.to_thread(function, *args, **kwargs)


def default_control_client_factory() -> ControlClient:
    return ControlClient()


def _clock_time(clock: Clock) -> float:
    monotonic = getattr(clock, "monotonic", None)
    if callable(monotonic):
        return float(monotonic())
    return float(clock.time())


def _elapsed_ms(started_at: float, finished_at: float) -> float:
    return max(0.0, round((finished_at - started_at) * 1000.0, 3))


def _context_plugin_name(context: CapabilityCallContext | None) -> str | None:
    return context.plugin_name if context is not None else None


def _context_correlation_id(context: CapabilityCallContext | None) -> str | None:
    return context.correlation_id if context is not None else None


def _context_event_id(context: CapabilityCallContext | None) -> str | None:
    return context.event_id if context is not None else None


class _RuntimeCapabilityBase:
    def __init__(
        self,
        *,
        control_client_factory: ControlClientFactory,
        run_blocking: RunBlocking,
        logger: logging.Logger,
        clock: Clock,
    ) -> None:
        self._control_client_factory = control_client_factory
        self._run_blocking = run_blocking
        self._logger = logger
        self._clock = clock

    def _log_completed(
        self,
        *,
        result: CapabilityResult,
        status: str,
        argument_summary: Mapping[str, Any],
        context: CapabilityCallContext | None,
    ) -> None:
        payload: dict[str, Any] = {
            "plugin": _context_plugin_name(context),
            "plugin_name": _context_plugin_name(context),
            "capability": result.capability,
            "operation": result.operation,
            "status": status,
            "elapsed_ms": result.elapsed_ms,
            "correlation_id": _context_correlation_id(context),
            "event_id": _context_event_id(context),
            "argument_summary": dict(argument_summary),
        }
        if result.error_type is not None:
            payload["error_type"] = result.error_type

        try:
            safe_payload = redact_sensitive(payload)
            self._logger.info(
                "agent capability %s.%s status=%s plugin=%s",
                result.capability,
                result.operation,
                status,
                safe_payload.get("plugin"),
                extra={
                    "agent_event": "capability_call_completed",
                    "correlation_id": safe_payload.get("correlation_id"),
                    "event_id": safe_payload.get("event_id"),
                    "payload": safe_payload,
                },
            )
        except Exception:
            self._logger.debug("failed to write capability structured log", exc_info=True)


class _ControlChatCapabilities(_RuntimeCapabilityBase):
    async def reply(
        self,
        message: str,
        *,
        category: str = "agent",
        timeout: float = 10.0,
        context: CapabilityCallContext | None = None,
    ) -> CapabilityResult:
        argument_summary = {
            "message_length": len(message),
            "category": category,
            "timeout": timeout,
        }
        started_at = _clock_time(self._clock)
        if not message.strip():
            result = CapabilityResult(
                ok=False,
                capability="chat",
                operation="reply",
                elapsed_ms=_elapsed_ms(started_at, _clock_time(self._clock)),
                error_type="blank_message",
            )
            self._log_completed(
                result=result,
                status="rejected",
                argument_summary=argument_summary,
                context=context,
            )
            return result

        try:
            response = await self._run_blocking(
                self._control_client_factory().announce,
                message,
                category=category,
                timeout=timeout,
            )
        except ControlClientError as exc:
            result = CapabilityResult(
                ok=False,
                capability="chat",
                operation="reply",
                elapsed_ms=_elapsed_ms(started_at, _clock_time(self._clock)),
                error_type=exc.error_type,
            )
            self._log_completed(
                result=result,
                status="failed",
                argument_summary=argument_summary,
                context=context,
            )
            return result

        result = CapabilityResult(
            ok=True,
            capability="chat",
            operation="reply",
            elapsed_ms=_elapsed_ms(started_at, _clock_time(self._clock)),
            response=response if isinstance(response, Mapping) else None,
        )
        self._log_completed(
            result=result,
            status="succeeded",
            argument_summary=argument_summary,
            context=context,
        )
        return result


class _ControlServerCapabilities(_RuntimeCapabilityBase):
    async def status(self, *, context: CapabilityCallContext | None = None) -> CapabilityResult:
        argument_summary: dict[str, Any] = {}
        started_at = _clock_time(self._clock)
        try:
            response = await self._run_blocking(self._control_client_factory().status)
        except ControlClientError as exc:
            result = CapabilityResult(
                ok=False,
                capability="server",
                operation="status",
                elapsed_ms=_elapsed_ms(started_at, _clock_time(self._clock)),
                error_type=exc.error_type,
            )
            self._log_completed(
                result=result,
                status="failed",
                argument_summary=argument_summary,
                context=context,
            )
            return result

        result = CapabilityResult(
            ok=True,
            capability="server",
            operation="status",
            elapsed_ms=_elapsed_ms(started_at, _clock_time(self._clock)),
            response=response if isinstance(response, Mapping) else None,
        )
        self._log_completed(
            result=result,
            status="succeeded",
            argument_summary=argument_summary,
            context=context,
        )
        return result


def _build_default_capabilities(
    *,
    control_client_factory: ControlClientFactory,
    run_blocking: RunBlocking,
    logger: logging.Logger,
    clock: Clock,
) -> AgentCapabilities:
    base_kwargs = {
        "control_client_factory": control_client_factory,
        "run_blocking": run_blocking,
        "logger": logger,
        "clock": clock,
    }
    return AgentCapabilities(
        chat=_ControlChatCapabilities(**base_kwargs),
        server=_ControlServerCapabilities(**base_kwargs),
    )


@dataclass(slots=True)
class PluginRuntime:
    publish: EventPublisher
    logger: logging.Logger = field(default_factory=lambda: logging.getLogger("dst_say_pal.agent.plugins"))
    clock: Clock = field(default_factory=DefaultClock)
    sleep: Sleep = default_sleep
    control_client_factory: ControlClientFactory = default_control_client_factory
    run_blocking: RunBlocking = default_run_blocking
    random: random_module.Random = field(default_factory=random_module.Random)
    capabilities: AgentCapabilities | None = None

    def __post_init__(self) -> None:
        if self.capabilities is None:
            self.capabilities = _build_default_capabilities(
                control_client_factory=self.control_client_factory,
                run_blocking=self.run_blocking,
                logger=self.logger,
                clock=self.clock,
            )
