from __future__ import annotations

import asyncio
import logging
import random as random_module
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any, Protocol, TypeVar

from dst_say_pal.agent.bus import EventPublishResult
from dst_say_pal.agent.event_model import AgentEvent
from dst_say_pal.control_client import ControlClient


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


async def default_sleep(delay: float) -> None:
    await asyncio.sleep(delay)


async def default_run_blocking(function: Callable[..., _T], /, *args: Any, **kwargs: Any) -> _T:
    return await asyncio.to_thread(function, *args, **kwargs)


def default_control_client_factory() -> ControlClient:
    return ControlClient()


@dataclass(slots=True)
class PluginRuntime:
    publish: EventPublisher
    logger: logging.Logger = field(default_factory=lambda: logging.getLogger("dst_say_pal.agent.plugins"))
    clock: Clock = field(default_factory=DefaultClock)
    sleep: Sleep = default_sleep
    control_client_factory: ControlClientFactory = default_control_client_factory
    run_blocking: RunBlocking = default_run_blocking
    random: random_module.Random = field(default_factory=random_module.Random)
