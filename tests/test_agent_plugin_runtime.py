from __future__ import annotations

import asyncio
import logging
import random
import threading
from typing import Any

from dst_say_pal.agent.bus import AgentEventBus, AgentEventBusConfig, EventOverflowPolicy, EventPublishResult
from dst_say_pal.agent.event_model import AgentEvent
from dst_say_pal.agent.plugins_runtime import DefaultClock, PluginRuntime, default_run_blocking


def make_event(event_id: str) -> AgentEvent:
    return AgentEvent.create(
        source="plugin-test",
        type="plugin.test",
        event_id=event_id,
        correlation_id=f"corr-{event_id}",
        payload={"event_id": event_id},
        created_at=1.0,
    )


def run(coro: Any) -> Any:
    return asyncio.run(coro)


def test_plugin_runtime_publish_returns_event_bus_publish_result() -> None:
    async def scenario() -> tuple[EventPublishResult, EventPublishResult, dict[str, Any]]:
        bus = AgentEventBus(
            config=AgentEventBusConfig(max_queue_size=1, overflow_policy=EventOverflowPolicy.REJECT)
        )
        runtime = PluginRuntime(publish=bus.publish)

        accepted = await runtime.publish(make_event("event-1"))
        rejected = await runtime.publish(make_event("event-2"))
        await bus.shutdown()
        return accepted, rejected, bus.status()["metrics"]

    accepted, rejected, metrics = run(scenario())

    assert accepted == EventPublishResult(True, "event-1", "queued")
    assert rejected == EventPublishResult(False, "event-2", "queue_full")
    assert metrics["published"] == 1
    assert metrics["rejected"] == 1


def test_plugin_runtime_accepts_test_doubles_for_public_capabilities() -> None:
    class FakeClock:
        def __init__(self) -> None:
            self.value = 10.5

        def time(self) -> float:
            return self.value

    class FakeControlClient:
        def status(self) -> dict[str, object]:
            return {"ok": True}

    class FakeRandom:
        def randint(self, _start: int, _end: int) -> int:
            return 7

    sleep_calls: list[float] = []

    async def fake_publish(event: AgentEvent) -> EventPublishResult:
        return EventPublishResult(False, event.event_id, "fake_rejection")

    async def fake_sleep(delay: float) -> None:
        sleep_calls.append(delay)

    async def fake_run_blocking(function: Any, /, *args: Any, **kwargs: Any) -> Any:
        return ("fake", function(*args, **kwargs))

    runtime = PluginRuntime(
        publish=fake_publish,
        logger=logging.getLogger("test.runtime"),
        clock=FakeClock(),
        sleep=fake_sleep,
        control_client_factory=FakeControlClient,
        run_blocking=fake_run_blocking,
        random=FakeRandom(),  # type: ignore[arg-type]
    )

    async def scenario() -> tuple[EventPublishResult, tuple[str, int]]:
        await runtime.sleep(2.5)
        publish_result = await runtime.publish(make_event("event-1"))
        blocking_result = await runtime.run_blocking(lambda value: value + 1, 40)
        return publish_result, blocking_result

    publish_result, blocking_result = run(scenario())

    assert runtime.clock.time() == 10.5
    assert sleep_calls == [2.5]
    assert runtime.control_client_factory().status() == {"ok": True}
    assert runtime.random.randint(1, 10) == 7
    assert publish_result == EventPublishResult(False, "event-1", "fake_rejection")
    assert blocking_result == ("fake", 41)


def test_default_clock_exposes_wall_time_and_monotonic_time() -> None:
    clock = DefaultClock()

    assert isinstance(clock.time(), float)
    assert isinstance(clock.monotonic(), float)


def test_default_run_blocking_uses_thread_wrapper_and_preserves_return_value() -> None:
    loop_thread_id = threading.get_ident()

    def blocking_work(left: int, *, right: int) -> tuple[int, int]:
        return threading.get_ident(), left + right

    worker_thread_id, result = run(default_run_blocking(blocking_work, 2, right=3))

    assert result == 5
    assert worker_thread_id != loop_thread_id


def test_plugin_runtime_defaults_are_production_capabilities() -> None:
    async def fake_publish(event: AgentEvent) -> EventPublishResult:
        return EventPublishResult(True, event.event_id, "queued")

    runtime = PluginRuntime(publish=fake_publish)

    assert isinstance(runtime.logger, logging.Logger)
    assert isinstance(runtime.clock, DefaultClock)
    assert runtime.sleep.__name__ == "default_sleep"
    assert runtime.control_client_factory().__class__.__name__ == "ControlClient"
    assert runtime.run_blocking is default_run_blocking
    assert isinstance(runtime.random, random.Random)
