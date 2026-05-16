from __future__ import annotations

import asyncio
import inspect
import logging
import random
import threading
from typing import Any

from dst_say_pal.agent.bus import AgentEventBus, AgentEventBusConfig, EventOverflowPolicy, EventPublishResult
from dst_say_pal.agent.event_model import AgentEvent
from dst_say_pal.agent.plugins_runtime import (
    AgentCapabilities,
    CapabilityCallContext,
    CapabilityResult,
    DefaultClock,
    PluginRuntime,
    default_run_blocking,
)
from dst_say_pal.control_client import ControlClientError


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

    class FakeChatCapabilities:
        async def send(
            self,
            message: str,
            *,
            timeout: float = 10.0,
            context: CapabilityCallContext | None = None,
        ) -> CapabilityResult:
            return CapabilityResult(
                ok=True,
                capability="fake-chat",
                operation="send",
                elapsed_ms=0.0,
                response={"message": message, "timeout": timeout},
            )

    class FakeServerCapabilities:
        async def status(self, *, context: CapabilityCallContext | None = None) -> CapabilityResult:
            return CapabilityResult(
                ok=True,
                capability="fake-server",
                operation="status",
                elapsed_ms=0.0,
                response={"ok": True},
            )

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
        capabilities=AgentCapabilities(chat=FakeChatCapabilities(), server=FakeServerCapabilities()),
    )

    async def scenario() -> tuple[EventPublishResult, tuple[str, int], CapabilityResult, CapabilityResult]:
        await runtime.sleep(2.5)
        publish_result = await runtime.publish(make_event("event-1"))
        blocking_result = await runtime.run_blocking(lambda value: value + 1, 40)
        chat_result = await runtime.capabilities.chat.send("hello")
        server_result = await runtime.capabilities.server.status()
        return publish_result, blocking_result, chat_result, server_result

    publish_result, blocking_result, chat_result, server_result = run(scenario())

    assert runtime.clock.time() == 10.5
    assert sleep_calls == [2.5]
    assert runtime.control_client_factory().status() == {"ok": True}
    assert runtime.random.randint(1, 10) == 7
    assert publish_result == EventPublishResult(False, "event-1", "fake_rejection")
    assert blocking_result == ("fake", 41)
    assert chat_result.capability == "fake-chat"
    assert server_result.capability == "fake-server"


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
    assert runtime.capabilities is not None


def test_chat_send_capability_calls_control_client_with_system_category_and_logs_summary(caplog) -> None:
    class FakeClock:
        def __init__(self) -> None:
            self.value = 100.0

        def time(self) -> float:
            return self.value

    class FakeControlClient:
        def __init__(self) -> None:
            self.calls: list[tuple[str, tuple[Any, ...], dict[str, Any]]] = []

        def announce(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            self.calls.append(("announce", args, kwargs))
            return {"ok": True, "body": {"job_id": "job-1"}}

    client = FakeControlClient()

    async def fake_publish(event: AgentEvent) -> EventPublishResult:
        return EventPublishResult(True, event.event_id, "queued")

    async def fake_run_blocking(function: Any, /, *args: Any, **kwargs: Any) -> Any:
        return function(*args, **kwargs)

    runtime = PluginRuntime(
        publish=fake_publish,
        logger=logging.getLogger("test.runtime.capabilities"),
        clock=FakeClock(),
        control_client_factory=lambda: client,  # type: ignore[return-value]
        run_blocking=fake_run_blocking,
    )
    context = CapabilityCallContext(plugin_name="chat-plugin", correlation_id="corr-1", event_id="event-1")

    with caplog.at_level("INFO", logger="test.runtime.capabilities"):
        result = run(runtime.capabilities.chat.send("hello token=secret", timeout=3.0, context=context))

    assert result.ok is True
    assert result.capability == "chat"
    assert result.operation == "send"
    assert result.response == {"ok": True, "body": {"job_id": "job-1"}}
    assert client.calls == [("announce", ("hello token=secret",), {"category": "system", "timeout": 3.0})]

    payload = next(record.payload for record in caplog.records if getattr(record, "agent_event", None) == "capability_call_completed")
    assert payload["plugin"] == "chat-plugin"
    assert payload["capability"] == "chat"
    assert payload["operation"] == "send"
    assert payload["status"] == "succeeded"
    assert payload["correlation_id"] == "corr-1"
    assert payload["event_id"] == "event-1"
    assert payload["argument_summary"] == {"message_length": 18, "category": "system", "timeout": 3.0}
    assert "secret" not in str(payload)


def test_chat_send_capability_rejects_blank_message_without_calling_client(caplog) -> None:
    class FakeControlClient:
        def announce(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            raise AssertionError("announce should not be called")

    async def fake_publish(event: AgentEvent) -> EventPublishResult:
        return EventPublishResult(True, event.event_id, "queued")

    runtime = PluginRuntime(
        publish=fake_publish,
        logger=logging.getLogger("test.runtime.blank"),
        control_client_factory=FakeControlClient,  # type: ignore[arg-type]
    )

    with caplog.at_level("INFO", logger="test.runtime.blank"):
        result = run(runtime.capabilities.chat.send("   ", context=CapabilityCallContext(plugin_name="rules")))

    assert result == CapabilityResult(
        ok=False,
        capability="chat",
        operation="send",
        elapsed_ms=result.elapsed_ms,
        error_type="blank_message",
    )
    payload = next(record.payload for record in caplog.records if getattr(record, "agent_event", None) == "capability_call_completed")
    assert payload["status"] == "rejected"
    assert payload["error_type"] == "blank_message"
    assert payload["argument_summary"]["message_length"] == 3


def test_chat_send_capability_does_not_expose_category_or_reply_api() -> None:
    async def fake_publish(event: AgentEvent) -> EventPublishResult:
        return EventPublishResult(True, event.event_id, "queued")

    runtime = PluginRuntime(publish=fake_publish)

    assert "category" not in inspect.signature(runtime.capabilities.chat.send).parameters
    assert not hasattr(runtime.capabilities.chat, "reply")


def test_capability_returns_failure_result_and_logs_error_type() -> None:
    class FakeControlClient:
        def announce(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
            raise ControlClientError(
                operation="POST /server/announce",
                category="transport",
                endpoint="/server/announce",
                error_type="connection_failed",
            )

    async def fake_publish(event: AgentEvent) -> EventPublishResult:
        return EventPublishResult(True, event.event_id, "queued")

    async def fake_run_blocking(function: Any, /, *args: Any, **kwargs: Any) -> Any:
        return function(*args, **kwargs)

    runtime = PluginRuntime(
        publish=fake_publish,
        control_client_factory=FakeControlClient,  # type: ignore[arg-type]
        run_blocking=fake_run_blocking,
    )

    result = run(runtime.capabilities.chat.send("hello"))

    assert result.ok is False
    assert result.operation == "send"
    assert result.error_type == "connection_failed"


def test_server_status_capability_calls_control_client() -> None:
    class FakeControlClient:
        def status(self) -> dict[str, Any]:
            return {"ok": True, "body": {"running": True}}

    async def fake_publish(event: AgentEvent) -> EventPublishResult:
        return EventPublishResult(True, event.event_id, "queued")

    async def fake_run_blocking(function: Any, /, *args: Any, **kwargs: Any) -> Any:
        return function(*args, **kwargs)

    runtime = PluginRuntime(
        publish=fake_publish,
        control_client_factory=FakeControlClient,  # type: ignore[arg-type]
        run_blocking=fake_run_blocking,
    )

    result = run(runtime.capabilities.server.status())

    assert result == CapabilityResult(
        ok=True,
        capability="server",
        operation="status",
        elapsed_ms=result.elapsed_ms,
        response={"ok": True, "body": {"running": True}},
    )
