from __future__ import annotations

import asyncio
import logging

from dst_say_pal.agent.bus import AgentEventBus
from dst_say_pal.agent.config import AgentHostConfig
from dst_say_pal.agent.event_model import CHAT_MESSAGE_EVENT, AgentEvent
from dst_say_pal.agent.host import AgentHost
from dst_say_pal.agent.runner import LOG_FORMAT, build_long_running_host, configure_logging, main
from dst_say_pal.agent.state import InMemoryAgentState


class FlushCountingState(InMemoryAgentState):
    def __init__(self) -> None:
        super().__init__()
        self.flush_count = 0

    def flush(self) -> None:
        self.flush_count += 1


class FakeEventSource:
    def __init__(self, bus: AgentEventBus, event: AgentEvent) -> None:
        self.bus = bus
        self.event = event
        self.started = False
        self.stopped = False
        self._stop_event: asyncio.Event | None = None

    async def start(self) -> None:
        self.started = True
        self._stop_event = asyncio.Event()
        await self.bus.publish(self.event)
        await self._stop_event.wait()

    async def stop(self) -> None:
        self.stopped = True
        if self._stop_event is not None:
            self._stop_event.set()


def test_agent_configure_logging_uses_readable_terminal_format(monkeypatch) -> None:
    captured: dict[str, object] = {}

    def fake_basic_config(**kwargs: object) -> None:
        captured.update(kwargs)

    monkeypatch.setattr(logging, "basicConfig", fake_basic_config)

    logger = configure_logging()

    assert logger.name == "dst_say_pal.agent"
    assert captured["level"] == logging.INFO
    assert captured["format"] == LOG_FORMAT
    assert LOG_FORMAT == "%(asctime)s [%(levelname)s] %(name)s: %(message)s"


def test_agent_host_owns_event_bus_lifecycle_and_status_metrics() -> None:
    async def scenario() -> tuple[FakeEventSource, dict[str, object], dict[str, object], InMemoryAgentState]:
        state = InMemoryAgentState()
        bus = AgentEventBus(state=state)
        event = AgentEvent.create(
            source="fake-source",
            type=CHAT_MESSAGE_EVENT,
            event_id="event-1",
            payload={"message": "hello"},
            created_at=1.0,
        )
        source = FakeEventSource(bus, event)
        host = AgentHost(
            config=AgentHostConfig(enable_event_bus=True),
            decision_provider=object(),  # type: ignore[arg-type]
            state=state,
            event_bus=bus,
            event_sources=(source,),
        )

        await host.start()
        for _ in range(20):
            if state.has_processed("event-1"):
                break
            await asyncio.sleep(0.01)
        running = host.status()
        await host.shutdown()
        stopped = host.status()
        return source, running, stopped, state

    source, running, stopped, state = asyncio.run(scenario())

    assert source.started is True
    assert source.stopped is True
    assert state.has_processed("event-1")
    assert running["status"] == "running"
    assert running["event_source_count"] == 1
    assert running["active_event_source_count"] == 1
    assert running["event_bus"]["status"] == "running"  # type: ignore[index]
    assert running["event_bus"]["metrics"]["processed"] == 1  # type: ignore[index]
    assert stopped["status"] == "ready"
    assert stopped["event_bus"]["status"] == "stopped"  # type: ignore[index]


def test_runner_builds_event_bus_host_with_chat_source_and_default_rule_plugin() -> None:
    host = build_long_running_host(
        AgentHostConfig(
            enable_event_bus=True,
            enable_chat_trigger=False,
            enable_periodic_observation=False,
        )
    )

    status = host.status()

    assert status["event_bus"] is not None
    assert status["event_bus"]["plugin_count"] == 1  # type: ignore[index]
    assert status["event_source_count"] == 1
    assert status["trigger_count"] == 0


def test_agent_host_run_until_cancelled_gracefully_stops_sources_and_flushes_state() -> None:
    async def scenario() -> tuple[FakeEventSource, bool, FlushCountingState]:
        state = FlushCountingState()
        bus = AgentEventBus(state=state)
        event = AgentEvent.create(
            source="fake-source",
            type=CHAT_MESSAGE_EVENT,
            event_id="event-1",
            payload={"message": "hello"},
            created_at=1.0,
        )
        source = FakeEventSource(bus, event)
        host = AgentHost(
            config=AgentHostConfig(enable_event_bus=True),
            decision_provider=object(),  # type: ignore[arg-type]
            state=state,
            event_bus=bus,
            event_sources=(source,),
        )

        task = asyncio.create_task(host.run_until_cancelled())
        for _ in range(20):
            if state.has_processed("event-1"):
                break
            await asyncio.sleep(0.01)
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        return source, host.started, state

    source, started, state = asyncio.run(scenario())

    assert source.stopped is True
    assert started is False
    assert state.flush_count >= 1


def test_runner_main_handles_keyboard_interrupt_without_traceback(monkeypatch, caplog) -> None:
    def raise_interrupt(_coro: object) -> None:
        close = getattr(_coro, "close", None)
        if close is not None:
            close()
        raise KeyboardInterrupt

    monkeypatch.setattr("dst_say_pal.agent.runner.asyncio.run", raise_interrupt)

    with caplog.at_level("INFO", logger="dst_say_pal.agent"):
        exit_code = main(["--enable-event-bus"])

    assert exit_code == 0
    assert "stopped by interrupt" in caplog.text
