from __future__ import annotations

import asyncio
import json
import logging
from pathlib import Path

from dst_say_pal.agent.bus import AgentEventBus
from dst_say_pal.agent.config import AgentHostConfig
from dst_say_pal.agent.event_model import CHAT_MESSAGE_EVENT, AgentEvent
from dst_say_pal.agent.events import ChatTriggeredEvent
from dst_say_pal.agent.host import AgentHost
from dst_say_pal.agent.plugins_core import PluginAck, PluginContext, PluginStatus
from dst_say_pal.agent.runner import LOG_FORMAT, build_long_running_host, configure_logging, main
from dst_say_pal.agent.state import InMemoryAgentState


class FlushCountingState(InMemoryAgentState):
    def __init__(self) -> None:
        super().__init__()
        self.flush_count = 0

    def flush(self) -> None:
        self.flush_count += 1


class LifecyclePlugin:
    type = "lifecycle"
    subscriptions = frozenset({"chat.message"})

    def __init__(self, name: str, bus: AgentEventBus, log: list[str], *, fail_start: bool = False) -> None:
        self.name = name
        self.bus = bus
        self.log = log
        self.fail_start = fail_start
        self.started = False
        self.stopped = False

    async def start(self) -> None:
        self.log.append(f"start:{self.name}:{self.bus.status()['status']}")
        if self.fail_start:
            raise RuntimeError(f"{self.name} failed")
        self.started = True

    async def stop(self) -> None:
        self.log.append(f"stop:{self.name}:{self.bus.status()['status']}")
        self.stopped = True

    def status(self) -> PluginStatus:
        return PluginStatus(state="running" if self.started and not self.stopped else "idle")

    async def accept_event(self, event: AgentEvent, context: PluginContext) -> PluginAck:
        return PluginAck.accepted(reason="ok")


class PublishOnStartPlugin:
    type = "publish-on-start"
    name = "publish-on-start"
    subscriptions = frozenset()

    def __init__(self, bus: AgentEventBus, event: AgentEvent) -> None:
        self.bus = bus
        self.event = event
        self.started = False
        self.stopped = False

    async def start(self) -> None:
        self.started = True
        await self.bus.publish(self.event)

    async def stop(self) -> None:
        self.stopped = True

    def status(self) -> PluginStatus:
        return PluginStatus(state="running" if self.started and not self.stopped else "idle")

    async def accept_event(self, event: AgentEvent, context: PluginContext) -> PluginAck:
        return PluginAck.ignored(reason="source_plugin")


class PublishCandidateOnStartTrigger:
    def __init__(self, event: ChatTriggeredEvent) -> None:
        self.event = event
        self.started = False
        self.stopped = False

    async def start(self, emit) -> None:  # noqa: ANN001
        self.started = True
        await emit(self.event)

    async def stop(self) -> None:
        self.stopped = True


def test_agent_configure_logging_uses_readable_terminal_format(monkeypatch) -> None:
    captured: dict[str, object] = {}

    def fake_basic_config(**kwargs: object) -> None:
        captured.update(kwargs)

    monkeypatch.setattr(logging, "basicConfig", fake_basic_config)

    logger = configure_logging()

    assert logger.name == "dst_say_pal.agent"
    assert captured["level"] == logging.WARNING
    assert captured["format"] == LOG_FORMAT
    assert LOG_FORMAT == "%(asctime)s [%(levelname)s] %(name)s: %(message)s"
    assert logger.level == logging.INFO


def test_agent_configure_logging_scopes_debug_to_application_logger(monkeypatch) -> None:
    captured: dict[str, object] = {}

    def fake_basic_config(**kwargs: object) -> None:
        captured.update(kwargs)

    monkeypatch.setattr(logging, "basicConfig", fake_basic_config)

    logger = configure_logging("DEBUG")

    assert captured["level"] == logging.WARNING
    assert logger.name == "dst_say_pal.agent"
    assert logger.level == logging.DEBUG
    assert logging.getLogger("dst_say_pal.agent.plugins").getEffectiveLevel() == logging.DEBUG


def test_agent_configure_logging_rejects_unknown_level() -> None:
    try:
        configure_logging("NOPE")
    except ValueError as exc:
        assert "unknown log level: NOPE" in str(exc)
    else:  # pragma: no cover - assertion clarity
        raise AssertionError("configure_logging accepted an unknown level")


def test_agent_host_owns_event_bus_and_plugin_source_lifecycle() -> None:
    async def scenario() -> tuple[PublishOnStartPlugin, dict[str, object], dict[str, object], InMemoryAgentState]:
        state = InMemoryAgentState()
        bus = AgentEventBus(state=state)
        event = AgentEvent.create(
            source="fake-source",
            type=CHAT_MESSAGE_EVENT,
            event_id="event-1",
            payload={"message": "hello"},
            created_at=1.0,
        )
        source = PublishOnStartPlugin(bus, event)
        bus.plugins = (source,)
        host = AgentHost(
            config=AgentHostConfig(),
            state=state,
            event_bus=bus,
            plugins=(source,),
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
    assert running["event_bus"]["status"] == "running"  # type: ignore[index]
    assert running["event_bus"]["metrics"]["processed"] == 1  # type: ignore[index]
    assert stopped["status"] == "ready"
    assert stopped["event_bus"]["status"] == "stopped"  # type: ignore[index]


def test_runner_builds_event_bus_host_with_default_rule_plugin_without_event_source() -> None:
    host = build_long_running_host(AgentHostConfig())

    status = host.status()

    assert status["event_bus"] is not None
    assert status["event_bus"]["plugin_count"] == 1  # type: ignore[index]
    assert status["trigger_count"] == 0
    assert status["plugins"][0]["type"] == "chat_command_rules"  # type: ignore[index]


def test_agent_host_starts_bus_before_plugins_and_stops_plugins_before_bus() -> None:
    async def scenario() -> tuple[list[str], dict[str, object], dict[str, object]]:
        log: list[str] = []
        state = FlushCountingState()
        bus = AgentEventBus(state=state)
        first = LifecyclePlugin("first", bus, log)
        second = LifecyclePlugin("second", bus, log)
        bus.plugins = (first, second)
        host = AgentHost(
            config=AgentHostConfig(),
            state=state,
            event_bus=bus,
            plugins=(first, second),
        )

        await host.start()
        running = host.status()
        await host.shutdown()
        stopped = host.status()
        return log, running, stopped

    log, running, stopped = asyncio.run(scenario())

    assert log == [
        "start:first:running",
        "start:second:running",
        "stop:second:running",
        "stop:first:running",
    ]
    assert [plugin["state"] for plugin in running["plugins"]] == ["running", "running"]  # type: ignore[index]
    assert stopped["event_bus"]["status"] == "stopped"  # type: ignore[index]


def test_agent_host_cleans_up_started_plugins_and_bus_when_plugin_start_fails() -> None:
    async def scenario() -> tuple[list[str], bool, bool, bool]:
        log: list[str] = []
        bus = AgentEventBus()
        started = LifecyclePlugin("started", bus, log)
        failing = LifecyclePlugin("failing", bus, log, fail_start=True)
        bus.plugins = (started, failing)
        host = AgentHost(
            config=AgentHostConfig(),
            event_bus=bus,
            plugins=(started, failing),
        )

        try:
            await host.start()
        except RuntimeError:
            pass
        return log, started.stopped, bus.started, host.started

    log, started_stopped, bus_started, host_started = asyncio.run(scenario())

    assert log == [
        "start:started:running",
        "start:failing:running",
        "stop:started:running",
    ]
    assert started_stopped is True
    assert bus_started is False
    assert host_started is False


def test_agent_host_run_until_cancelled_gracefully_stops_plugins_and_flushes_state() -> None:
    async def scenario() -> tuple[PublishOnStartPlugin, bool, FlushCountingState]:
        state = FlushCountingState()
        bus = AgentEventBus(state=state)
        event = AgentEvent.create(
            source="fake-source",
            type=CHAT_MESSAGE_EVENT,
            event_id="event-1",
            payload={"message": "hello"},
            created_at=1.0,
        )
        source = PublishOnStartPlugin(bus, event)
        bus.plugins = (source,)
        host = AgentHost(
            config=AgentHostConfig(),
            state=state,
            event_bus=bus,
            plugins=(source,),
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


def test_agent_host_trigger_callback_publishes_candidate_events_to_bus() -> None:
    async def scenario() -> tuple[PublishCandidateOnStartTrigger, InMemoryAgentState, dict[str, object]]:
        state = InMemoryAgentState()
        event = ChatTriggeredEvent.create(
            player="Wendy",
            message="hello",
            chat_event_id="trigger-chat-1",
            detected_at=1.0,
        )
        trigger = PublishCandidateOnStartTrigger(event)
        plugin = LifecyclePlugin("consumer", AgentEventBus(state=state), [])
        bus = AgentEventBus(state=state, plugins=(plugin,))
        plugin.bus = bus
        host = AgentHost(
            config=AgentHostConfig(),
            state=state,
            event_bus=bus,
            plugins=(plugin,),
            triggers=(trigger,),
        )

        await host.start()
        for _ in range(20):
            if state.has_processed("trigger-chat-1"):
                break
            await asyncio.sleep(0.01)
        running = host.status()
        await host.shutdown()
        return trigger, state, running

    trigger, state, running = asyncio.run(scenario())

    assert trigger.started is True
    assert trigger.stopped is True
    assert state.has_processed("trigger-chat-1")
    assert running["event_bus"]["metrics"]["processed"] == 1  # type: ignore[index]
    assert running["event_bus"]["metrics"]["ack_accepted"] == 1  # type: ignore[index]


def test_runner_main_handles_keyboard_interrupt_without_traceback(monkeypatch, caplog, tmp_path: Path) -> None:
    def raise_interrupt(_coro: object) -> None:
        close = getattr(_coro, "close", None)
        if close is not None:
            close()
        raise KeyboardInterrupt

    monkeypatch.setattr("dst_say_pal.agent.runner.asyncio.run", raise_interrupt)
    config_path = tmp_path / "agent.json"
    config_path.write_text(
        json.dumps({"message_bus": {}, "plugins": [{"type": "chat_command_rules"}]}),
        encoding="utf-8",
    )

    with caplog.at_level("INFO", logger="dst_say_pal.agent"):
        exit_code = main(["--config", str(config_path)])

    assert exit_code == 0
    assert "stopped by interrupt" in caplog.text
