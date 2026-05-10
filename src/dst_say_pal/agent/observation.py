from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass
from typing import Any, Protocol

from dst_say_pal.agent.events import PeriodicObservationEvent, stable_event_id
from dst_say_pal.agent.state import InMemoryAgentState
from dst_say_pal.control_client import ControlClient


AsyncSleeper = Callable[[float], Awaitable[None]]
ObservationSink = Callable[[PeriodicObservationEvent], Awaitable[dict[str, object]] | dict[str, object] | None]


class StatusClient(Protocol):
    def status(self) -> Mapping[str, Any]: ...


class ObservationProvider(Protocol):
    name: str

    def collect(self, *, observed_at: float) -> Iterable["ObservationSnapshot"]: ...


@dataclass(frozen=True, slots=True)
class ObservationThresholds:
    health_min: float = 30.0
    hunger_min: float = 25.0
    sanity_min: float = 25.0


@dataclass(frozen=True, slots=True)
class ObservationSnapshot:
    provider: str
    metric: str
    value: object
    unhealthy: bool
    observed_at: float
    threshold: object | None = None
    player: str | None = None
    details: Mapping[str, Any] | None = None

    @property
    def condition_id(self) -> str:
        subject = self.player or "global"
        return f"{self.provider}:{subject}:{self.metric}"

    def to_observation(self, *, active_since: float | None = None) -> dict[str, Any]:
        observation: dict[str, Any] = {
            "provider": self.provider,
            "metric": self.metric,
            "value": self.value,
            "unhealthy": self.unhealthy,
            "observed_at": self.observed_at,
            "condition_id": self.condition_id,
        }
        if self.threshold is not None:
            observation["threshold"] = self.threshold
        if self.player is not None:
            observation["player"] = self.player
        if active_since is not None:
            observation["active_since"] = active_since
            observation["duration_seconds"] = max(0.0, self.observed_at - active_since)
        if self.details:
            observation["details"] = dict(self.details)
        return observation


@dataclass(slots=True)
class _ConditionState:
    active_since: float
    last_seen_at: float
    last_emitted_at: float | None = None


class SustainedConditionDetector:
    def __init__(
        self,
        *,
        sustained_seconds: float,
        cooldown_seconds: float,
    ) -> None:
        if sustained_seconds < 0:
            raise ValueError("sustained_seconds must be zero or greater")
        if cooldown_seconds < 0:
            raise ValueError("cooldown_seconds must be zero or greater")
        self.sustained_seconds = sustained_seconds
        self.cooldown_seconds = cooldown_seconds
        self._conditions: dict[str, _ConditionState] = {}

    def evaluate(self, snapshot: ObservationSnapshot) -> PeriodicObservationEvent | None:
        condition_id = snapshot.condition_id
        if not snapshot.unhealthy:
            self._conditions.pop(condition_id, None)
            return None

        condition = self._conditions.get(condition_id)
        if condition is None:
            condition = _ConditionState(active_since=snapshot.observed_at, last_seen_at=snapshot.observed_at)
            self._conditions[condition_id] = condition
        else:
            condition.last_seen_at = snapshot.observed_at

        if snapshot.observed_at - condition.active_since < self.sustained_seconds:
            return None
        if condition.last_emitted_at is not None and snapshot.observed_at - condition.last_emitted_at < self.cooldown_seconds:
            return None

        condition.last_emitted_at = snapshot.observed_at
        observation = snapshot.to_observation(active_since=condition.active_since)
        observation_id = stable_event_id(
            "observation",
            {
                "condition_id": condition_id,
                "active_since": condition.active_since,
                "emitted_at": snapshot.observed_at,
            },
        )
        return PeriodicObservationEvent.create(
            player=snapshot.player,
            observations=(observation,),
            observation_id=observation_id,
            detected_at=snapshot.observed_at,
        )


class StatusObservationProvider:
    name = "status"

    def __init__(
        self,
        client: StatusClient | None = None,
        *,
        thresholds: ObservationThresholds | None = None,
    ) -> None:
        self.client = client or ControlClient()
        self.thresholds = thresholds or ObservationThresholds()

    def collect(self, *, observed_at: float) -> Iterable[ObservationSnapshot]:
        return normalize_status_response(self.client.status(), observed_at=observed_at, thresholds=self.thresholds)


class ObservationTrigger:
    def __init__(
        self,
        *,
        providers: Sequence[ObservationProvider],
        state: InMemoryAgentState,
        interval_seconds: float,
        detector: SustainedConditionDetector,
        sleeper: AsyncSleeper = asyncio.sleep,
        clock: Callable[[], float] = time.time,
        logger: logging.Logger | None = None,
    ) -> None:
        if interval_seconds <= 0:
            raise ValueError("interval_seconds must be greater than zero")
        if not providers:
            raise ValueError("at least one observation provider is required")
        self.providers = tuple(providers)
        self.state = state
        self.interval_seconds = interval_seconds
        self.detector = detector
        self.sleeper = sleeper
        self.clock = clock
        self.logger = logger or logging.getLogger("dst_say_pal.agent.observation")
        self._stop_event = asyncio.Event()

    async def start(self, emit: ObservationSink) -> None:
        self._stop_event.clear()
        while not self._stop_event.is_set():
            await self.poll_once(emit)
            await self._sleep_until_next_poll()

    async def stop(self) -> None:
        self._stop_event.set()

    async def poll_once(self, emit: ObservationSink) -> None:
        observed_at = self.clock()
        for provider in self.providers:
            try:
                snapshots = tuple(provider.collect(observed_at=observed_at))
            except Exception as exc:
                self._record_provider_failure(provider.name, exc, observed_at)
                continue

            for snapshot in snapshots:
                event = self.detector.evaluate(snapshot)
                if event is None or self.state.has_processed(event.event_id):
                    continue
                result = emit(event)
                if isinstance(result, Awaitable):
                    await result

    async def _sleep_until_next_poll(self) -> None:
        sleep_task = asyncio.create_task(self.sleeper(self.interval_seconds))
        stop_task = asyncio.create_task(self._stop_event.wait())
        try:
            await asyncio.wait({sleep_task, stop_task}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in (sleep_task, stop_task):
                if not task.done():
                    task.cancel()
                    with suppress(asyncio.CancelledError):
                        await task

    def _record_provider_failure(self, provider_name: str, exc: Exception, observed_at: float) -> None:
        event_id = stable_event_id(
            "observation-failure",
            {"provider": provider_name, "observed_at": observed_at, "error_type": type(exc).__name__},
        )
        self.logger.warning("observation provider %s failed: %s", provider_name, exc)
        self.state.record_audit(
            correlation_id=f"corr-{event_id}",
            event_id=event_id,
            stage="observation_failure",
            outcome={
                "status": "failed",
                "provider": provider_name,
                "error_type": type(exc).__name__,
                "message": str(exc),
            },
        )


def normalize_status_response(
    response: Mapping[str, Any],
    *,
    observed_at: float,
    thresholds: ObservationThresholds | None = None,
) -> tuple[ObservationSnapshot, ...]:
    thresholds = thresholds or ObservationThresholds()
    body = _response_body(response)
    snapshots: list[ObservationSnapshot] = []

    if "running" in body:
        running = bool(body.get("running"))
        desired_running = body.get("desired_running")
        snapshots.append(
            ObservationSnapshot(
                provider="status",
                metric="server.running",
                value=running,
                threshold=True,
                unhealthy=not running and desired_running is not False,
                observed_at=observed_at,
                details={"desired_running": desired_running} if desired_running is not None else None,
            )
        )

    lifecycle_state = body.get("lifecycle_state")
    if isinstance(lifecycle_state, str):
        snapshots.append(
            ObservationSnapshot(
                provider="status",
                metric="server.lifecycle_state",
                value=lifecycle_state,
                threshold="not error",
                unhealthy=lifecycle_state.lower() in {"error", "failed", "crashed"},
                observed_at=observed_at,
            )
        )

    last_error = body.get("last_error")
    if last_error:
        snapshots.append(
            ObservationSnapshot(
                provider="status",
                metric="server.last_error",
                value=True,
                threshold=False,
                unhealthy=True,
                observed_at=observed_at,
                details={"last_error": str(last_error)},
            )
        )

    for player in _iter_players(body):
        snapshots.extend(_player_metric_snapshots(player, observed_at=observed_at, thresholds=thresholds))

    return tuple(snapshots)


def _response_body(response: Mapping[str, Any]) -> Mapping[str, Any]:
    body = response.get("body", response)
    if not isinstance(body, Mapping):
        return {}
    return body


def _iter_players(body: Mapping[str, Any]) -> Iterable[Mapping[str, Any]]:
    players = body.get("players")
    if not isinstance(players, Iterable) or isinstance(players, (str, bytes, Mapping)):
        return ()
    return tuple(player for player in players if isinstance(player, Mapping))


def _player_metric_snapshots(
    player: Mapping[str, Any],
    *,
    observed_at: float,
    thresholds: ObservationThresholds,
) -> tuple[ObservationSnapshot, ...]:
    player_name = _player_name(player)
    snapshots: list[ObservationSnapshot] = []
    for metric, threshold in (
        ("health", thresholds.health_min),
        ("hunger", thresholds.hunger_min),
        ("sanity", thresholds.sanity_min),
    ):
        value = _number(player.get(metric))
        if value is None:
            continue
        snapshots.append(
            ObservationSnapshot(
                provider="status",
                metric=f"player.{metric}",
                value=value,
                threshold=threshold,
                unhealthy=value < threshold,
                observed_at=observed_at,
                player=player_name,
            )
        )
    online = player.get("online")
    if isinstance(online, bool):
        snapshots.append(
            ObservationSnapshot(
                provider="status",
                metric="player.online",
                value=online,
                threshold=True,
                unhealthy=not online,
                observed_at=observed_at,
                player=player_name,
            )
        )
    return tuple(snapshots)


def _player_name(player: Mapping[str, Any]) -> str | None:
    for key in ("name", "player", "userid", "id"):
        value = player.get(key)
        if isinstance(value, str) and value:
            return value
    return None


def _number(value: object) -> float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int | float):
        return float(value)
    return None
