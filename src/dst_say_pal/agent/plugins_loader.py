from __future__ import annotations

from collections.abc import Iterable, Mapping

from dst_say_pal.agent.config import PluginConfig
from dst_say_pal.agent.plugins_registry import BUILTIN_PLUGIN_REGISTRY, PluginFactory
from dst_say_pal.agent.plugins_runtime import PluginRuntime
from dst_say_pal.agent.plugins_core import AgentPlugin


class PluginLoadError(ValueError):
    """Raised when an Agent plugin config item cannot be loaded."""


def load_plugins(
    plugins: Iterable[PluginConfig],
    runtime: PluginRuntime,
    *,
    registry: Mapping[str, PluginFactory] | None = None,
) -> tuple[AgentPlugin, ...]:
    plugin_registry = registry or BUILTIN_PLUGIN_REGISTRY
    loaded: list[AgentPlugin] = []
    for index, plugin_config in enumerate(plugins):
        if not plugin_config.enabled:
            continue
        factory = plugin_registry.get(plugin_config.type)
        if factory is None:
            raise PluginLoadError(
                f"{_plugin_label(index, plugin_config)} has unknown plugin type {plugin_config.type!r}"
            )
        try:
            loaded.append(factory(plugin_config, runtime))
        except Exception as exc:
            raise PluginLoadError(
                f"{_plugin_label(index, plugin_config)} type {plugin_config.type!r} failed to load: {exc}"
            ) from exc
    return tuple(loaded)


def _plugin_label(index: int, plugin_config: PluginConfig) -> str:
    if plugin_config.name:
        return f"plugin item at index {index} (name={plugin_config.name!r})"
    return f"plugin item at index {index}"
