from __future__ import annotations

import importlib
import pathlib
import tomllib
from collections.abc import Mapping


PROJECT_ROOT = pathlib.Path(__file__).resolve().parents[1]


def test_distribution_metadata_uses_new_project_identity() -> None:
    pyproject = tomllib.loads((PROJECT_ROOT / "pyproject.toml").read_text(encoding="utf-8"))

    assert pyproject["project"]["name"] == "dst-say-pal"
    assert pyproject["tool"]["hatch"]["build"]["targets"]["wheel"]["packages"] == ["src/dst_say_pal"]


def test_console_scripts_use_only_dst_say_pal_namespaces() -> None:
    pyproject = tomllib.loads((PROJECT_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    scripts = pyproject["project"]["scripts"]

    assert scripts
    assert all(name.startswith("dst-say-pal-") for name in scripts)
    assert all(target.startswith("dst_say_pal.") for target in scripts.values())
    assert not any(name.startswith("dstds-") for name in scripts)
    assert not any("dstds_control" in target for target in scripts.values())
    assert _all_script_targets_are_importable(scripts)


def test_agent_package_does_not_export_legacy_policy_or_executor_api() -> None:
    agent_package = importlib.import_module("dst_say_pal.agent")

    legacy_exports = {
        "AgentPolicy",
        "AgentPolicyConfig",
        "DEFAULT_ACTION_ALLOWLIST",
        "MCPActionExecutor",
        "ControlClientActionExecutor",
        "FakeMCPActionExecutor",
        "dry_run_result",
    }

    assert not legacy_exports & set(agent_package.__all__)
    for name in legacy_exports:
        assert not hasattr(agent_package, name)


def test_readme_references_existing_api_example_name() -> None:
    readme = (PROJECT_ROOT / "README.md").read_text(encoding="utf-8")

    assert (PROJECT_ROOT / "api_config.json.example").exists()
    assert "api_config.json.example" in readme
    assert "dst_say_pal_api.json.example" not in readme
    assert "dst_say_pal_api.json" not in readme


def test_import_package_exists_without_legacy_compat_package() -> None:
    package = importlib.import_module("dst_say_pal")

    assert package.__version__ == "0.1.0"
    assert not (PROJECT_ROOT / "src" / "dstds_control").exists()


def _all_script_targets_are_importable(scripts: Mapping[str, str]) -> bool:
    for target in scripts.values():
        module_name, function_name = target.split(":", maxsplit=1)
        module = importlib.import_module(module_name)
        if not callable(getattr(module, function_name)):
            return False
    return True
