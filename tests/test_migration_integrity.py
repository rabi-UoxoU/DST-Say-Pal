from __future__ import annotations

import ast
from pathlib import Path
import tomllib


PROJECT_ROOT = Path(__file__).resolve().parents[1]
SRC_ROOT = PROJECT_ROOT / "src" / "dst_say_pal"
TEST_ROOT = PROJECT_ROOT / "tests"
OLD_TEST_ROOT = Path("/home/agent/dstds-control/tests")

APPLICABLE_OLD_TESTS = {
    "test_api.py": "test_api.py",
    "test_chat_stream.py": "test_chat_stream.py",
    "test_client.py": "test_client.py",
    "test_commands.py": "test_commands.py",
    "test_config.py": "test_config.py",
    "test_mcp_adapter.py": "test_mcp_adapter.py",
    "test_runtime.py": "test_runtime.py",
}

EXPECTED_TEST_IMPORT_TARGETS = (
    "dst_say_pal.api",
    "dst_say_pal.agent",
    "dst_say_pal.chat_stream",
    "dst_say_pal.cli",
    "dst_say_pal.commands",
    "dst_say_pal.config",
    "dst_say_pal.control_client",
    "dst_say_pal.mcp",
    "dst_say_pal.runtime",
)


def test_applicable_legacy_test_files_have_new_suite_counterparts() -> None:
    assert OLD_TEST_ROOT.exists()

    for old_name, new_name in APPLICABLE_OLD_TESTS.items():
        assert (OLD_TEST_ROOT / old_name).is_file()
        assert (TEST_ROOT / new_name).is_file()


def test_new_suite_covers_replatformed_modules_and_agent_boundary() -> None:
    imported_modules = {
        imported
        for test_file in _python_files(TEST_ROOT)
        for imported in _project_imports(test_file)
    }

    for expected in EXPECTED_TEST_IMPORT_TARGETS:
        assert any(imported == expected or imported.startswith(f"{expected}.") for imported in imported_modules)

    agent_tests = (TEST_ROOT / "test_agent.py").read_text(encoding="utf-8")
    assert "test_malformed_decision_is_rejected_before_policy_or_execution" in agent_tests
    assert "test_policy_denies_action_outside_allowlist_without_calling_executor" in agent_tests
    assert "test_dry_run_records_structured_execution_without_calling_executor" in agent_tests
    assert "test_executor_failure_is_returned_as_structured_failure" in agent_tests


def test_tests_import_new_package_without_legacy_compat_imports() -> None:
    for test_file in _python_files(TEST_ROOT):
        for node in ast.walk(ast.parse(test_file.read_text(encoding="utf-8"))):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert not alias.name.startswith("dstds_control")
            elif isinstance(node, ast.ImportFrom) and node.module is not None:
                assert not node.module.startswith("dstds_control")


def test_runtime_source_has_no_legacy_imports_or_reference_paths() -> None:
    forbidden_text = (
        "~/dst-control/",
        "/home/agent/dstds-control",
        "dstds_control",
        "references/",
    )

    for source_file in _python_files(SRC_ROOT):
        source = source_file.read_text(encoding="utf-8")
        for token in forbidden_text:
            assert token not in source, f"{source_file.relative_to(PROJECT_ROOT)} contains {token!r}"

        tree = ast.parse(source)
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert not alias.name.startswith("dstds_control")
                    assert not alias.name.startswith("references")
            elif isinstance(node, ast.ImportFrom) and node.module is not None:
                assert not node.module.startswith("dstds_control")
                assert not node.module.startswith("references")


def test_real_dst_e2e_is_not_part_of_default_test_suite() -> None:
    pyproject = tomllib.loads((PROJECT_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    markers = pyproject["tool"]["pytest"]["ini_options"]["markers"]
    assert any("e2e:" in marker and "DST_SAY_PAL_REAL_E2E=1" in marker for marker in markers)

    e2e_test = TEST_ROOT / "test_e2e_real_server.py"
    if e2e_test.exists():
        source = e2e_test.read_text(encoding="utf-8")
        assert "pytest.mark.e2e" in source
        assert "DST_SAY_PAL_REAL_E2E" in source
    else:
        assert (OLD_TEST_ROOT / "test_e2e_real_server.py").is_file()


def _python_files(root: Path) -> tuple[Path, ...]:
    return tuple(sorted(path for path in root.rglob("*.py") if "__pycache__" not in path.parts))


def _project_imports(test_file: Path) -> set[str]:
    modules: set[str] = set()
    tree = ast.parse(test_file.read_text(encoding="utf-8"))

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name.startswith("dst_say_pal"):
                    modules.add(alias.name)
        elif isinstance(node, ast.ImportFrom) and node.module and node.module.startswith("dst_say_pal"):
            modules.add(node.module)

    return modules
