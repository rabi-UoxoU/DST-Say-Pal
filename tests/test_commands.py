from __future__ import annotations

import pytest

from dst_say_pal.commands import (
    build_announce,
    build_count_prefabs,
    build_count_tagged,
    build_rollback,
    build_shutdown,
    build_skip,
    lua_string,
)


def test_lua_string_escapes_control_chars_and_keeps_unicode() -> None:
    assert lua_string('hi "there"\\\n中文\t') == '"hi \\"there\\"\\\\\\n中文\\t"'
    assert lua_string("\x01") == '"\\001"'


def test_announce_builder_supports_cancel_and_optional_args() -> None:
    assert build_announce("") == 'c_announce("")'
    assert build_announce("hello", interval=60, category="system") == 'c_announce("hello", 60.0, "system")'
    assert build_announce("hello", category="system") == 'c_announce("hello", nil, "system")'


def test_count_builders_reject_lua_injection() -> None:
    assert build_count_prefabs("chester") == '__mcp_result = c_countprefabs("chester", false)'
    assert build_count_tagged("structure") == '__mcp_result = c_counttagged("structure", false)'

    with pytest.raises(ValueError):
        build_count_prefabs('chester"); c_shutdown(); --')


def test_numeric_builders_validate_ranges() -> None:
    assert build_rollback(0) == "c_rollback(0)"
    assert build_shutdown(False) == "c_shutdown(false)"
    assert build_skip(1.5) == "c_skip(1.5)"

    with pytest.raises(ValueError):
        build_rollback(-1)
    with pytest.raises(ValueError):
        build_skip(0)
