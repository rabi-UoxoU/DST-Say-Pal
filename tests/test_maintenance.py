from __future__ import annotations

import os
import shutil
from pathlib import Path

import pytest

from dst_say_pal import maintenance
from dst_say_pal.maintenance import (
    UPDATE_LOCK_FILENAME,
    UpdateServerLockError,
    WorkshopRepairError,
    WorkshopSteamClientMapping,
    acquire_update_server_lock,
    repair_workshop_steamclient,
    repair_workshop_steamclient_arch,
    workshop_steamclient_mappings,
)


def _write_file(path: Path, content: bytes, mtime_ns: int) -> None:
    path.parent.mkdir(parents=True)
    path.write_bytes(content)
    os.utime(path, ns=(mtime_ns, mtime_ns))


def _mapping(tmp_path: Path, arch: str) -> WorkshopSteamClientMapping:
    mappings = {mapping.arch: mapping for mapping in workshop_steamclient_mappings(tmp_path / "steam", tmp_path / "install")}
    return mappings[arch]


@pytest.mark.parametrize("arch", ["64", "32"])
def test_repair_workshop_steamclient_unchanged_does_not_write_target(tmp_path, arch) -> None:
    mapping = _mapping(tmp_path, arch)
    mtime_ns = 1_700_000_000_123_456_789
    _write_file(mapping.source, b"same", mtime_ns)
    _write_file(mapping.target, b"same", mtime_ns)
    before = mapping.target.stat()

    result = repair_workshop_steamclient_arch(mapping)

    after = mapping.target.stat()
    assert result.to_dict() == {
        "arch": arch,
        "source": str(mapping.source),
        "target": str(mapping.target),
        "action": "unchanged",
        "size": 4,
        "mtime_ns": mtime_ns,
    }
    assert after.st_size == before.st_size
    assert after.st_mtime_ns == before.st_mtime_ns
    assert mapping.target.read_bytes() == b"same"


@pytest.mark.parametrize("arch", ["64", "32"])
def test_repair_workshop_steamclient_copies_when_size_or_mtime_differs(tmp_path, arch) -> None:
    mapping = _mapping(tmp_path, arch)
    source_mtime_ns = 1_700_000_001_123_456_789
    _write_file(mapping.source, b"source content", source_mtime_ns)
    _write_file(mapping.target, b"old", 1_600_000_001_123_456_789)

    result = repair_workshop_steamclient_arch(mapping)

    target_stat = mapping.target.stat()
    assert result.arch == arch
    assert result.action == "copied"
    assert result.size == len(b"source content")
    assert result.mtime_ns == source_mtime_ns
    assert mapping.target.read_bytes() == b"source content"
    assert target_stat.st_size == mapping.source.stat().st_size
    assert target_stat.st_mtime_ns == mapping.source.stat().st_mtime_ns


def test_repair_workshop_steamclient_repairs_64_and_32_bit_targets(tmp_path) -> None:
    for index, mapping in enumerate(workshop_steamclient_mappings(tmp_path / "steam", tmp_path / "install")):
        _write_file(mapping.source, f"source {mapping.arch}".encode(), 1_700_000_002_000_000_000 + index)
        _write_file(mapping.target, b"old", 1_600_000_002_000_000_000 + index)

    results = repair_workshop_steamclient(tmp_path / "steam", tmp_path / "install")

    assert [result.arch for result in results] == ["64", "32"]
    assert [result.action for result in results] == ["copied", "copied"]
    for result in results:
        assert result.target.read_bytes() == result.source.read_bytes()


def test_repair_workshop_steamclient_source_missing_is_structured_error(tmp_path) -> None:
    mapping = _mapping(tmp_path, "64")
    _write_file(mapping.target, b"target", 1_700_000_003_123_456_789)

    with pytest.raises(WorkshopRepairError) as exc_info:
        repair_workshop_steamclient_arch(mapping)

    assert exc_info.value.to_dict() == {
        "error_type": "workshop_repair_failed",
        "arch": "64",
        "source": str(mapping.source),
        "target": str(mapping.target),
        "message": "source steamclient.so is missing",
    }
    assert not mapping.source.parent.exists()
    assert mapping.target.read_bytes() == b"target"


def test_repair_workshop_steamclient_target_missing_is_structured_error(tmp_path) -> None:
    mapping = _mapping(tmp_path, "32")
    _write_file(mapping.source, b"source", 1_700_000_004_123_456_789)

    with pytest.raises(WorkshopRepairError) as exc_info:
        repair_workshop_steamclient_arch(mapping)

    error = exc_info.value.to_dict()
    assert error["error_type"] == "workshop_repair_failed"
    assert error["arch"] == "32"
    assert error["source"] == str(mapping.source)
    assert error["target"] == str(mapping.target)
    assert error["message"] == "target steamclient.so is missing"
    assert not mapping.target.parent.exists()
    assert mapping.source.read_bytes() == b"source"


def test_repair_workshop_steamclient_copy_failure_is_structured_error(tmp_path, monkeypatch) -> None:
    mapping = _mapping(tmp_path, "64")
    _write_file(mapping.source, b"source", 1_700_000_005_123_456_789)
    _write_file(mapping.target, b"old", 1_600_000_005_123_456_789)

    def fail_copy2(source: Path, target: Path) -> None:
        raise OSError("disk full")

    monkeypatch.setattr(maintenance.shutil, "copy2", fail_copy2)

    with pytest.raises(WorkshopRepairError) as exc_info:
        repair_workshop_steamclient_arch(mapping)

    error = exc_info.value.to_dict()
    assert error["error_type"] == "workshop_repair_failed"
    assert error["arch"] == "64"
    assert error["source"] == str(mapping.source)
    assert error["target"] == str(mapping.target)
    assert error["message"] == "failed to copy steamclient.so: disk full"
    assert mapping.target.read_bytes() == b"old"


def test_repair_workshop_steamclient_metadata_verification_failure_is_structured_error(tmp_path, monkeypatch) -> None:
    mapping = _mapping(tmp_path, "32")
    _write_file(mapping.source, b"source", 1_700_000_006_123_456_789)
    _write_file(mapping.target, b"old", 1_600_000_006_123_456_789)

    def copy_without_metadata(source: Path, target: Path) -> Path:
        shutil.copyfile(source, target)
        os.utime(target, ns=(1_600_000_006_123_456_789, 1_600_000_006_123_456_789))
        return target

    monkeypatch.setattr(maintenance.shutil, "copy2", copy_without_metadata)

    with pytest.raises(WorkshopRepairError) as exc_info:
        repair_workshop_steamclient_arch(mapping)

    assert exc_info.value.to_dict() == {
        "error_type": "workshop_repair_failed",
        "arch": "32",
        "source": str(mapping.source),
        "target": str(mapping.target),
        "message": "copied target metadata did not match source",
    }


def test_update_server_lock_allows_only_one_holder_for_install_dir(tmp_path: Path) -> None:
    install_dir = tmp_path / "install"
    install_dir.mkdir()
    lock_path = install_dir / UPDATE_LOCK_FILENAME

    with acquire_update_server_lock(install_dir) as holder:
        assert holder.lock_path == lock_path
        assert lock_path.exists()

        with pytest.raises(UpdateServerLockError) as exc_info:
            acquire_update_server_lock(install_dir)

    assert exc_info.value.to_dict() == {
        "error_type": "update_lock_unavailable",
        "lock_path": str(lock_path),
        "reason": "another update-server operation already holds the install directory lock",
    }
    assert lock_path.exists()


def test_update_server_lock_conflict_does_not_execute_operation(tmp_path: Path) -> None:
    install_dir = tmp_path / "install"
    install_dir.mkdir()
    operation_ran = False

    with acquire_update_server_lock(install_dir):
        with pytest.raises(UpdateServerLockError):
            with acquire_update_server_lock(install_dir):
                operation_ran = True

    assert operation_ran is False


def test_update_server_lock_releases_after_success(tmp_path: Path) -> None:
    install_dir = tmp_path / "install"
    install_dir.mkdir()

    with acquire_update_server_lock(install_dir):
        pass

    with acquire_update_server_lock(install_dir) as holder:
        assert holder.lock_path == install_dir / UPDATE_LOCK_FILENAME


def test_update_server_lock_releases_after_exception(tmp_path: Path) -> None:
    install_dir = tmp_path / "install"
    install_dir.mkdir()

    with pytest.raises(RuntimeError, match="simulated failure"):
        with acquire_update_server_lock(install_dir):
            raise RuntimeError("simulated failure")

    with acquire_update_server_lock(install_dir) as holder:
        assert holder.lock_path == install_dir / UPDATE_LOCK_FILENAME
