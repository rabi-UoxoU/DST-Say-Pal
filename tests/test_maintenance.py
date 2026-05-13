from __future__ import annotations

import os
import shutil
from pathlib import Path

import pytest

from dst_say_pal import maintenance
from dst_say_pal.maintenance import (
    DST_DEDICATED_SERVER_APP_ID,
    DST_DEDICATED_SERVER_MANIFEST_FILENAME,
    InstallationLayout,
    MaintenanceLockError,
    ServerManifestError,
    STEAMCMD_LOCK_FILENAME,
    UPDATE_LOCK_FILENAME,
    UpdateServerLockError,
    WorkshopRepairError,
    WorkshopSteamClientMapping,
    acquire_installation_maintenance_locks,
    acquire_maintenance_lock,
    acquire_update_server_lock,
    parse_server_manifest_build_id,
    repair_workshop_steamclient,
    repair_workshop_steamclient_arch,
    resolve_server_version_installation_layout,
    resolve_update_server_installation_layout,
    workshop_steamclient_mappings,
)


def _write_file(path: Path, content: bytes, mtime_ns: int) -> None:
    path.parent.mkdir(parents=True)
    path.write_bytes(content)
    os.utime(path, ns=(mtime_ns, mtime_ns))


def _mapping(tmp_path: Path, arch: str) -> WorkshopSteamClientMapping:
    mappings = {
        mapping.arch: mapping for mapping in workshop_steamclient_mappings(tmp_path / "steamcmd", tmp_path / "install")
    }
    return mappings[arch]


def _write_manifest(path: Path, build_id: str = "18241536") -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        "\n".join(
            [
                '"AppState"',
                "{",
                f'    "appid" "{DST_DEDICATED_SERVER_APP_ID}"',
                '    "name" "Don\'t Starve Together Dedicated Server"',
                f'    "buildid" "{build_id}"',
                '    "InstalledDepots"',
                "    {",
                '        "343051"',
                "        {",
                '            "buildid" "nested-value-must-not-be-used"',
                "        }",
                "    }",
                "}",
                "",
            ]
        ),
        encoding="utf-8",
    )


def test_installation_layout_constants_are_centralized() -> None:
    assert DST_DEDICATED_SERVER_APP_ID == "343050"
    assert DST_DEDICATED_SERVER_MANIFEST_FILENAME == "appmanifest_343050.acf"


def test_server_version_layout_uses_forced_manifest_first(tmp_path: Path) -> None:
    install_dir = tmp_path / "server"
    forced_manifest = install_dir / "steamapps" / DST_DEDICATED_SERVER_MANIFEST_FILENAME
    _write_manifest(forced_manifest)

    info = resolve_server_version_installation_layout(install_dir)

    assert info.layout is InstallationLayout.FORCED_INSTALL
    assert info.install_dir == install_dir
    assert info.manifest_path == forced_manifest
    assert info.force_install_dir is True


def test_server_version_layout_uses_default_parent_manifest_only_under_steamapps_common(tmp_path: Path) -> None:
    install_dir = tmp_path / "Steam" / "steamapps" / "common" / "Don't Starve Together Dedicated Server"
    parent_manifest = install_dir.parent.parent / DST_DEDICATED_SERVER_MANIFEST_FILENAME
    _write_manifest(parent_manifest)

    info = resolve_server_version_installation_layout(install_dir)

    assert info.layout is InstallationLayout.STEAM_DEFAULT_LIBRARY
    assert info.manifest_path == parent_manifest
    assert info.force_install_dir is False


def test_server_version_layout_does_not_fallback_to_steamcmd_dir_or_library_root(tmp_path: Path) -> None:
    install_dir = tmp_path / "custom-server"
    unrelated_library_manifest = tmp_path / "Steam" / "steamapps" / DST_DEDICATED_SERVER_MANIFEST_FILENAME
    steamcmd_manifest = tmp_path / "steamcmd-standalone" / "steamapps" / DST_DEDICATED_SERVER_MANIFEST_FILENAME
    _write_manifest(unrelated_library_manifest)
    _write_manifest(steamcmd_manifest)

    info = resolve_server_version_installation_layout(install_dir)

    assert info.layout is InstallationLayout.UNKNOWN
    assert info.manifest_path is None
    assert info.force_install_dir is False


def test_server_version_layout_prefers_forced_when_both_manifests_exist(tmp_path: Path) -> None:
    install_dir = tmp_path / "Steam" / "steamapps" / "common" / "Don't Starve Together Dedicated Server"
    parent_manifest = install_dir.parent.parent / DST_DEDICATED_SERVER_MANIFEST_FILENAME
    forced_manifest = install_dir / "steamapps" / DST_DEDICATED_SERVER_MANIFEST_FILENAME
    _write_manifest(parent_manifest, "parent-build")
    _write_manifest(forced_manifest, "forced-build")

    info = resolve_server_version_installation_layout(install_dir)

    assert info.layout is InstallationLayout.FORCED_INSTALL
    assert info.manifest_path == forced_manifest
    assert parse_server_manifest_build_id(info.manifest_path) == "forced-build"


def test_update_server_layout_uses_forced_manifest_first(tmp_path: Path) -> None:
    install_dir = tmp_path / "server"
    forced_manifest = install_dir / "steamapps" / DST_DEDICATED_SERVER_MANIFEST_FILENAME
    _write_manifest(forced_manifest)

    info = resolve_update_server_installation_layout(install_dir)

    assert info.layout is InstallationLayout.FORCED_INSTALL
    assert info.manifest_path == forced_manifest
    assert info.force_install_dir is True


def test_update_server_layout_default_structure_does_not_require_parent_manifest(tmp_path: Path) -> None:
    install_dir = tmp_path / "Steam" / "steamapps" / "common" / "Don't Starve Together Dedicated Server"

    info = resolve_update_server_installation_layout(install_dir)

    assert info.layout is InstallationLayout.STEAM_DEFAULT_LIBRARY
    assert info.manifest_path is None
    assert info.force_install_dir is False


def test_update_server_layout_non_default_without_manifest_is_forced_target(tmp_path: Path) -> None:
    install_dir = tmp_path / "custom-server"

    info = resolve_update_server_installation_layout(install_dir)

    assert info.layout is InstallationLayout.FORCED_INSTALL_TARGET
    assert info.manifest_path is None
    assert info.force_install_dir is True


def test_update_server_layout_prefers_forced_when_both_manifests_exist(tmp_path: Path) -> None:
    install_dir = tmp_path / "Steam" / "steamapps" / "common" / "Don't Starve Together Dedicated Server"
    parent_manifest = install_dir.parent.parent / DST_DEDICATED_SERVER_MANIFEST_FILENAME
    forced_manifest = install_dir / "steamapps" / DST_DEDICATED_SERVER_MANIFEST_FILENAME
    _write_manifest(parent_manifest)
    _write_manifest(forced_manifest)

    info = resolve_update_server_installation_layout(install_dir)

    assert info.layout is InstallationLayout.FORCED_INSTALL
    assert info.manifest_path == forced_manifest
    assert info.force_install_dir is True


def test_parse_server_manifest_build_id_reads_top_level_app_state_buildid(tmp_path: Path) -> None:
    manifest_path = tmp_path / DST_DEDICATED_SERVER_MANIFEST_FILENAME
    _write_manifest(manifest_path, "18241536")

    assert parse_server_manifest_build_id(manifest_path) == "18241536"


@pytest.mark.parametrize(
    ("content", "message"),
    [
        ('"AppState"\n{\n    "appid" "343050"\n}\n', "valid buildid"),
        ('"AppState"\n{\n    "buildid" ""\n}\n', "valid buildid"),
        ('"AppState"\n{\n    "InstalledDepots" { "343051" { "buildid" "nested" } }\n}\n', "valid buildid"),
        ('"AppState"\n{\n    "buildid" "123"\n', "failed to parse"),
        ('"AppState"\n{\n    "buildid" 123\n}\n', "failed to parse"),
        ('"OtherState"\n{\n    "buildid" "123"\n}\n', "AppState block"),
    ],
)
def test_parse_server_manifest_build_id_rejects_invalid_manifest(tmp_path: Path, content: str, message: str) -> None:
    manifest_path = tmp_path / DST_DEDICATED_SERVER_MANIFEST_FILENAME
    manifest_path.write_text(content, encoding="utf-8")

    with pytest.raises(ServerManifestError) as exc_info:
        parse_server_manifest_build_id(manifest_path)

    assert exc_info.value.error_type == "server_manifest_invalid"
    assert exc_info.value.manifest_path == manifest_path
    assert message in exc_info.value.message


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
    steamcmd_dir = tmp_path / "steamcmd"
    for index, mapping in enumerate(workshop_steamclient_mappings(steamcmd_dir, tmp_path / "install")):
        _write_file(mapping.source, f"source {mapping.arch}".encode(), 1_700_000_002_000_000_000 + index)
        _write_file(mapping.target, b"old", 1_600_000_002_000_000_000 + index)

    results = repair_workshop_steamclient(steamcmd_dir, tmp_path / "install")

    assert [result.arch for result in results] == ["64", "32"]
    assert [result.action for result in results] == ["copied", "copied"]
    for result in results:
        assert result.target.read_bytes() == result.source.read_bytes()


def test_workshop_steamclient_mappings_use_package_manager_default_steamcmd_dir() -> None:
    steamcmd_dir = Path.home() / ".local" / "share" / "Steam" / "steamcmd"
    install_dir = Path.home() / ".local" / "share" / "Steam" / "steamapps" / "common" / "Don't Starve Together Dedicated Server"

    mappings = workshop_steamclient_mappings(steamcmd_dir, install_dir)

    assert mappings[0].source == steamcmd_dir / "linux64" / "steamclient.so"
    assert mappings[0].target == install_dir / "bin64" / "lib64" / "steamclient.so"
    assert mappings[1].source == steamcmd_dir / "linux32" / "steamclient.so"
    assert mappings[1].target == install_dir / "bin" / "lib32" / "steamclient.so"


def test_workshop_steamclient_mappings_use_standalone_steamcmd_dir() -> None:
    steamcmd_dir = Path("/home/steam/steamcmd-standalone")
    install_dir = Path("/srv/dst")

    mappings = workshop_steamclient_mappings(steamcmd_dir, install_dir)

    assert [mapping.source for mapping in mappings] == [
        Path("/home/steam/steamcmd-standalone/linux64/steamclient.so"),
        Path("/home/steam/steamcmd-standalone/linux32/steamclient.so"),
    ]


@pytest.mark.parametrize(
    ("arch", "expected_source"),
    [
        ("64", "steamcmd-standalone/linux64/steamclient.so"),
        ("32", "steamcmd-standalone/linux32/steamclient.so"),
    ],
)
def test_repair_workshop_steamclient_source_missing_reports_steamcmd_dir_path(
    tmp_path: Path, arch: str, expected_source: str
) -> None:
    mappings = {
        mapping.arch: mapping
        for mapping in workshop_steamclient_mappings(tmp_path / "steamcmd-standalone", tmp_path / "install")
    }
    mapping = mappings[arch]
    _write_file(mapping.target, b"target", 1_700_000_003_123_456_789)

    with pytest.raises(WorkshopRepairError) as exc_info:
        repair_workshop_steamclient_arch(mapping)

    error = exc_info.value.to_dict()
    assert error["source"] == str(tmp_path / expected_source)
    assert error["message"] == "source steamclient.so is missing"


def test_repair_workshop_steamclient_does_not_read_steam_library_root_source(tmp_path: Path) -> None:
    steamcmd_dir = tmp_path / "steamcmd-standalone"
    install_dir = tmp_path / "install"
    library_root_source = tmp_path / "Steam" / "steamcmd" / "linux64" / "steamclient.so"
    mapping = workshop_steamclient_mappings(steamcmd_dir, install_dir)[0]
    _write_file(library_root_source, b"library source must be ignored", 1_700_000_003_123_456_789)
    _write_file(mapping.target, b"target", 1_700_000_003_123_456_789)

    with pytest.raises(WorkshopRepairError) as exc_info:
        repair_workshop_steamclient_arch(mapping)

    error = exc_info.value.to_dict()
    assert error["source"] == str(steamcmd_dir / "linux64" / "steamclient.so")
    assert error["source"] != str(library_root_source)
    assert mapping.target.read_bytes() == b"target"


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


def test_maintenance_lock_allows_only_one_holder_for_steamcmd_dir(tmp_path: Path) -> None:
    steamcmd_dir = tmp_path / "steamcmd"
    steamcmd_dir.mkdir()
    lock_path = steamcmd_dir / STEAMCMD_LOCK_FILENAME

    with acquire_maintenance_lock("steamcmd_dir", steamcmd_dir) as holder:
        assert holder.resource == "steamcmd_dir"
        assert holder.lock_path == lock_path
        assert lock_path.exists()

        with pytest.raises(MaintenanceLockError) as exc_info:
            acquire_maintenance_lock("steamcmd_dir", steamcmd_dir)

    assert exc_info.value.to_dict() == {
        "error_type": "resource_locked",
        "locked_resource": "steamcmd_dir",
        "resource": "steamcmd_dir",
        "retryable": True,
        "retry_after_seconds": 1,
        "lock_path": str(lock_path),
        "message": "another maintenance operation already holds the steamcmd_dir lock",
    }
    assert lock_path.exists()


def test_maintenance_lock_allows_only_one_holder_for_install_dir(tmp_path: Path) -> None:
    install_dir = tmp_path / "install"
    install_dir.mkdir()
    lock_path = install_dir / UPDATE_LOCK_FILENAME

    with acquire_maintenance_lock("install_dir", install_dir) as holder:
        assert holder.resource == "install_dir"
        assert holder.lock_path == lock_path
        assert lock_path.exists()

        with pytest.raises(MaintenanceLockError) as exc_info:
            acquire_maintenance_lock("install_dir", install_dir)

    assert exc_info.value.resource == "install_dir"
    assert exc_info.value.lock_path == lock_path
    assert exc_info.value.retryable is True
    assert exc_info.value.retry_after_seconds == 1
    assert lock_path.exists()


def test_installation_maintenance_locks_release_steamcmd_when_install_dir_conflicts(tmp_path: Path) -> None:
    steamcmd_dir = tmp_path / "steamcmd"
    install_dir = tmp_path / "install"
    steamcmd_dir.mkdir()
    install_dir.mkdir()

    with acquire_maintenance_lock("install_dir", install_dir):
        with pytest.raises(MaintenanceLockError) as exc_info:
            acquire_installation_maintenance_locks(steamcmd_dir, install_dir)

        assert exc_info.value.resource == "install_dir"
        with acquire_maintenance_lock("steamcmd_dir", steamcmd_dir) as holder:
            assert holder.lock_path == steamcmd_dir / STEAMCMD_LOCK_FILENAME


def test_installation_maintenance_locks_use_fixed_steamcmd_then_install_order(monkeypatch, tmp_path: Path) -> None:
    events: list[str] = []
    active: set[str] = set()

    class FakeLock:
        def __init__(self, resource: str) -> None:
            self.resource = resource
            self.lock_path = tmp_path / f"{resource}.lock"

        def release(self) -> None:
            events.append(f"release:{self.resource}")
            active.remove(self.resource)

    def fake_acquire(resource: str, directory: Path) -> FakeLock:
        assert directory in {tmp_path / "steamcmd", tmp_path / "install"}
        events.append(f"acquire:{resource}")
        if resource == "install_dir":
            assert "steamcmd_dir" in active
        assert resource not in active
        active.add(resource)
        return FakeLock(resource)

    monkeypatch.setattr(maintenance, "acquire_maintenance_lock", fake_acquire)

    with acquire_installation_maintenance_locks(tmp_path / "steamcmd", tmp_path / "install"):
        assert active == {"steamcmd_dir", "install_dir"}

    assert events == [
        "acquire:steamcmd_dir",
        "acquire:install_dir",
        "release:install_dir",
        "release:steamcmd_dir",
    ]
    assert active == set()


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
