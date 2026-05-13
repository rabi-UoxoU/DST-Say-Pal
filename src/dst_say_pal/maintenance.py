from __future__ import annotations

import errno
import fcntl
import shutil
from dataclasses import dataclass
from enum import Enum
from os import stat_result
from pathlib import Path
from typing import Literal

WORKSHOP_REPAIR_ERROR_TYPE = "workshop_repair_failed"
UPDATE_LOCK_ERROR_TYPE = "update_lock_unavailable"
UPDATE_LOCK_FILENAME = ".dst-say-pal-update.lock"
MAINTENANCE_LOCK_ERROR_TYPE = "resource_locked"
STEAMCMD_LOCK_FILENAME = ".dst-say-pal-steamcmd.lock"
DST_DEDICATED_SERVER_APP_ID = "343050"
DST_DEDICATED_SERVER_MANIFEST_FILENAME = f"appmanifest_{DST_DEDICATED_SERVER_APP_ID}.acf"
SERVER_MANIFEST_INVALID_ERROR_TYPE = "server_manifest_invalid"

WorkshopArch = Literal["64", "32"]
WorkshopRepairAction = Literal["unchanged", "copied"]
MaintenanceLockResource = Literal["steamcmd_dir", "install_dir"]


class InstallationLayout(str, Enum):
    FORCED_INSTALL = "forced_install"
    STEAM_DEFAULT_LIBRARY = "steam_default_library"
    FORCED_INSTALL_TARGET = "forced_install_target"
    UNKNOWN = "unknown"


@dataclass(frozen=True, slots=True)
class InstallationLayoutInfo:
    layout: InstallationLayout
    install_dir: Path
    manifest_path: Path | None
    force_install_dir: bool


@dataclass(frozen=True, slots=True)
class WorkshopSteamClientMapping:
    arch: WorkshopArch
    source: Path
    target: Path


@dataclass(frozen=True, slots=True)
class WorkshopRepairResult:
    arch: WorkshopArch
    source: Path
    target: Path
    action: WorkshopRepairAction
    size: int
    mtime_ns: int

    def to_dict(self) -> dict[str, object]:
        return {
            "arch": self.arch,
            "source": str(self.source),
            "target": str(self.target),
            "action": self.action,
            "size": self.size,
            "mtime_ns": self.mtime_ns,
        }


class WorkshopRepairError(RuntimeError):
    error_type = WORKSHOP_REPAIR_ERROR_TYPE

    def __init__(self, *, arch: WorkshopArch, source: Path, target: Path, message: str) -> None:
        super().__init__(f"{self.error_type}: {message}")
        self.arch = arch
        self.source = source
        self.target = target
        self.message = message

    def to_dict(self) -> dict[str, object]:
        return {
            "error_type": self.error_type,
            "arch": self.arch,
            "source": str(self.source),
            "target": str(self.target),
            "message": self.message,
        }


class UpdateServerLockError(RuntimeError):
    error_type = UPDATE_LOCK_ERROR_TYPE

    def __init__(self, *, lock_path: Path, reason: str) -> None:
        super().__init__(f"{self.error_type}: {reason}")
        self.lock_path = lock_path
        self.reason = reason

    def to_dict(self) -> dict[str, object]:
        return {
            "error_type": self.error_type,
            "lock_path": str(self.lock_path),
            "reason": self.reason,
        }


class MaintenanceLockError(RuntimeError):
    error_type = MAINTENANCE_LOCK_ERROR_TYPE

    def __init__(
        self,
        *,
        resource: MaintenanceLockResource,
        lock_path: Path,
        message: str,
        retryable: bool = True,
        retry_after_seconds: int = 1,
    ) -> None:
        super().__init__(f"{self.error_type}: {message}")
        self.resource = resource
        self.lock_path = lock_path
        self.message = message
        self.retryable = retryable
        self.retry_after_seconds = retry_after_seconds

    def to_dict(self) -> dict[str, object]:
        return {
            "error_type": self.error_type,
            "locked_resource": self.resource,
            "resource": self.resource,
            "retryable": self.retryable,
            "retry_after_seconds": self.retry_after_seconds,
            "lock_path": str(self.lock_path),
            "message": self.message,
        }


class ServerManifestError(ValueError):
    def __init__(self, *, error_type: str, manifest_path: Path | None, message: str) -> None:
        super().__init__(f"{error_type}: {message}")
        self.error_type = error_type
        self.manifest_path = manifest_path
        self.message = message

    def to_dict(self) -> dict[str, object]:
        result: dict[str, object] = {
            "error_type": self.error_type,
            "message": self.message,
        }
        if self.manifest_path is not None:
            result["manifest_path"] = str(self.manifest_path)
        return result


class MaintenanceFileLock:
    def __init__(self, resource: MaintenanceLockResource, lock_path: Path, file_handle: object) -> None:
        self.resource = resource
        self.lock_path = lock_path
        self._file_handle = file_handle
        self._released = False

    def __enter__(self) -> MaintenanceFileLock:
        return self

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
        self.release()

    def release(self) -> None:
        if self._released:
            return
        try:
            fcntl.flock(self._file_handle.fileno(), fcntl.LOCK_UN)
        finally:
            self._file_handle.close()
            self._released = True


class MaintenanceLockSet:
    def __init__(self, steamcmd_lock: MaintenanceFileLock, install_lock: MaintenanceFileLock) -> None:
        self.steamcmd_lock = steamcmd_lock
        self.install_lock = install_lock

    @property
    def lock_paths(self) -> dict[str, Path]:
        return {
            "steamcmd_dir": self.steamcmd_lock.lock_path,
            "install_dir": self.install_lock.lock_path,
        }

    def __enter__(self) -> MaintenanceLockSet:
        return self

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
        self.release()

    def release(self) -> None:
        self.install_lock.release()
        self.steamcmd_lock.release()


UpdateServerLock = MaintenanceFileLock


def maintenance_lock_path(resource: MaintenanceLockResource, directory: Path) -> Path:
    if resource == "steamcmd_dir":
        return Path(directory) / STEAMCMD_LOCK_FILENAME
    if resource == "install_dir":
        return Path(directory) / UPDATE_LOCK_FILENAME
    raise ValueError(f"unsupported maintenance lock resource: {resource}")


def acquire_maintenance_lock(resource: MaintenanceLockResource, directory: Path) -> MaintenanceFileLock:
    lock_path = maintenance_lock_path(resource, directory)
    try:
        file_handle = lock_path.open("a+", encoding="utf-8")
    except OSError as exc:
        raise MaintenanceLockError(
            resource=resource,
            lock_path=lock_path,
            message=f"failed to open maintenance lock file: {exc}",
            retryable=False,
        ) from exc

    try:
        fcntl.flock(file_handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as exc:
        file_handle.close()
        if exc.errno in {errno.EACCES, errno.EAGAIN}:
            raise MaintenanceLockError(
                resource=resource,
                lock_path=lock_path,
                message=f"another maintenance operation already holds the {resource} lock",
            ) from exc
        raise MaintenanceLockError(
            resource=resource,
            lock_path=lock_path,
            message=f"failed to acquire maintenance lock: {exc}",
            retryable=False,
        ) from exc

    return MaintenanceFileLock(resource, lock_path, file_handle)


def acquire_installation_maintenance_locks(steamcmd_dir: Path, install_dir: Path) -> MaintenanceLockSet:
    steamcmd_lock = acquire_maintenance_lock("steamcmd_dir", steamcmd_dir)
    try:
        install_lock = acquire_maintenance_lock("install_dir", install_dir)
    except Exception:
        steamcmd_lock.release()
        raise
    return MaintenanceLockSet(steamcmd_lock, install_lock)


def acquire_update_server_lock(install_dir: Path) -> UpdateServerLock:
    try:
        return acquire_maintenance_lock("install_dir", install_dir)
    except MaintenanceLockError as exc:
        if exc.retryable:
            reason = "another update-server operation already holds the install directory lock"
        else:
            reason = exc.message.replace("maintenance", "update")
        raise UpdateServerLockError(lock_path=exc.lock_path, reason=reason) from exc


def resolve_server_version_installation_layout(install_dir: Path) -> InstallationLayoutInfo:
    install_dir = Path(install_dir)
    forced_manifest = forced_install_manifest_path(install_dir)
    if forced_manifest.exists():
        return InstallationLayoutInfo(
            layout=InstallationLayout.FORCED_INSTALL,
            install_dir=install_dir,
            manifest_path=forced_manifest,
            force_install_dir=True,
        )

    default_manifest = steam_default_library_manifest_path(install_dir)
    if default_manifest is not None and default_manifest.exists():
        return InstallationLayoutInfo(
            layout=InstallationLayout.STEAM_DEFAULT_LIBRARY,
            install_dir=install_dir,
            manifest_path=default_manifest,
            force_install_dir=False,
        )

    return InstallationLayoutInfo(
        layout=InstallationLayout.UNKNOWN,
        install_dir=install_dir,
        manifest_path=None,
        force_install_dir=False,
    )


def resolve_update_server_installation_layout(install_dir: Path) -> InstallationLayoutInfo:
    install_dir = Path(install_dir)
    forced_manifest = forced_install_manifest_path(install_dir)
    if forced_manifest.exists():
        return InstallationLayoutInfo(
            layout=InstallationLayout.FORCED_INSTALL,
            install_dir=install_dir,
            manifest_path=forced_manifest,
            force_install_dir=True,
        )

    default_manifest = steam_default_library_manifest_path(install_dir)
    if default_manifest is not None:
        return InstallationLayoutInfo(
            layout=InstallationLayout.STEAM_DEFAULT_LIBRARY,
            install_dir=install_dir,
            manifest_path=default_manifest if default_manifest.exists() else None,
            force_install_dir=False,
        )

    return InstallationLayoutInfo(
        layout=InstallationLayout.FORCED_INSTALL_TARGET,
        install_dir=install_dir,
        manifest_path=None,
        force_install_dir=True,
    )


def forced_install_manifest_path(install_dir: Path) -> Path:
    return Path(install_dir) / "steamapps" / DST_DEDICATED_SERVER_MANIFEST_FILENAME


def steam_default_library_manifest_path(install_dir: Path) -> Path | None:
    install_dir = Path(install_dir)
    if install_dir.parent.name != "common" or install_dir.parent.parent.name != "steamapps":
        return None
    return install_dir.parent.parent / DST_DEDICATED_SERVER_MANIFEST_FILENAME


def parse_server_manifest_build_id(manifest_path: Path) -> str:
    manifest_path = Path(manifest_path)
    try:
        content = manifest_path.read_text(encoding="utf-8")
    except OSError as exc:
        raise ServerManifestError(
            error_type=SERVER_MANIFEST_INVALID_ERROR_TYPE,
            manifest_path=manifest_path,
            message=f"failed to read DST Server app manifest: {exc}",
        ) from exc

    try:
        root = _parse_key_values(content)
    except ValueError as exc:
        raise ServerManifestError(
            error_type=SERVER_MANIFEST_INVALID_ERROR_TYPE,
            manifest_path=manifest_path,
            message=f"failed to parse DST Server app manifest: {exc}",
        ) from exc

    app_state = root.get("AppState")
    if not isinstance(app_state, dict):
        raise ServerManifestError(
            error_type=SERVER_MANIFEST_INVALID_ERROR_TYPE,
            manifest_path=manifest_path,
            message="DST Server app manifest does not contain an AppState block",
        )

    build_id = app_state.get("buildid")
    if not isinstance(build_id, str) or not build_id:
        raise ServerManifestError(
            error_type=SERVER_MANIFEST_INVALID_ERROR_TYPE,
            manifest_path=manifest_path,
            message="DST Server app manifest does not contain a valid buildid",
        )

    return build_id


def workshop_steamclient_mappings(steamcmd_dir: Path, install_dir: Path) -> tuple[WorkshopSteamClientMapping, ...]:
    steamcmd_dir = Path(steamcmd_dir)
    install_dir = Path(install_dir)
    return (
        WorkshopSteamClientMapping(
            arch="64",
            source=steamcmd_dir / "linux64" / "steamclient.so",
            target=install_dir / "bin64" / "lib64" / "steamclient.so",
        ),
        WorkshopSteamClientMapping(
            arch="32",
            source=steamcmd_dir / "linux32" / "steamclient.so",
            target=install_dir / "bin" / "lib32" / "steamclient.so",
        ),
    )


def repair_workshop_steamclient(steamcmd_dir: Path, install_dir: Path) -> tuple[WorkshopRepairResult, ...]:
    return tuple(
        repair_workshop_steamclient_arch(mapping)
        for mapping in workshop_steamclient_mappings(steamcmd_dir, install_dir)
    )


def repair_workshop_steamclient_arch(mapping: WorkshopSteamClientMapping) -> WorkshopRepairResult:
    source_stat = _stat_existing(mapping.source, mapping, "source")
    target_stat = _stat_existing(mapping.target, mapping, "target")

    if source_stat.st_size == target_stat.st_size and source_stat.st_mtime_ns == target_stat.st_mtime_ns:
        return WorkshopRepairResult(
            arch=mapping.arch,
            source=mapping.source,
            target=mapping.target,
            action="unchanged",
            size=source_stat.st_size,
            mtime_ns=source_stat.st_mtime_ns,
        )

    try:
        shutil.copy2(mapping.source, mapping.target)
    except OSError as exc:
        raise WorkshopRepairError(
            arch=mapping.arch,
            source=mapping.source,
            target=mapping.target,
            message=f"failed to copy steamclient.so: {exc}",
        ) from exc

    try:
        copied_stat = mapping.target.stat()
    except OSError as exc:
        raise WorkshopRepairError(
            arch=mapping.arch,
            source=mapping.source,
            target=mapping.target,
            message=f"failed to stat copied target: {exc}",
        ) from exc

    if copied_stat.st_size != source_stat.st_size or copied_stat.st_mtime_ns != source_stat.st_mtime_ns:
        raise WorkshopRepairError(
            arch=mapping.arch,
            source=mapping.source,
            target=mapping.target,
            message="copied target metadata did not match source",
        )

    return WorkshopRepairResult(
        arch=mapping.arch,
        source=mapping.source,
        target=mapping.target,
        action="copied",
        size=copied_stat.st_size,
        mtime_ns=copied_stat.st_mtime_ns,
    )


def _stat_existing(path: Path, mapping: WorkshopSteamClientMapping, role: Literal["source", "target"]) -> stat_result:
    try:
        return path.stat()
    except FileNotFoundError as exc:
        raise WorkshopRepairError(
            arch=mapping.arch,
            source=mapping.source,
            target=mapping.target,
            message=f"{role} steamclient.so is missing",
        ) from exc
    except OSError as exc:
        raise WorkshopRepairError(
            arch=mapping.arch,
            source=mapping.source,
            target=mapping.target,
            message=f"failed to stat {role} steamclient.so: {exc}",
        ) from exc


KeyValuesValue = str | dict[str, "KeyValuesValue"]


def _parse_key_values(content: str) -> dict[str, KeyValuesValue]:
    tokens = _tokenize_key_values(content)
    root: dict[str, KeyValuesValue] = {}
    index = 0

    while index < len(tokens):
        if tokens[index] == "}":
            raise ValueError("unexpected closing brace")
        if tokens[index] == "{":
            raise ValueError("unexpected opening brace")
        key = tokens[index]
        index += 1
        if index >= len(tokens):
            raise ValueError(f"missing value for key {key!r}")
        if tokens[index] == "{":
            value, index = _parse_key_values_block(tokens, index + 1)
        elif tokens[index] == "}":
            raise ValueError(f"missing value for key {key!r}")
        else:
            value = tokens[index]
            index += 1
        root[key] = value

    return root


def _parse_key_values_block(tokens: list[str], index: int) -> tuple[dict[str, KeyValuesValue], int]:
    block: dict[str, KeyValuesValue] = {}

    while index < len(tokens):
        token = tokens[index]
        index += 1
        if token == "}":
            return block, index
        if token == "{":
            raise ValueError("unexpected opening brace")
        if index >= len(tokens):
            raise ValueError(f"missing value for key {token!r}")
        if tokens[index] == "{":
            value, index = _parse_key_values_block(tokens, index + 1)
        elif tokens[index] == "}":
            raise ValueError(f"missing value for key {token!r}")
        else:
            value = tokens[index]
            index += 1
        block[token] = value

    raise ValueError("unclosed block")


def _tokenize_key_values(content: str) -> list[str]:
    tokens: list[str] = []
    index = 0
    length = len(content)

    while index < length:
        char = content[index]
        if char.isspace():
            index += 1
            continue
        if char in "{}":
            tokens.append(char)
            index += 1
            continue
        if char != '"':
            raise ValueError(f"unexpected character {char!r}")

        index += 1
        value_chars: list[str] = []
        while index < length:
            char = content[index]
            if char == "\\":
                index += 1
                if index >= length:
                    raise ValueError("unterminated escape sequence")
                value_chars.append(content[index])
                index += 1
                continue
            if char == '"':
                tokens.append("".join(value_chars))
                index += 1
                break
            value_chars.append(char)
            index += 1
        else:
            raise ValueError("unterminated quoted string")

    return tokens
