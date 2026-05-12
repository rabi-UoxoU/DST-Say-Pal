from __future__ import annotations

import errno
import fcntl
import shutil
from dataclasses import dataclass
from os import stat_result
from pathlib import Path
from typing import Literal

WORKSHOP_REPAIR_ERROR_TYPE = "workshop_repair_failed"
UPDATE_LOCK_ERROR_TYPE = "update_lock_unavailable"
UPDATE_LOCK_FILENAME = ".dst-say-pal-update.lock"

WorkshopArch = Literal["64", "32"]
WorkshopRepairAction = Literal["unchanged", "copied"]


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


class UpdateServerLock:
    def __init__(self, lock_path: Path, file_handle: object) -> None:
        self.lock_path = lock_path
        self._file_handle = file_handle
        self._released = False

    def __enter__(self) -> UpdateServerLock:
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


def acquire_update_server_lock(install_dir: Path) -> UpdateServerLock:
    lock_path = Path(install_dir) / UPDATE_LOCK_FILENAME
    try:
        file_handle = lock_path.open("a+", encoding="utf-8")
    except OSError as exc:
        raise UpdateServerLockError(
            lock_path=lock_path,
            reason=f"failed to open update lock file: {exc}",
        ) from exc

    try:
        fcntl.flock(file_handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as exc:
        file_handle.close()
        if exc.errno in {errno.EACCES, errno.EAGAIN}:
            raise UpdateServerLockError(
                lock_path=lock_path,
                reason="another update-server operation already holds the install directory lock",
            ) from exc
        raise UpdateServerLockError(
            lock_path=lock_path,
            reason=f"failed to acquire update lock: {exc}",
        ) from exc

    return UpdateServerLock(lock_path, file_handle)


def workshop_steamclient_mappings(steam_dir: Path, install_dir: Path) -> tuple[WorkshopSteamClientMapping, ...]:
    steam_dir = Path(steam_dir)
    install_dir = Path(install_dir)
    return (
        WorkshopSteamClientMapping(
            arch="64",
            source=steam_dir / "steamcmd" / "linux64" / "steamclient.so",
            target=install_dir / "bin64" / "lib64" / "steamclient.so",
        ),
        WorkshopSteamClientMapping(
            arch="32",
            source=steam_dir / "steamcmd" / "linux32" / "steamclient.so",
            target=install_dir / "bin" / "lib32" / "steamclient.so",
        ),
    )


def repair_workshop_steamclient(steam_dir: Path, install_dir: Path) -> tuple[WorkshopRepairResult, ...]:
    return tuple(
        repair_workshop_steamclient_arch(mapping)
        for mapping in workshop_steamclient_mappings(steam_dir, install_dir)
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
