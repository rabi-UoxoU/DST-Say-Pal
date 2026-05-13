from __future__ import annotations

from pydantic import BaseModel, Field


class RegenerateWorldRequest(BaseModel):
    timeout: float = Field(default=360.0, gt=0)


class CommandTimeoutRequest(BaseModel):
    timeout: float = Field(default=30.0, gt=0)


class AnnounceRequest(BaseModel):
    message: str = Field(default="", max_length=500)
    interval: float | None = Field(default=None, gt=0)
    category: str | None = Field(default=None, pattern=r"^[A-Za-z0-9_.-]{1,128}$")
    timeout: float = Field(default=10.0, gt=0)


class RollbackRequest(BaseModel):
    days: int = Field(default=1, ge=0)
    timeout: float = Field(default=180.0, gt=0)


class SkipRequest(BaseModel):
    days: float = Field(default=1.0, gt=0)
    timeout: float = Field(default=60.0, gt=0)


class CountPrefabRequest(BaseModel):
    prefab: str = Field(pattern=r"^[A-Za-z0-9_.-]{1,128}$")
    timeout: float = Field(default=15.0, gt=0)


class CountTagRequest(BaseModel):
    tag: str = Field(pattern=r"^[A-Za-z0-9_.-]{1,128}$")
    timeout: float = Field(default=15.0, gt=0)


class StopRequest(BaseModel):
    timeout: float | None = Field(default=None, gt=0)
    grace_timeout: float | None = Field(default=None, gt=0)
    kill_timeout: float = Field(default=30.0, gt=0)
    save: bool = True

    @property
    def effective_grace_timeout(self) -> float:
        return self.grace_timeout if self.grace_timeout is not None else (self.timeout or 300.0)


class ServerVersionResponse(BaseModel):
    app_id: str
    build_id: str
    install_dir: str
    manifest_path: str
    installationLayout: str
