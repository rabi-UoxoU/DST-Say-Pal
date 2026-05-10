from __future__ import annotations

from typing import Annotated

from pydantic import Field


ANNOUNCE_CATEGORY_PATTERN = r"^[A-Za-z0-9_.-]{1,128}$"
STRICT_EMPTY_OBJECT_SCHEMA = {
    "type": "object",
    "properties": {},
    "additionalProperties": False,
}

AnnounceMessage = Annotated[str, Field(max_length=500)]
AnnounceCategory = Annotated[str, Field(pattern=ANNOUNCE_CATEGORY_PATTERN)]
PositiveNumber = Annotated[float, Field(gt=0)]
NonNegativeInteger = Annotated[int, Field(ge=0, strict=True)]
