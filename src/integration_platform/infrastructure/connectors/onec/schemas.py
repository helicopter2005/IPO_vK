from typing import Annotated
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import BaseModel, Field, field_validator, model_validator

from integration_platform.infrastructure.connectors.core import ScheduleConfig
from integration_platform.infrastructure.connectors.network import UrlConnectionConfig

Identifier = Annotated[str, Field(pattern=r"^[^\W\d]\w*$", max_length=128)]


class Config(UrlConnectionConfig):
    idempotency_field: Identifier | None = None


class Secrets(BaseModel, extra="forbid"):
    username: str = Field(min_length=1)
    password: str = Field(min_length=1)


class ReadConfig(BaseModel, extra="forbid"):
    connection: str
    entity_set: Identifier
    id: str | None = None
    filter: str | None = None

    @model_validator(mode="after")
    def select_query(self):
        if (self.id is None) == (self.filter is None):
            raise ValueError("Specify exactly one of id or filter")
        return self


class LinkConfig(BaseModel, extra="forbid"):
    source_connection: str
    source_entity_type: str
    source_entity_id: str


class UpsertConfig(BaseModel, extra="forbid"):
    connection: str
    entity_set: Identifier
    link: LinkConfig
    data: dict


class PollConfig(ScheduleConfig):
    connection: str
    entity_set: Identifier
    modified_field: Identifier
    author_field: Identifier | None = None
    overlap_seconds: int = Field(default=120, ge=1)
    timezone: str = "UTC"
    page_size: int = Field(default=100, ge=1, le=500)

    @field_validator("timezone")
    @classmethod
    def valid_timezone(cls, value):
        try:
            ZoneInfo(value)
        except (ValueError, ZoneInfoNotFoundError):
            raise ValueError("Expected an IANA timezone") from None
        return value
