from typing import Annotated, Literal

from pydantic import AnyHttpUrl, BaseModel, Field, field_validator

from integration_platform.infrastructure.connectors.core import ScheduleConfig
from integration_platform.infrastructure.connectors.network import ConnectionConfig

Entity = Literal["deal", "lead", "company", "contact"]


class Config(ConnectionConfig):
    requests_per_second: float = Field(default=2, gt=0, le=100, allow_inf_nan=False)


class Secrets(BaseModel, extra="forbid"):
    base_url: AnyHttpUrl
    application_token: str | None = Field(default=None, min_length=1)
    application_tokens: dict[str, Annotated[str, Field(min_length=1)]] = Field(default_factory=dict)

    @field_validator("base_url")
    @classmethod
    def validate_url(cls, url):
        if url.username or url.password or url.query or url.fragment:
            raise ValueError("Expected a webhook base URL without userinfo, query or fragment")
        return url


class WebhookConfig(BaseModel, extra="forbid"):
    connection: str
    events: list[str] = Field(min_length=1)
    token_ref: str | None = None


class PollConfig(ScheduleConfig):
    connection: str
    entity: Entity
    overlap_seconds: int = Field(default=120, ge=1)


class GetConfig(BaseModel, extra="forbid"):
    connection: str
    entity: Entity
    id: str | int


class UpdateConfig(GetConfig):
    data: dict
