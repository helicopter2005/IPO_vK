import hashlib
import json
from datetime import UTC, datetime
from typing import Any

from pydantic import BaseModel, field_validator


class ChangeEvent(BaseModel):
    source_connection: str
    entity_type: str
    entity_id: str
    changed_at: datetime | None = None
    author_id: str | None = None
    event_name: str | None = None
    payload: dict[str, Any]

    @field_validator("changed_at")
    @classmethod
    def normalize_time(cls, value: datetime | None) -> datetime | None:
        if value is None:
            return None
        if value.tzinfo is None:
            raise ValueError("changed_at must include a time zone")
        return value.astimezone(UTC)

    def dedup_key(self) -> str:
        # A provider event ID distinguishes deliveries without a modification timestamp.
        revision = self.changed_at.isoformat() if self.changed_at else self.payload.get(
            "event_id", self.event_name
        )
        identity = [self.source_connection, self.entity_type, self.entity_id, revision]
        return hashlib.sha256(json.dumps(identity, ensure_ascii=False).encode()).hexdigest()
