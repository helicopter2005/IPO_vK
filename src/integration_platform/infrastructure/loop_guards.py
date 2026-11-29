from datetime import timedelta
from typing import Any

from pydantic import BaseModel, Field

from integration_platform.application.ports import NodeCategory, NodeResult, NodeType
from integration_platform.domain.fingerprint import fields_hash


class AuthorGuard:
    async def is_echo(self, event, settings, store):
        if settings.get("ignore_integration_author") is not True or not event.author_id:
            return False
        connection = await store.find("connections", name=event.source_connection)
        return bool(connection and connection["config"].get("integration_user_id") == event.author_id)


class EchoConfig(BaseModel, extra="forbid"):
    connection: str
    entity_type: str
    entity_id: str
    fields: dict[str, Any]
    compare: list[str] = Field(min_length=1)
    ttl_seconds: int = Field(default=600, ge=1)


async def echo(ctx, config):
    if not all(key in config.fields for key in config.compare):
        return NodeResult(output=config.fields)
    wanted = fields_hash({key: config.fields[key] for key in config.compare})
    async with ctx.uow() as store:
        recent = await store.list(
            "sync_writes", connection=config.connection, entity_type=config.entity_type,
            entity_id=config.entity_id, written_at__gte=ctx.clock() - timedelta(seconds=config.ttl_seconds),
        )
    for record in recent:
        if all(key in record["fields"] for key in config.compare):
            actual = fields_hash({key: record["fields"][key] for key in config.compare})
            if actual == wanted:
                return NodeResult(status="stop")
    return NodeResult(output=config.fields)


def register(registry):
    registry.guards["author"] = AuthorGuard()
    registry.register_node(NodeType("guard.echo", NodeCategory.GUARD, EchoConfig, echo))
