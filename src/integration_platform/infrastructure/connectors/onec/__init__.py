import hashlib
import json
from zoneinfo import ZoneInfo

from integration_platform.application.ports import (
    ConnectionType,
    NodeCategory,
    NodeResult,
    NodeType,
    PollResult,
)
from integration_platform.application.writes import WriteNodeBase, WriteResult
from integration_platform.domain.errors import PermanentError, RetryableError
from integration_platform.domain.events import ChangeEvent
from integration_platform.infrastructure.connectors.network import object_body
from integration_platform.infrastructure.connectors.onec import schemas
from integration_platform.infrastructure.connectors.onec.client import OneCClient, entity_path
from integration_platform.infrastructure.connectors.polling import cursor_window, parse_timestamp


class OneCUpsert(WriteNodeBase):
    def __init__(self, client):
        self.client = client

    async def write(self, ctx, config):
        connection = await ctx.connection(config.connection)
        identity = {**config.link.model_dump(), "target_connection": config.connection,
                    "target_entity_type": config.entity_set}
        key = hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()
        await ctx.lock_entity(key)
        async with ctx.uow() as store:
            link = await store.find("entity_links", **identity)
        marker = connection["config"].get("idempotency_field")
        if not marker:
            raise PermanentError("1C upsert requires the connection's idempotency_field")
        data = {**config.data, marker: key}
        target = link["target_entity_id"] if link else None
        if target is None:
            matches = await self.client.objects(connection, config.entity_set, {
                "$filter": f"{marker} eq '{key}'", "$top": 2, "$select": "Ref_Key",
            })
            if len(matches) > 1:
                raise PermanentError("1C contains duplicate integration keys")
            if matches:
                target = matches[0]["Ref_Key"]
        if target is None:
            response = await self.client.call(connection, "POST", config.entity_set, json=data)
            target = object_body(response).get("Ref_Key")
            if target is None:
                raise RetryableError("1C creation response did not include Ref_Key")
            entity_path(config.entity_set, target)
        else:
            await self.client.call(connection, "PATCH", entity_path(config.entity_set, target), json=data)
        return WriteResult(config.connection, config.entity_set, target, config.data,
                           {"id": target}, {**identity, "target_entity_id": target})


class OneCPoll:
    def __init__(self, client):
        self.client = client

    async def poll(self, config, connection, cursor, started):
        high, lower = cursor_window(cursor, started, config)
        timezone = ZoneInfo(config.timezone)
        local = lower.astimezone(timezone).replace(tzinfo=None).isoformat(timespec="seconds")
        events = []
        offset = 0
        for _ in range(1000):
            page = await self.client.objects(connection, config.entity_set, {
                "$filter": f"{config.modified_field} gt datetime'{local}'",
                "$orderby": f"{config.modified_field} asc,Ref_Key asc",
                "$top": config.page_size, "$skip": offset,
            })
            for item in page:
                changed = parse_timestamp(item[config.modified_field], timezone)
                high = max(high, changed)
                author = item.get(config.author_field) if config.author_field else None
                events.append(ChangeEvent(
                    source_connection=config.connection, entity_type=config.entity_set,
                    entity_id=str(item["Ref_Key"]), changed_at=changed,
                    author_id=str(author) if author is not None else None,
                    event_name="modified", payload=item,
                ))
            if not page:
                return PollResult(events, {"watermark": high.isoformat()})
            offset += len(page)
        raise PermanentError("1C poll exceeded the page limit")


def register(registry, http):
    client = OneCClient(http)

    async def check(connection):
        await client.call(connection, "GET")

    async def get(ctx, config):
        connection = await ctx.connection(config.connection)
        if config.id is not None:
            response = await client.call(connection, "GET", entity_path(config.entity_set, config.id))
            return NodeResult(output=object_body(response))
        items = await client.objects(connection, config.entity_set, {"$filter": config.filter})
        return NodeResult(output={"items": items})

    registry.connections["onec"] = ConnectionType(schemas.Config, schemas.Secrets, check)
    registry.register_node(NodeType("onec.upsert", NodeCategory.ACTION, schemas.UpsertConfig,
                                    OneCUpsert(client).execute))
    registry.register_node(NodeType("onec.get", NodeCategory.ACTION, schemas.ReadConfig, get))
    registry.register_node(NodeType("onec.poll", NodeCategory.TRIGGER, schemas.PollConfig,
                                    trigger_kind="poll", polling=OneCPoll(client)))
