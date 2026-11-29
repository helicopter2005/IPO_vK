from integration_platform.application.ports import (
    ConnectionType,
    NodeCategory,
    NodeResult,
    NodeType,
)
from integration_platform.application.writes import WriteNodeBase, WriteResult
from integration_platform.domain.errors import PermanentError, RetryableError
from integration_platform.infrastructure.connectors.bitrix24 import schemas
from integration_platform.infrastructure.connectors.bitrix24.client import BitrixClient
from integration_platform.infrastructure.connectors.bitrix24.triggers import BitrixTriggers


class BitrixUpdate(WriteNodeBase):
    def __init__(self, client):
        self.client = client

    async def write(self, ctx, config):
        connection = await ctx.connection(config.connection)
        result = await self.client.call(connection, f"crm.{config.entity}.update", {
            "ID": config.id, "FIELDS": config.data,
        })
        if result["result"] is not True:
            raise PermanentError("Bitrix24 update was rejected")
        return WriteResult(config.connection, config.entity, str(config.id), config.data,
                           {"id": str(config.id)})


def register(registry, http):
    client = BitrixClient(http)
    triggers = BitrixTriggers(client)

    async def check(connection):
        await client.call(connection, "profile", {})

    async def get(ctx, config):
        connection = await ctx.connection(config.connection)
        response = await client.call(connection, f"crm.{config.entity}.get", {"ID": config.id})
        if not isinstance(response["result"], dict):
            raise RetryableError("Bitrix24 returned an unexpected entity shape")
        return NodeResult(output=response["result"])

    registry.connections["bitrix24"] = ConnectionType(schemas.Config, schemas.Secrets, check)
    registry.register_node(NodeType("bitrix24.webhook", NodeCategory.TRIGGER, schemas.WebhookConfig,
                                    trigger_kind="webhook", webhook=triggers))
    registry.register_node(NodeType("bitrix24.poll", NodeCategory.TRIGGER, schemas.PollConfig,
                                    trigger_kind="poll", polling=triggers))
    registry.register_node(NodeType("bitrix24.get_entity", NodeCategory.ACTION, schemas.GetConfig, get))
    registry.register_node(NodeType("bitrix24.update_entity", NodeCategory.ACTION,
                                    schemas.UpdateConfig, BitrixUpdate(client).execute))
