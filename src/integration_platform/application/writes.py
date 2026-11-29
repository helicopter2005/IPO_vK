from abc import ABC, abstractmethod
from dataclasses import dataclass

from pydantic import BaseModel

from integration_platform.application.ports import NodeContext, NodeResult, Record
from integration_platform.domain.fingerprint import fields_hash


@dataclass(frozen=True)
class WriteResult:
    connection: str
    entity_type: str
    entity_id: str
    fields: Record
    output: Record
    link: Record | None = None


class WriteNodeBase(ABC):
    async def execute(self, ctx: NodeContext, config: BaseModel) -> NodeResult:
        result = await self.write(ctx, config)
        if result.link is not None:
            ctx.links.append(result.link)
        ctx.writes.append({
            "connection": result.connection, "entity_type": result.entity_type,
            "entity_id": result.entity_id, "fields": result.fields,
            "fields_hash": fields_hash(result.fields),
        })
        return NodeResult(output=result.output)

    @abstractmethod
    async def write(self, ctx: NodeContext, config: BaseModel) -> WriteResult:
        ...
