from typing import Annotated, Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


class RetryConfig(BaseModel, extra="allow"):
    policy: str = "exponential"
    max_attempts: int = Field(default=4, ge=1)
    initial_seconds: float = Field(default=2, ge=0, allow_inf_nan=False)
    max_seconds: float = Field(default=300, ge=0, allow_inf_nan=False)


class NodeSpec(BaseModel, extra="allow"):
    id: str
    type: str
    config: dict[str, Any] = Field(default_factory=dict)
    retry: RetryConfig | None = None
    position: dict[str, Any] | None = None
    ui: dict[str, Any] | None = None


class EdgeSpec(BaseModel, extra="allow"):
    model_config = ConfigDict(populate_by_name=True)
    id: Annotated[str, Field(min_length=1)]
    source: str
    target: str
    source_handle: str | None = Field(default=None, alias="sourceHandle")


class FlowDefinition(BaseModel, extra="allow"):
    schema_version: Annotated[int, Field(ge=1, le=1)] = 1
    name: Annotated[str, Field(min_length=1)]
    settings: dict[str, Any] = Field(default_factory=dict)
    nodes: list[NodeSpec]
    edges: list[EdgeSpec]


class FlowVersion(BaseModel):
    id: UUID
    flow_id: UUID
    version: int
    definition: FlowDefinition
