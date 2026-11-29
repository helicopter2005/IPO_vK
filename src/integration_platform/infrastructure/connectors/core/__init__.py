from typing import Any

from pydantic import BaseModel, Field

from integration_platform.application.ports import NodeCategory, NodeResult, NodeType
from integration_platform.application.registry import Registry


class ScheduleConfig(BaseModel, extra="forbid"):
    interval_seconds: int | None = Field(default=None, ge=1)
    cron: str | None = None

    def model_post_init(self, context: Any) -> None:
        from croniter import croniter

        if (self.cron is None) == (self.interval_seconds is None):
            raise ValueError("Specify exactly one of interval_seconds and cron")
        if self.cron is not None and not croniter.is_valid(self.cron):
            raise ValueError("Invalid cron expression")


class MapConfig(BaseModel, extra="forbid"):
    mapping: dict[str, Any]


class FilterConfig(BaseModel, extra="forbid"):
    condition: Any


class DebugConfig(BaseModel, extra="forbid"):
    data: dict[str, Any]


async def transform(ctx, config):
    return NodeResult(output=config.mapping)


async def filter_node(ctx, config):
    return NodeResult(output={"condition": bool(config.condition)},
                      port="true" if config.condition else "false")


async def debug_log(ctx, config):
    ctx.log.debug("node_debug", data=config.data)
    return NodeResult(output=config.data)


def register(registry: Registry):
    registry.register_node(NodeType("trigger.schedule", NodeCategory.TRIGGER, ScheduleConfig,
                                    trigger_kind="schedule"))
    registry.register_node(NodeType("transform.map", NodeCategory.TRANSFORM, MapConfig, transform))
    registry.register_node(NodeType("flow.filter", NodeCategory.GUARD, FilterConfig, filter_node,
                                    frozenset({"true", "false"})))
    registry.register_node(NodeType("debug.log", NodeCategory.ACTION, DebugConfig, debug_log))
