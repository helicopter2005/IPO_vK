from collections.abc import Callable

from integration_platform.application.ports import ConnectionType, LoopGuard, NodeType
from integration_platform.domain.flow import RetryConfig

RetryFactory = Callable[[RetryConfig, int], float | None]


class Registry:
    def __init__(self) -> None:
        self.nodes: dict[str, NodeType] = {}
        self.connections: dict[str, ConnectionType] = {}
        self.retries: dict[str, RetryFactory] = {}
        self.guards: dict[str, LoopGuard] = {}

    def register_node(self, node: NodeType) -> None:
        if node.name in self.nodes:
            raise ValueError(f"Duplicate node type {node.name}")
        self.nodes[node.name] = node
