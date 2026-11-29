import re
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass

from pydantic import BaseModel

from integration_platform.domain.flow import EdgeSpec, FlowDefinition, NodeSpec
from integration_platform.domain.run import TERMINAL, StepStatus

NODE_ID = re.compile(r"[a-z][a-z0-9_]{0,63}")


class Issue(BaseModel):
    code: str
    message: str
    node_id: str | None = None
    edge_id: str | None = None
    related_nodes: list[str] | None = None


class ExecutionPlan(BaseModel):
    order: list[str]
    ancestors: dict[str, list[str]]
    incoming: dict[str, list[EdgeSpec]]
    successors: dict[str, list[str]]


@dataclass(frozen=True)
class NodeType:
    trigger: bool
    handles: frozenset[str] = frozenset()


def validate_graph(
    flow: FlowDefinition,
    describe: Callable[[str], NodeType | None],
    validate_node: Callable[[NodeSpec, set[str]], list[Issue]],
) -> tuple[ExecutionPlan | None, list[Issue]]:
    issues: list[Issue] = []
    nodes = {node.id: node for node in flow.nodes}
    node_ids: set[str] = set()
    for node in flow.nodes:
        if node.id in node_ids:
            issues.append(Issue(code="duplicate_node", message="Duplicate node ID", node_id=node.id))
        node_ids.add(node.id)
        if not NODE_ID.fullmatch(node.id):
            issues.append(Issue(code="invalid_node_id", message="Invalid node ID", node_id=node.id))

    types = {key: describe(node.type) for key, node in nodes.items()}
    triggers = {key for key, kind in types.items() if kind is not None and kind.trigger}
    edges: set[tuple[str, str, str | None]] = set()
    edge_ids: set[str] = set()
    incoming: dict[str, list[EdgeSpec]] = {key: [] for key in nodes}
    successors: dict[str, list[str]] = {key: [] for key in nodes}

    for edge in flow.edges:
        edge_key = (edge.source, edge.target, edge.source_handle)
        if edge.id in edge_ids or edge_key in edges:
            issues.append(Issue(code="duplicate_edge", message="Duplicate edge", edge_id=edge.id))
        edge_ids.add(edge.id)
        if edge_key in edges:
            continue
        edges.add(edge_key)
        if edge.source not in nodes or edge.target not in nodes:
            issues.append(Issue(code="dangling_edge", message="Unknown endpoint", edge_id=edge.id))
            continue
        if edge.source == edge.target:
            issues.append(Issue(code="self_loop", message="Edge targets itself", edge_id=edge.id))
        source_type = types[edge.source]
        if source_type is not None and (
            edge.source_handle not in source_type.handles
            if source_type.handles else edge.source_handle is not None
        ):
            issues.append(Issue(code="invalid_handle", message="Unknown output port", edge_id=edge.id))
        incoming[edge.target].append(edge)
        successors[edge.source].append(edge.target)

    if not triggers:
        issues.append(Issue(code="missing_trigger", message="At least one trigger is required"))
    reachable = _reachable(triggers, successors)
    for key, kind in types.items():
        if kind is None:
            issues.append(Issue(code="unknown_type", message=f"Unknown type {nodes[key].type}", node_id=key))
        elif key in triggers and incoming[key]:
            issues.append(Issue(code="trigger_input", message="Trigger has incoming edges", node_id=key))
        elif key not in triggers and not incoming[key]:
            issues.append(Issue(code="missing_input", message="Node has no incoming edges", node_id=key))
        if key not in reachable:
            issues.append(Issue(code="unreachable", message="Node is unreachable", node_id=key))

    degree = {key: len(edges_in) for key, edges_in in incoming.items()}
    ready = deque(key for key, count in degree.items() if count == 0)
    order: list[str] = []
    ancestors: dict[str, set[str]] = {key: set() for key in nodes}
    while ready:
        key = ready.popleft()
        order.append(key)
        for target in successors[key]:
            ancestors[target].update(ancestors[key] | {key})
            degree[target] -= 1
            if degree[target] == 0:
                ready.append(target)
    if len(order) != len(nodes):
        cycle = [key for key, count in degree.items() if count and key in _reachable(
            successors[key], successors
        )]
        issues.append(Issue(code="cycle", message="Cycle: " + ", ".join(cycle), related_nodes=cycle))

    for key, node in nodes.items():
        if types[key] is not None:
            issues.extend(validate_node(node, ancestors[key]))
    if issues:
        return None, issues
    return ExecutionPlan(
        order=order,
        ancestors={key: sorted(value) for key, value in ancestors.items()},
        incoming=incoming,
        successors={key: list(dict.fromkeys(value)) for key, value in successors.items()},
    ), []


def _reachable(start: set[str] | list[str], successors: dict[str, list[str]]) -> set[str]:
    todo = list(start)
    visited: set[str] = set()
    while todo:
        key = todo.pop()
        if key not in visited:
            visited.add(key)
            todo.extend(successors[key])
    return visited


def next_status(
    incoming: list[EdgeSpec],
    states: dict[str, StepStatus],
    ports: dict[str, str | None],
) -> StepStatus | None:
    if not all(states.get(edge.source) in TERMINAL for edge in incoming):
        return None
    if any(
        states[edge.source] == StepStatus.OK
        and edge.source_handle == ports.get(edge.source)
        for edge in incoming
    ):
        return StepStatus.PENDING
    return StepStatus.SKIPPED
