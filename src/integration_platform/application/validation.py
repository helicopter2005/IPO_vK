from typing import Any

from pydantic import ValidationError

from integration_platform.application.ports import ExpressionEvaluator, NodeCategory, Record
from integration_platform.application.registry import Registry
from integration_platform.domain.flow import FlowDefinition, NodeSpec
from integration_platform.domain.graph import ExecutionPlan, Issue, NodeType, validate_graph


def expressions(value: Any, path: tuple[str | int, ...] = ()) -> list[tuple[tuple[str | int, ...], str]]:
    if isinstance(value, str) and value.startswith("="):
        return [(path, value[1:])]
    if isinstance(value, dict):
        return [item for key, child in value.items() for item in expressions(child, (*path, key))]
    if isinstance(value, list):
        return [item for key, child in enumerate(value) for item in expressions(child, (*path, key))]
    return []


def resolve(value: Any, evaluator: ExpressionEvaluator, context: Record) -> Any:
    if isinstance(value, str) and value.startswith("="):
        return evaluator.evaluate(value[1:], context)
    if isinstance(value, dict):
        return {key: resolve(child, evaluator, context) for key, child in value.items()}
    if isinstance(value, list):
        return [resolve(child, evaluator, context) for child in value]
    return value


def validate(flow: FlowDefinition, registry: Registry, evaluator: ExpressionEvaluator
             ) -> tuple[ExecutionPlan | None, list[Issue]]:
    def describe(name: str) -> NodeType | None:
        node = registry.nodes.get(name)
        return NodeType(node.category == NodeCategory.TRIGGER, node.handles) if node else None

    def config(node: NodeSpec, ancestors: set[str]) -> list[Issue]:
        node_type = registry.nodes[node.type]
        found = expressions(node.config)
        dynamic = {path for path, _ in found}
        issues: list[Issue] = []
        try:
            node_type.config_model.model_validate(node.config)
        except ValidationError as error:
            for detail in error.errors(include_input=False, include_context=False, include_url=False):
                path = detail["loc"]
                if (node_type.trigger_kind or detail["type"] == "extra_forbidden"
                        or not any(path[:len(field)] == field for field in dynamic)):
                    issues.append(Issue(code="invalid_config", message=f"{path}: {detail['msg']}",
                                        node_id=node.id))
        for _, expression in found:
            try:
                if node_type.trigger_kind:
                    raise ValueError("Trigger configuration must be static")
                missing = evaluator.references(expression) - ancestors
                if missing:
                    raise ValueError("References to non-ancestors: " + ", ".join(sorted(missing)))
            except ValueError as error:
                issues.append(Issue(code="invalid_expression", message=str(error), node_id=node.id))
        if node.retry and node.retry.policy not in registry.retries:
            issues.append(Issue(code="invalid_retry", message="Unknown retry policy", node_id=node.id))
        return issues

    return validate_graph(flow, describe, config)
