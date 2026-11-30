from httpx import AsyncClient

from integration_platform.application.validation import resolve, validate
from integration_platform.domain.flow import FlowDefinition
from integration_platform.infrastructure.expressions import JmesPathEvaluator
from integration_platform.infrastructure.registry import build_registry


async def test_graph_validates_configs_and_scopes():
    flow = FlowDefinition.model_validate({
        "name": "test",
        "nodes": [
            {"id": "trigger", "type": "trigger.schedule", "config": {"interval_seconds": 1}},
            {"id": "map", "type": "transform.map", "config": {"mapping": {"value": "=nodes.other"}}},
            {"id": "other", "type": "transform.map", "config": {}},
        ],
        "edges": [{"id": "a", "source": "trigger", "target": "map"},
                  {"id": "b", "source": "trigger", "target": "other"}],
    })
    evaluator = JmesPathEvaluator()
    async with AsyncClient() as client:
        registry = build_registry(client)
    _, issues = validate(flow, registry, evaluator)
    assert {issue.code for issue in issues} == {"invalid_config", "invalid_expression"}
    flow.nodes[1].config["mapping"]["value"] = "=nodes.trigger.entity_id"
    flow.nodes[2].config = {"mapping": {}}
    plan, issues = validate(flow, registry, evaluator)
    assert issues == []
    assert plan.order == ["trigger", "map", "other"]
    assert resolve(flow.nodes[1].config, evaluator, {"nodes": {"trigger": {"entity_id": "1"}}}) == {
        "mapping": {"value": "1"}
    }


async def test_valid_http_configuration_resolves_nested_expressions():
    flow = FlowDefinition.model_validate({
        "name": "Send an order",
        "nodes": [
            {"id": "start", "type": "trigger.schedule", "config": {"interval_seconds": 30}},
            {
                "id": "prepare",
                "type": "transform.map",
                "config": {"mapping": {"quantity": "3", "timeout_seconds": 12}},
            },
            {
                "id": "send",
                "type": "http.request",
                "config": {
                    "method": "POST",
                    "url": "https://orders.example.test/orders",
                    "timeout_seconds": "=nodes.prepare.timeout_seconds",
                    "body": {"items": [{
                        "deal_id": "=trigger.entity_id",
                        "quantity": "=to_number(nodes.prepare.quantity)",
                    }]},
                },
            },
        ],
        "edges": [
            {"id": "e1", "source": "start", "target": "prepare"},
            {"id": "e2", "source": "prepare", "target": "send"},
        ],
    })
    evaluator = JmesPathEvaluator()
    async with AsyncClient() as client:
        registry = build_registry(client)

    plan, issues = validate(flow, registry, evaluator)

    assert issues == []
    assert plan is not None
    context = {
        "trigger": {"entity_id": "7"},
        "nodes": {"prepare": {"quantity": "3", "timeout_seconds": 12}},
    }
    resolved = resolve(flow.nodes[2].config, evaluator, context)
    config = registry.nodes["http.request"].config_model.model_validate(resolved)
    assert config.timeout_seconds == 12.0
    assert config.body == {"items": [{"deal_id": "7", "quantity": 3}]}
