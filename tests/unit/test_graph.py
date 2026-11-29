from integration_platform.domain.flow import EdgeSpec, FlowDefinition
from integration_platform.domain.graph import NodeType, next_status, validate_graph
from integration_platform.domain.run import StepStatus as S


def describe(kind):
    return {"trigger": NodeType(True), "action": NodeType(False)}.get(kind)


def test_cycle_lists_only_members():
    flow = FlowDefinition.model_validate({
        "name": "cycle",
        "nodes": [{"id": key, "type": kind} for key, kind in [
            ("start", "trigger"), ("a", "action"), ("b", "action"), ("tail", "action"),
            ("unknown", "missing"),
        ]],
        "edges": [{"id": str(index), "source": src, "target": dst} for index, (src, dst)
                  in enumerate([("start", "a"), ("a", "b"), ("b", "a"), ("b", "tail"),
                                ("tail", "absent"), ("tail", "start")])],
    })
    plan, issues = validate_graph(flow, describe, lambda *_: [])
    assert plan is None
    assert set(issue.code for issue in issues) == {
        "cycle", "unknown_type", "unreachable", "dangling_edge", "trigger_input",
    }
    flow.edges.pop()
    _, issues = validate_graph(flow, describe, lambda *_: [])
    assert next(issue.related_nodes for issue in issues if issue.code == "cycle") == ["a", "b"]


def test_join_waits_and_matches_port():
    edges = [EdgeSpec(id="1", source="a", target="c", source_handle="true"),
             EdgeSpec(id="2", source="b", target="c")]
    assert next_status(edges, {"a": S.OK}, {"a": "true"}) is None
    assert next_status(edges, {"a": S.OK, "b": S.SKIPPED}, {"a": "true"}) == S.PENDING
    assert next_status(edges, {"a": S.OK, "b": S.STOPPED}, {"a": "false"}) == S.SKIPPED
