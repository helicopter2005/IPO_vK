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


def test_parallel_branches_build_a_valid_execution_order():
    flow = FlowDefinition.model_validate({
        "name": "Parallel branches",
        "nodes": [
            {"id": "join", "type": "action"},
            {"id": "second", "type": "action"},
            {"id": "start", "type": "trigger"},
            {"id": "first", "type": "action"},
        ],
        "edges": [
            {"id": "e1", "source": "second", "target": "join"},
            {"id": "e2", "source": "start", "target": "first"},
            {"id": "e3", "source": "first", "target": "join"},
            {"id": "e4", "source": "start", "target": "second"},
        ],
    })

    plan, issues = validate_graph(flow, describe, lambda *_: [])

    assert issues == []
    assert plan is not None
    assert plan.order[0] == "start"
    assert set(plan.order[1:-1]) == {"first", "second"}
    assert plan.order[-1] == "join"
    assert {edge.source for edge in plan.incoming["join"]} == {"first", "second"}
    assert set(plan.ancestors["join"]) == {"start", "first", "second"}
