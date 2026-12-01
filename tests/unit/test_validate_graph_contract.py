from collections import Counter
from collections.abc import Sequence
from unittest.mock import Mock

import pytest

from integration_platform.domain.flow import EdgeSpec, FlowDefinition, NodeSpec
from integration_platform.domain.graph import ExecutionPlan, Issue, NodeType, validate_graph

NODE_TYPES = {"trigger": NodeType(trigger=True), "worker": NodeType(trigger=False)}


def make_flow(
    nodes: Sequence[tuple[str, str]],
    edges: Sequence[tuple[str, str, str, str | None]] = (),
) -> FlowDefinition:
    return FlowDefinition(
        name="test",
        nodes=[NodeSpec(id=node_id, type=node_type) for node_id, node_type in nodes],
        edges=[
            EdgeSpec(id=edge_id, source=source, target=target, source_handle=handle)
            for edge_id, source, target, handle in edges
        ],
    )


def no_node_issues(node: NodeSpec, ancestors: set[str]) -> list[Issue]:
    return []


class ValidationProbe:
    def __init__(self) -> None:
        self.calls: list[tuple[NodeSpec, set[str]]] = []
        self.issues_by_node: dict[str, list[Issue]] = {}

    def __call__(self, node: NodeSpec, ancestors: set[str]) -> list[Issue]:
        self.calls.append((node, set(ancestors)))
        return self.issues_by_node.get(node.id, [])

    def ancestors_by_node(self) -> dict[str, set[str]]:
        result = {node.id: ancestors for node, ancestors in self.calls}
        assert len(result) == len(self.calls), "Expected one validation per node"
        return result


def assert_rejected(
    plan: ExecutionPlan | None,
    issues: list[Issue],
    expected: Sequence[tuple[str, str | None, str | None]],
) -> None:
    assert plan is None
    assert Counter((issue.code, issue.node_id, issue.edge_id) for issue in issues) == Counter(
        expected
    )


def incoming_ids(plan: ExecutionPlan) -> dict[str, list[str]]:
    return {node: [edge.id for edge in edges] for node, edges in plan.incoming.items()}


def test_tg_01_branch_and_join_execution_plan():
    flow = make_flow(
        [("t", "trigger"), ("b", "worker"), ("a", "worker"), ("c", "worker")],
        [
            ("e1", "t", "b", None),
            ("e2", "t", "a", None),
            ("e3", "b", "c", None),
            ("e4", "a", "c", None),
        ],
    )
    probe = ValidationProbe()

    plan, issues = validate_graph(flow, NODE_TYPES.get, probe)

    assert issues == []
    assert plan is not None
    assert plan.order == ["t", "b", "a", "c"]
    assert plan.ancestors == {"t": [], "b": ["t"], "a": ["t"], "c": ["a", "b", "t"]}
    assert incoming_ids(plan) == {"t": [], "b": ["e1"], "a": ["e2"], "c": ["e3", "e4"]}
    assert plan.successors == {"t": ["b", "a"], "b": ["c"], "a": ["c"], "c": []}
    assert probe.ancestors_by_node() == {"t": set(), "b": {"t"}, "a": {"t"}, "c": {"t", "a", "b"}}


def test_tg_02_independent_triggers_follow_input_order():
    flow = make_flow([("z", "trigger"), ("a", "trigger")])

    plan, issues = validate_graph(flow, NODE_TYPES.get, no_node_issues)

    assert issues == []
    assert plan is not None
    assert plan.order == ["z", "a"]
    assert plan.ancestors == incoming_ids(plan) == plan.successors == {"z": [], "a": []}


def test_tg_03_empty_graph_skips_node_callbacks():
    describe = Mock(side_effect=AssertionError("Empty graph has no types to describe"))
    validate_node = Mock(side_effect=AssertionError("Empty graph has no nodes to validate"))

    plan, issues = validate_graph(make_flow([]), describe, validate_node)

    assert_rejected(plan, issues, [("missing_trigger", None, None)])
    describe.assert_not_called()
    validate_node.assert_not_called()


@pytest.mark.parametrize(
    ("nodes", "edges", "expected"),
    [
        pytest.param(
            [("a", "worker")],
            [],
            [
                ("missing_trigger", None, None),
                ("missing_input", "a", None),
                ("unreachable", "a", None),
            ],
            id="TG-04-no-trigger",
        ),
        pytest.param(
            [("t", "trigger"), ("a", "worker")],
            [("e1", "t", "a", None), ("e2", "t", "a", None)],
            [("duplicate_edge", None, "e2")],
            id="TG-08-repeated-connection",
        ),
        pytest.param(
            [("t", "trigger"), ("a", "worker")],
            [("e1", "ghost", "a", None), ("e2", "t", "ghost2", None)],
            [
                ("dangling_edge", None, "e1"),
                ("dangling_edge", None, "e2"),
                ("missing_input", "a", None),
                ("unreachable", "a", None),
            ],
            id="TG-10-missing-edge-endpoints",
        ),
        pytest.param(
            [("t", "trigger"), ("a", "worker")],
            [("e1", "ghost", "a", None), ("e2", "ghost", "a", None)],
            [
                ("dangling_edge", None, "e1"),
                ("duplicate_edge", None, "e2"),
                ("missing_input", "a", None),
                ("unreachable", "a", None),
            ],
            id="TG-12-repeated-dangling-edge",
        ),
        pytest.param(
            [("t", "trigger"), ("a", "worker"), ("b", "worker")],
            [("e1", "a", "b", None)],
            [("missing_input", "a", None), ("unreachable", "a", None), ("unreachable", "b", None)],
            id="TG-14-unreachable-component",
        ),
        pytest.param(
            [("t", "trigger"), ("a", "worker")],
            [],
            [("missing_input", "a", None), ("unreachable", "a", None)],
            id="TG-18-isolated-worker",
        ),
    ],
)
def test_graph_rejects_invalid_structure(nodes, edges, expected):
    plan, issues = validate_graph(make_flow(nodes, edges), NODE_TYPES.get, no_node_issues)

    assert_rejected(plan, issues, expected)


def test_tg_05_unknown_node_type_skips_its_callback():
    flow = make_flow([("t", "trigger"), ("u", "unknown")])
    probe = ValidationProbe()

    plan, issues = validate_graph(flow, NODE_TYPES.get, probe)

    assert_rejected(plan, issues, [("unknown_type", "u", None), ("unreachable", "u", None)])
    assert probe.ancestors_by_node() == {"t": set()}


def test_tg_06_repeat_node_id_keeps_last_node_for_analysis():
    flow = FlowDefinition(
        name="test",
        nodes=[
            NodeSpec(id="a", type="worker", config={"origin": "first"}),
            NodeSpec(id="a", type="trigger", config={"origin": "last"}),
        ],
        edges=[],
    )
    describe = Mock(side_effect=NODE_TYPES.get)
    probe = ValidationProbe()

    plan, issues = validate_graph(flow, describe, probe)

    assert_rejected(plan, issues, [("duplicate_node", "a", None)])
    describe.assert_called_once_with("trigger")
    assert len(probe.calls) == 1
    node, ancestors = probe.calls[0]
    assert node is flow.nodes[-1]
    assert node.config["origin"] == "last"
    assert ancestors == set()


def test_tg_07_node_id_boundaries():
    invalid_ids = ["", "A", "_a", "a-", "a" * 65]
    flow = make_flow([(node_id, "trigger") for node_id in ["a" * 64, *invalid_ids]])

    plan, issues = validate_graph(flow, NODE_TYPES.get, no_node_issues)

    assert_rejected(plan, issues, [("invalid_node_id", node_id, None) for node_id in invalid_ids])


def test_tg_09_repeat_edge_id_still_analyzes_distinct_connection():
    flow = make_flow(
        [("t", "trigger"), ("a", "worker"), ("b", "worker")],
        [("e", "t", "a", None), ("e", "a", "b", None)],
    )
    probe = ValidationProbe()

    plan, issues = validate_graph(flow, NODE_TYPES.get, probe)

    assert_rejected(plan, issues, [("duplicate_edge", None, "e")])
    assert probe.ancestors_by_node() == {"t": set(), "a": {"t"}, "b": {"t", "a"}}


def test_tg_11_self_loop_on_trigger():
    flow = make_flow([("t", "trigger")], [("e1", "t", "t", None)])
    probe = ValidationProbe()

    plan, issues = validate_graph(flow, NODE_TYPES.get, probe)

    assert_rejected(
        plan,
        issues,
        [("self_loop", None, "e1"), ("trigger_input", "t", None), ("cycle", None, None)],
    )
    assert next(issue.related_nodes for issue in issues if issue.code == "cycle") == ["t"]
    assert probe.ancestors_by_node() == {"t": set()}


@pytest.mark.parametrize(
    ("handles", "source_handle", "accepted"),
    [
        pytest.param(frozenset({"out"}), "out", True, id="TG-13a-explicit-port"),
        pytest.param(frozenset({"out"}), None, False, id="TG-13b-missing-port"),
        pytest.param(frozenset(), None, True, id="TG-13c-handleless-edge"),
        pytest.param(frozenset(), "out", False, id="TG-13d-unexpected-port"),
    ],
)
def test_source_handle_rules(handles, source_handle, accepted):
    flow = make_flow(
        [("t", "trigger"), ("a", "worker")],
        [("e1", "t", "a", source_handle)],
    )
    node_types = {**NODE_TYPES, "trigger": NodeType(trigger=True, handles=handles)}
    probe = ValidationProbe()

    plan, issues = validate_graph(flow, node_types.get, probe)

    assert probe.ancestors_by_node() == {"t": set(), "a": {"t"}}
    if accepted:
        assert issues == []
        assert plan is not None
        assert incoming_ids(plan)["a"] == ["e1"]
        assert plan.successors["t"] == ["a"]
    else:
        assert_rejected(plan, issues, [("invalid_handle", None, "e1")])


def test_tg_15_cycle_members_exclude_downstream_node():
    flow = make_flow(
        [("t", "trigger"), ("b", "worker"), ("c", "worker"), ("d", "worker")],
        [
            ("e1", "t", "b", None),
            ("e2", "b", "c", None),
            ("e3", "c", "b", None),
            ("e4", "c", "d", None),
        ],
    )
    probe = ValidationProbe()

    plan, issues = validate_graph(flow, NODE_TYPES.get, probe)

    assert_rejected(plan, issues, [("cycle", None, None)])
    assert issues[0].related_nodes is not None
    assert set(issues[0].related_nodes) == {"b", "c"}
    assert probe.ancestors_by_node() == {"t": set(), "b": {"t"}, "c": set(), "d": set()}


def test_tg_16_parallel_ports_keep_two_edges_and_one_successor():
    flow = make_flow(
        [("t", "trigger"), ("a", "worker")],
        [("e1", "t", "a", "yes"), ("e2", "t", "a", "no")],
    )
    node_types = {**NODE_TYPES, "trigger": NodeType(trigger=True, handles=frozenset({"yes", "no"}))}

    plan, issues = validate_graph(flow, node_types.get, no_node_issues)

    assert issues == []
    assert plan is not None
    assert plan.order == ["t", "a"]
    assert plan.ancestors == {"t": [], "a": ["t"]}
    assert incoming_ids(plan) == {"t": [], "a": ["e1", "e2"]}
    assert plan.successors == {"t": ["a"], "a": []}


def test_tg_17_second_trigger_has_an_incoming_edge():
    flow = make_flow([("t1", "trigger"), ("t2", "trigger")], [("e1", "t1", "t2", None)])
    probe = ValidationProbe()

    plan, issues = validate_graph(flow, NODE_TYPES.get, probe)

    assert_rejected(plan, issues, [("trigger_input", "t2", None)])
    assert probe.ancestors_by_node() == {"t1": set(), "t2": {"t1"}}


def test_tg_19_validation_issue_is_returned():
    flow = make_flow([("t", "trigger"), ("a", "worker")], [("e1", "t", "a", None)])
    probe = ValidationProbe()
    probe.issues_by_node["a"] = [Issue(code="config_error", message="Invalid config", node_id="a")]

    plan, issues = validate_graph(flow, NODE_TYPES.get, probe)

    assert_rejected(plan, issues, [("config_error", "a", None)])
    assert probe.ancestors_by_node() == {"t": set(), "a": {"t"}}


def test_tg_20_known_nodes_are_validated_despite_structural_errors():
    flow = make_flow(
        [("t", "trigger"), ("a", "worker"), ("u", "unknown")],
        [("e1", "t", "a", None)],
    )
    probe = ValidationProbe()

    plan, issues = validate_graph(flow, NODE_TYPES.get, probe)

    assert_rejected(plan, issues, [("unknown_type", "u", None), ("unreachable", "u", None)])
    assert probe.ancestors_by_node() == {"t": set(), "a": {"t"}}


def test_tg_21_unknown_edge_source_type_skips_port_validation():
    flow = make_flow(
        [("t", "trigger"), ("u", "unknown"), ("a", "worker")],
        [("e1", "u", "a", "invalid")],
    )
    probe = ValidationProbe()

    plan, issues = validate_graph(flow, NODE_TYPES.get, probe)

    assert_rejected(
        plan,
        issues,
        [("unknown_type", "u", None), ("unreachable", "u", None), ("unreachable", "a", None)],
    )
    assert probe.ancestors_by_node() == {"t": set(), "a": {"u"}}


def test_tg_22_callback_exception_propagates():
    failure = RuntimeError("validation failed")
    validate_node = Mock(side_effect=failure)

    with pytest.raises(RuntimeError) as caught:
        validate_graph(make_flow([("t", "trigger")]), NODE_TYPES.get, validate_node)

    assert caught.value is failure
