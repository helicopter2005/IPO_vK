from typing import Any

import jmespath
from jmespath.exceptions import JMESPathError


class JmesPathEvaluator:
    def references(self, expression: str) -> set[str]:
        try:
            ast = jmespath.compile(expression).parsed
        except JMESPathError:
            raise ValueError("Invalid JMESPath expression") from None
        return _references(ast)

    def evaluate(self, expression: str, context: dict[str, Any]) -> Any:
        try:
            return jmespath.search(expression, context)
        except JMESPathError:
            raise ValueError("Expression evaluation failed") from None


def _references(tree, *, scoped=True):
    kind = tree["type"]
    children = tree.get("children", [])
    if kind == "field" and scoped and tree["value"] == "nodes":
        raise ValueError("Use a named node reference such as nodes.my_node")
    if scoped and kind == "current":
        raise ValueError("Use explicit trigger, run or named node references")
    if kind in {"subexpression", "index_expression", "projection", "value_projection",
                "filter_projection", "pipe"} and children:
        first, *rest = children
        if (scoped and first["type"] == "field" and first["value"] == "nodes"
                and kind == "subexpression" and rest and rest[0]["type"] == "field"):
            return {rest[0]["value"]}
        return _references(first, scoped=scoped) | set().union(
            *(_references(child, scoped=False) for child in rest)
        )
    return set().union(*(_references(child, scoped=scoped) for child in children))
