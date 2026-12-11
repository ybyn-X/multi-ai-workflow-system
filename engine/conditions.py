"""A small, data-only expression language for ordered workflow routes."""

import ast
import operator
from collections.abc import Collection, Mapping
from functools import lru_cache
from typing import Any


_COMPARISONS = {
    ast.Eq: operator.eq, ast.NotEq: operator.ne,
    ast.Lt: operator.lt, ast.LtE: operator.le,
    ast.Gt: operator.gt, ast.GtE: operator.ge,
    ast.In: lambda a, b: a in b, ast.NotIn: lambda a, b: a not in b,
}
_LITERALS = {"true": True, "false": False, "null": None}


@lru_cache(maxsize=512)
def _parse(expression: str) -> tuple[ast.expr, frozenset[str]]:
    if len(expression) > 4096:
        raise ValueError("Route expression is too long")
    try:
        tree = ast.parse(expression, mode="eval").body
    except (SyntaxError, RecursionError) as exc:
        raise ValueError(f"Invalid route expression: {expression}") from exc
    fields: set[str] = set()

    def check(node: ast.expr):
        if isinstance(node, ast.Attribute):
            if isinstance(node.value, ast.Name) and node.value.id == "state" and not node.attr.startswith("_"):
                fields.add(node.attr)
                return
        elif isinstance(node, ast.Name) and node.id in _LITERALS:
            return
        elif isinstance(node, ast.Constant) and type(node.value) in (str, int, float, bool, type(None)):
            return
        elif isinstance(node, (ast.List, ast.Tuple)):
            for item in node.elts:
                check(item)
            return
        elif isinstance(node, ast.BoolOp) and isinstance(node.op, (ast.And, ast.Or)):
            for item in node.values:
                check(item)
            return
        elif isinstance(node, ast.UnaryOp):
            if isinstance(node.op, ast.Not):
                check(node.operand)
                return
            if isinstance(node.op, ast.USub) and isinstance(node.operand, ast.Constant) and type(node.operand.value) in (int, float):
                return
        elif isinstance(node, ast.Compare) and all(type(op) in _COMPARISONS for op in node.ops):
            check(node.left)
            for item in node.comparators:
                check(item)
            return
        raise ValueError(f"Unsupported expression element: {ast.dump(node, include_attributes=False)}")

    if sum(1 for _ in ast.walk(tree)) > 256:
        raise ValueError("Route expression is too complex")
    check(tree)
    return tree, frozenset(fields)


def validate_condition(expression: str, fields: Collection[str] | None = None) -> None:
    _, used = _parse(expression)
    if fields is not None and (unknown := used.difference(fields)):
        raise ValueError(f"Unknown state fields in route: {sorted(unknown)}")


def evaluate_condition(expression: str, state: Mapping[str, Any]) -> bool:
    tree, _ = _parse(expression)

    def read(node: ast.expr):
        if isinstance(node, ast.Attribute):
            return state[node.attr]
        if isinstance(node, ast.Name):
            return _LITERALS[node.id]
        if isinstance(node, ast.Constant):
            return node.value
        if isinstance(node, (ast.List, ast.Tuple)):
            return [read(item) for item in node.elts]
        if isinstance(node, ast.BoolOp):
            values = (read(item) for item in node.values)
            return all(values) if isinstance(node.op, ast.And) else any(values)
        if isinstance(node, ast.UnaryOp):
            return not read(node.operand) if isinstance(node.op, ast.Not) else -read(node.operand)
        left = read(node.left)
        for op, item in zip(node.ops, node.comparators):
            right = read(item)
            if not _COMPARISONS[type(op)](left, right):
                return False
            left = right
        return True

    return bool(read(tree))
