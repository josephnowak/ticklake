"""What the fields of bars say. These objects only describe it: Python builds them once, and Rust computes with them."""

from __future__ import annotations

import math
import numbers
from collections.abc import Callable
from typing import Any, Self

from ticklake import _core
from ticklake._core import InvalidRequest


class _Node:
    """Something with a number, and arithmetic with it."""

    __slots__ = ("_node",)

    def __init__(self, node: Any) -> None:
        self._node = node

    @classmethod
    def _number(cls, value: float) -> Any:
        raise NotImplementedError

    @classmethod
    def _pair(cls, op: str, a: Any, b: Any) -> Any:
        raise NotImplementedError

    @classmethod
    def _of(cls, value: Any) -> Any:
        if isinstance(value, cls):
            return value._node
        if isinstance(value, _Node):
            raise InvalidRequest(
                f"{value!r} is a number of each row or of all, and not both: sum up both sides, or none"
            )
        if isinstance(value, bool) or not isinstance(value, numbers.Real) or not math.isfinite(value):
            return None
        return cls._number(float(value))

    def _with(self, op: str, other: Any, *, turned: bool = False) -> Any:
        node = self._of(other)
        if node is None:
            return NotImplemented
        a, b = (node, self._node) if turned else (self._node, node)
        return type(self)(self._pair(op, a, b))

    def __add__(self, other: Any) -> Self:
        return self._with("add", other)

    def __radd__(self, other: Any) -> Self:
        return self._with("add", other, turned=True)

    def __sub__(self, other: Any) -> Self:
        return self._with("sub", other)

    def __rsub__(self, other: Any) -> Self:
        return self._with("sub", other, turned=True)

    def __mul__(self, other: Any) -> Self:
        return self._with("mul", other)

    def __rmul__(self, other: Any) -> Self:
        return self._with("mul", other, turned=True)

    def __truediv__(self, other: Any) -> Self:
        return self._with("div", other)

    def __rtruediv__(self, other: Any) -> Self:
        return self._with("div", other, turned=True)

    def __neg__(self) -> Self:
        return self._with("mul", -1.0)


class Expr(_Node):
    """A number of each row: a column (`ticklake.col`), or arithmetic with columns. It is null where one of them is, and such rows
    do not count."""

    __slots__ = ()

    @classmethod
    def _number(cls, value: float) -> Any:
        return value

    @classmethod
    def _pair(cls, op: str, a: Any, b: Any) -> Any:
        return {"op": op, "of": [a, b]}

    def __repr__(self) -> str:
        return _show(self._node)

    def first(self) -> Aggregate:
        """The first number, by time. Nulls do not count."""
        return Aggregate({"first": self._node})

    def last(self) -> Aggregate:
        """The last number, by time. Nulls do not count."""
        return Aggregate({"last": self._node})

    def min(self) -> Aggregate:
        return Aggregate({"min": self._node})

    def max(self) -> Aggregate:
        return Aggregate({"max": self._node})

    def sum(self) -> Aggregate:
        return Aggregate({"sum": self._node})

    def count(self) -> Aggregate:
        """How many rows have a number. `ticklake.count()` counts all."""
        return Aggregate({"count": self._node})

    def mean(self) -> Aggregate:
        return Aggregate({"mean": self._node})

    def var(self) -> Aggregate:
        """The variance of a sample, null for less than two rows."""
        return Aggregate({"var": self._node})

    def std(self) -> Aggregate:
        """The standard deviation of a sample, null for less than two rows."""
        return Aggregate({"std": self._node})

    def weighted_mean(self, by: Expr | str) -> Aggregate:
        """The mean, weighed by another column: prices by sizes."""
        return Aggregate({"weighted": [self._node, _expr(by)._node]})

    def apply(self, function: str, *others: Expr | str) -> Aggregate:
        """What a function says that `ticklake.aggregate` has given this name. It gets this, and the `others`."""
        columns = [self._node, *(_expr(other)._node for other in others)]
        return Aggregate({"custom": {"function": function, "columns": columns}})


class Aggregate(_Node):
    """A number of all rows in a bucket, or arithmetic with such numbers."""

    __slots__ = ()

    @classmethod
    def _number(cls, value: float) -> Any:
        return {"number": value}

    @classmethod
    def _pair(cls, op: str, a: Any, b: Any) -> Any:
        return {"pair": {"op": op, "of": [a, b]}}

    def __repr__(self) -> str:
        return _show_aggregate(self._node)


def col(name: str) -> Expr:
    """A column of the rows: `ticklake.col("price").max()`."""
    if not isinstance(name, str):
        raise InvalidRequest(f"{name!r} is no name of a column")
    return Expr(name)


def count() -> Aggregate:
    """How many rows there are."""
    return Aggregate("rows")


def aggregate(name: str) -> Callable[[Callable[..., float]], Callable[..., float]]:
    """Give a function a name, and use it as `ticklake.col("price").apply(name)`:

        @ticklake.aggregate("range")
        def price_range(times, price):
            return price.max() - price.min()

    It is called with the rows of one bucket in the order of time, as NumPy arrays: the times as whole numbers, and each
    column as doubles with NaN for null. It gives one number. Every process that computes such bars must have it: also those of the
    nodes, if they keep a table of such bars up to date."""

    def register(function: Callable[..., float]) -> Callable[..., float]:
        def call(times: Any, columns: list[Any]) -> float:
            return float(function(times.to_numpy(), *(column.to_numpy() for column in columns)))

        _core.register(name, call)
        return function

    return register


def _expr(value: Expr | str) -> Expr:
    if isinstance(value, str):
        return col(value)
    if not isinstance(value, Expr):
        raise InvalidRequest(f"{value!r} is no column, and no arithmetic with columns")
    return value


def encode(measures: Any) -> list[Any]:
    """Named aggregates as Rust reads them."""
    found = []
    for name, measure in measures.items():
        if not isinstance(measure, Aggregate):
            why = "say how to sum it up, such as .last()" if isinstance(measure, Expr) else "use ticklake.col"
            raise InvalidRequest(f"{name} = {measure!r} is no aggregate: {why}")
        found.append((name, measure._node))
    return found


def functions(measures: Any) -> list[str]:
    """The names of the functions that aggregates call."""

    def of(node: Any) -> list[str]:
        if not isinstance(node, dict):
            return []
        if "custom" in node:
            return [node["custom"]["function"]]
        return [name for part in node["pair"]["of"] for name in of(part)] if "pair" in node else []

    return sorted({name for measure in measures.values() for name in of(measure._node)})


_SIGNS = {"add": "+", "sub": "-", "mul": "*", "div": "/"}


def _show(node: Any) -> str:
    if isinstance(node, str):
        return f"col({node!r})"
    if isinstance(node, float):
        return repr(node)
    a, b = node["of"]
    return f"({_show(a)} {_SIGNS[node['op']]} {_show(b)})"


def _show_aggregate(node: Any) -> str:
    if node == "rows":
        return "count()"
    ((kind, of),) = node.items()
    if kind == "number":
        return repr(of)
    if kind == "pair":
        a, b = of["of"]
        return f"({_show_aggregate(a)} {_SIGNS[of['op']]} {_show_aggregate(b)})"
    if kind == "weighted":
        return f"{_show(of[0])}.weighted_mean({_show(of[1])})"
    if kind == "custom":
        first, *others = map(_show, of["columns"])
        return f"{first}.apply({', '.join([repr(of['function']), *others])})"
    return f"{_show(of)}.{kind}()"
