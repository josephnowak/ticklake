"""A lazy scan for Polars.

Nothing is read before the frame is collected. Then the catalog says which files can have what the query asks for, Polars
reads those straight from the store, and the nodes only give the rows that they have not published yet. The rows go on to
the rest of the query in batches, so a query that fits in memory only in parts works with `collect(engine="streaming")`
or `sink_parquet`.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Iterator
from typing import Any

import pyarrow as pa

MOST = {"Milliseconds": 1_000, "Microseconds": 1_000_000, "Nanoseconds": 1_000_000_000}


class Bounds:
    """What a condition says of the keys and the time. What is not understood only means that more is read, because Polars
    filters again."""

    def __init__(self, identity: list[str], time: str | None, unit: str | None) -> None:
        self.identity, self.time, self.unit = identity, time, unit
        self.values: dict[str, set[Any]] = {}
        self.start: int | None = None
        self.end: int | None = None

    def _literal(self, node: Any) -> Any:
        """A plain value, or a time as `(units, units per second)`."""
        kind, value = next(iter(node["Literal"]["Scalar"].items()))
        if kind == "Datetime":
            return (value[0], MOST[value[1]])
        if kind == "Date":
            return (value * 86_400, 1)
        if kind == "List":
            table = pa.ipc.open_stream(bytes(value)).read_all()
            values = table.column(0).to_pylist()
            return [part for value in values for part in (value if isinstance(value, list) else [value])]
        if kind == "String" or "Int" in kind:
            return value
        raise ValueError(kind)

    def _bound(self, node: Any, *, up: bool) -> int:
        """A time in the unit of the table. If it falls between two units, the one above."""
        value, per_second = self._literal(node)
        own = {"D": 1 / 86_400, "us": 1_000_000, "ns": 1_000_000_000}[self.unit or "us"]
        exact = value * 1_000_000_000 // per_second  # nanoseconds
        size = int(1_000_000_000 / own)
        return exact // size + 1 if up else -(-exact // size)

    def _from(self, time: int) -> None:
        self.start = time if self.start is None else max(self.start, time)

    def _until(self, time: int) -> None:
        self.end = time if self.end is None else min(self.end, time)

    def _only(self, name: str, values: set[Any]) -> None:
        if name in self.identity and all(isinstance(value, (int, str)) for value in values):
            self.values[name] = self.values.get(name, values) & values

    def add(self, node: Any) -> None:
        try:
            self._add(node)
        except (AttributeError, IndexError, KeyError, StopIteration, TypeError, ValueError, pa.ArrowException):
            pass

    def _add(self, node: Any) -> None:
        if "BinaryExpr" in node:
            node = node["BinaryExpr"]
            left, op, right = node["left"], node["op"], node["right"]
            if op == "And":
                self.add(left)
                self.add(right)
                return
            if "Column" not in left:
                left, right = right, left
                op = {"Lt": "Gt", "LtEq": "GtEq", "Gt": "Lt", "GtEq": "LtEq"}.get(op, op)
            name = left["Column"]
            if name != self.time:
                if op == "Eq":
                    self._only(name, {self._literal(right)})
            elif op == "GtEq":
                self._from(self._bound(right, up=False))
            elif op == "Gt":
                self._from(self._bound(right, up=True))
            elif op == "Lt":
                self._until(self._bound(right, up=False))
            elif op == "LtEq":
                self._until(self._bound(right, up=True))
            elif op == "Eq":
                self._from(self._bound(right, up=False))
                self._until(self._bound(right, up=True))
            return
        call = node["Function"]
        kind, how = next(iter(call["function"]["Boolean"].items()))
        name = call["input"][0]["Column"]
        if kind == "IsIn":
            values = self._literal(call["input"][1])
            if isinstance(values, list):
                self._only(name, set(values))
        elif kind == "IsBetween" and name == self.time:
            low, high = call["input"][1:]
            self._from(self._bound(low, up=how["closed"] in ("Right", "None")))
            self._until(self._bound(high, up=how["closed"] in ("Both", "Right")))


def _options(url: str) -> dict[str, str] | None:
    """What Polars must know of the store beyond the `AWS_` variables, which it reads itself."""
    bucket = url.removeprefix("s3://").split("/")[0]
    if url.startswith("s3://") and bucket.endswith("--x-s3"):
        return {"aws_s3_express": "true", "aws_virtual_hosted_style_request": "true"}
    return None


def _frame(plan: Any, unique: bool, cells: list[str], schema: Any, url: str) -> Any:
    """The files and the rows of a plan as one lazy frame."""
    import polars as pl

    def files(paths: list[str]) -> pl.LazyFrame:
        paths = [path.removeprefix("file://") for path in paths]
        how: Any = {"glob": False, "hive_partitioning": False, "storage_options": _options(url)}
        return pl.scan_parquet(paths, schema=schema, **how)

    def rows(batch: pa.RecordBatch) -> pl.LazyFrame:
        return pl.DataFrame(pl.from_arrow(pa.Table.from_batches([batch]))).select(list(schema)).lazy()

    single: list[str] = []
    parts: list[pl.LazyFrame] = []
    for paths, live, merge in plan.groups(unique):
        if merge:  # from old to new, and the newest row of each cell stays
            group = [*(files([path]) for path in paths), *(rows(batch) for batch in live)]
            whole = pl.concat(group, how="vertical")
            parts.append(whole.unique(subset=cells, keep="last", maintain_order=True))
        else:
            single += paths
            parts += [rows(batch) for batch in live]
    if single:
        parts.insert(0, files(single))
    return pl.concat(parts, how="vertical") if parts else pl.LazyFrame(schema=schema)


def scan(table: Any, plan: Callable[[Bounds, list[str] | None], Any], url: str, direct: bool) -> Any:
    """`plan` makes the plan for some bounds. Without `direct` the files are read by Ticklake, with its cache."""
    import polars as pl
    from polars.io.plugins import register_io_source

    schema = pl.DataFrame(pl.from_arrow(table.schema.empty_table())).schema
    cells = [*table.identity, *([table.time] if table.time else [])]

    def bounds_of(predicate: pl.Expr | None) -> Bounds:
        bounds = Bounds(table.identity, table.time, table.unit if table.time else None)
        if predicate is not None:
            try:
                tree = json.loads(predicate.meta.serialize(format="json"))
            # Polars promises no format, and without it the read is only larger.
            except (AttributeError, TypeError, ValueError, pl.exceptions.PolarsError):
                tree = {}
            bounds.add(tree)
        return bounds

    def source(
        columns: list[str] | None, predicate: pl.Expr | None, rows: int | None, batch: int | None
    ) -> Iterator[pl.DataFrame]:
        found, unique = plan(bounds_of(predicate), None if direct else columns)
        if direct and found.is_plain():
            frame = _frame(found, unique, cells, schema, url)
            frame = frame if columns is None else frame.select(columns)
            frame = frame if rows is None else frame.head(rows)
            frame = frame if predicate is None else frame.filter(predicate)
            yield from frame.collect_batches(chunk_size=batch, maintain_order=False, engine="streaming")
            return
        reader, wanted = found.read(), list(schema) if columns is None else columns
        while (rows is None or rows > 0) and (part := reader.next()) is not None:
            frame = pl.DataFrame(pl.from_arrow(pa.Table.from_batches([part]))).select(wanted)
            if rows is not None:
                frame = frame.head(rows)
                rows -= frame.height
            yield frame if predicate is None else frame.filter(predicate)

    return register_io_source(source, schema=schema)
