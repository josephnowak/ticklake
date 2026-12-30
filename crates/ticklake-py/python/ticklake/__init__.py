"""Ticklake: live and historical time series on an object store, in Apache Iceberg.

    import ticklake
    lake = ticklake.connect("file:///data/lake")          # or s3://bucket/prefix
    trades = lake.create_table("market.trades", schema, key="option_id", cluster_by="underlying", time="time")
    trades.write(table)                                   # history, straight into Iceberg
    trades.read(where={"option_id": 42}, start="2026-01-01")

    node = lake.serve("node-1")                           # or `ticklake node` on each machine
    with trades.producer("feed") as feed:                 # live rows
        feed.write(ticks)

`lake.table("market.trades")` gives a table that exists. Everything that a `Table` does, `Lake` does with its name:
`lake.read("market.trades", ...)`.

Tables go in and out as Arrow, and anything that gives Arrow is accepted: pyarrow, Polars, pandas, or a
dictionary of columns. `read_matrix` and `iter_matrix` give NumPy arrays, with a row for each time and a column for each key.
"""

from __future__ import annotations

import json
import re
import sys
import warnings
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from functools import partial, wraps
from inspect import signature
from types import EllipsisType
from typing import Any, Concatenate, ParamSpec, Self, TypeVar

import numpy as np
import pyarrow as pa

from ticklake._core import (
    AlreadyExists,
    Claimed,
    Forbidden,
    InvalidRequest,
    NotFound,
    TicklakeError,
    Unavailable,
)
from ticklake._core import Lake as _Lake
from ticklake._expressions import Aggregate, Expr, aggregate, col, count
from ticklake._expressions import encode as _measures
from ticklake._expressions import functions as _functions
from ticklake._partitions import Auto, Partition, PartitionBy, auto, bucket, day, hour, month, truncate, year
from ticklake._partitions import decode as _partitions_of
from ticklake._partitions import encode as _partitions
from ticklake._partitions import size as _size

__all__ = [
    "Aggregate",
    "AlreadyExists",
    "Auto",
    "Bars",
    "Batch",
    "Book",
    "Claimed",
    "Expr",
    "Forbidden",
    "InvalidRequest",
    "Lake",
    "Mirror",
    "NotFound",
    "Partition",
    "Snapshot",
    "Table",
    "TableInfo",
    "TicklakeError",
    "Unavailable",
    "aggregate",
    "auto",
    "bucket",
    "col",
    "connect",
    "count",
    "day",
    "hour",
    "month",
    "truncate",
    "year",
]

Key = int | str | tuple[int | str, ...]
Time = str | date | datetime | np.datetime64 | int
Duration = str | timedelta | np.timedelta64 | int
"""`"5m"`, `"1h30m"` or `"100ms"`, or a number in the unit of the table's time."""


def connect(url: str, *, cache_bytes: int = 0, cache_dir: str | None = None, cache_dir_bytes: int = 50 << 30) -> Lake:
    """Open a lake: `s3://bucket/prefix` or `file:///directory`. It is created by its first table.

    `cache_bytes` of data files stay in memory, and up to `cache_dir_bytes` in a directory, which the processes of a machine
    can share."""
    return Lake(url, cache_bytes=cache_bytes, cache_dir=cache_dir, cache_dir_bytes=cache_dir_bytes)


def _bytes_of(limit: Any) -> Any:
    return limit if limit is None or limit is ... else _size(limit)


def _list(value: str | Iterable[str] | None) -> list[str]:
    return [] if value is None else [value] if isinstance(value, str) else list(value)


def _parts(key: Any) -> list[int | str]:
    parts = key if isinstance(key, (tuple, list)) else (key,)
    return [part if isinstance(part, str) else int(part) for part in parts]


def _keys(keys: Iterable[Any] | None) -> list[list[int | str]] | None:
    if keys is None:
        return None
    return [_parts(key) for key in (keys.tolist() if isinstance(keys, np.ndarray) else keys)]


def _plain(key: tuple[int | str, ...]) -> Key:
    return key[0] if len(key) == 1 else key


def _arrow(data: Any) -> pa.Table:
    """Anything that is a table, with plain text columns."""
    if isinstance(data, pa.RecordBatch):
        data = pa.Table.from_batches([data])
    elif isinstance(data, Mapping):
        data = pa.table(dict(data))
    elif not isinstance(data, pa.Table):
        arrow = hasattr(data, "__arrow_c_stream__") or hasattr(data, "__arrow_c_array__")
        data = pa.table(data) if arrow else pa.Table.from_pandas(data, preserve_index=False)
    for at, field in enumerate(data.schema):
        kind = field.type.value_type if pa.types.is_dictionary(field.type) else field.type
        if pa.types.is_string(kind) or pa.types.is_large_string(kind) or pa.types.is_string_view(kind):
            kind = pa.string()
        if pa.types.is_timestamp(kind) and kind.unit in ("s", "ms"):
            kind = pa.timestamp("us", kind.tz)
        if kind != field.type:
            data = data.set_column(at, field.name, data.column(at).cast(kind))
    return data


def _unit(kind: pa.DataType) -> str:
    """The unit of a time, as NumPy names it."""
    if pa.types.is_date32(kind):
        return "D"
    if pa.types.is_timestamp(kind):
        return kind.unit
    raise InvalidRequest(f"{kind} is no time")


def _unit_of(data: pa.Table, name: str) -> str:
    if name not in data.column_names:
        raise InvalidRequest(f"no column {name!r}")
    return _unit(data.schema.field(name).type)


_UNITS = {"w": "W", "d": "D", "h": "h", "m": "m", "s": "s", "ms": "ms", "us": "us", "ns": "ns"}


def _duration(text: str) -> np.timedelta64:
    """From `1h30m`. Months and years have no fixed length, and `m` is a minute."""
    parts = re.findall(r"(\d+)(ms|us|ns|[wdhms])", text)
    if not parts or "".join(number + unit for number, unit in parts) != text:
        raise InvalidRequest(f"{text!r} is no duration such as '5m', '1h30m' or '100ms'")
    return sum(
        (np.timedelta64(int(number), _UNITS[unit]) for number, unit in parts[1:]),
        np.timedelta64(int(parts[0][0]), _UNITS[parts[0][1]]),
    )


def _span(value: Duration, unit: str) -> int:
    """A duration in a unit. A number is taken as it is."""
    if isinstance(value, str):
        value = _duration(value)
    if isinstance(value, (int, np.integer)) and not isinstance(value, np.timedelta64):
        return int(value)
    exact = np.timedelta64(value)
    whole = exact.astype(f"timedelta64[{unit}]")
    if whole != exact:
        raise InvalidRequest(f"{value} is finer than {unit}")
    return int(whole.astype(np.int64))


def _whole_times(values: Any, unit: str) -> list[int]:
    """Times as whole numbers. Numbers are taken as they are."""
    array = np.asarray(values)
    if array.dtype.kind in "iu":
        return array.astype(np.int64).tolist()
    exact = array.astype("datetime64")
    whole = exact.astype(f"datetime64[{unit}]")
    if np.any(whole != exact):
        raise InvalidRequest(f"these times are finer than {unit}")
    return whole.astype(np.int64).tolist()


def _whole_time(value: Time, unit: str) -> int:
    if isinstance(value, datetime) and value.tzinfo is not None:
        value = value.astimezone(UTC).replace(tzinfo=None)
    return _whole_times([value], unit)[0]


def _encode_measures(measures: Mapping[str, Aggregate]) -> str:
    return json.dumps(_measures(measures))


@dataclass(frozen=True)
class TableInfo:
    """What a table was made with. `Lake.describe` tells it."""

    name: str
    schema: pa.Schema
    key: tuple[str, ...]
    cluster_by: tuple[str, ...]
    time: str | None
    partition_by: tuple[str | Partition, ...]
    """The partitions of new files, as `create_table` takes them. With `auto` those that are chosen now."""
    auto: Auto | None
    file_bytes: int
    file_rows: int | None
    file_keys: int | None
    time_first: bool
    unique: bool
    known_at: str | None
    keep_days: int | None
    keep_bytes: int | None
    keep_commits_days: int | None
    """`None` is 7 days."""
    keep_commits_bytes: int | None
    claim_idle: timedelta | None
    units: dict[str, int]


@dataclass(frozen=True)
class _Table:
    schema: pa.Schema
    identity: list[str]
    key: list[str]
    time: str | None
    known_at: str | None

    @property
    def unit(self) -> str:
        """The unit of the time column, as NumPy names it."""
        if self.time is None:
            raise InvalidRequest("the table has no time")
        return _unit(self.schema.field(self.time).type)

    def times(self, values: Any, unit: str | None = None) -> list[int]:
        return _whole_times(values, unit or self.unit)

    def time_of(self, value: Time | None) -> int | None:
        return None if value is None else _whole_time(value, self.unit)

    def selection(self, where: Mapping[str, Any] | None, start: Time | None, end: Time | None) -> str:
        values = {}
        for name, wanted in (where or {}).items():
            if isinstance(wanted, np.ndarray):
                wanted = wanted.tolist()
            many = wanted if isinstance(wanted, (list, tuple, set, frozenset)) else [wanted]
            if name not in self.identity:
                raise InvalidRequest(f"rows are found by {self.identity} and by time, and not by {name}")
            values[name] = [part if isinstance(part, str) else int(part) for part in many]
        return json.dumps({"values": values, "from": self.time_of(start), "until": self.time_of(end)})

    def join(self, batches: list[pa.RecordBatch], columns: Sequence[str] | None) -> pa.Table:
        fields = list(self.schema) if columns is None else [self.schema.field(name) for name in columns]
        return _join(batches, pa.schema(fields))

    def rows(self, data: Any) -> pa.RecordBatchReader:
        """Any table as Arrow with the columns and types of this one. What comes in parts is read when it is needed."""
        parts = _parts_of(data)
        if parts is None:
            return self._fit(data).to_reader(_BATCH_ROWS)
        batches = (batch for part in parts for batch in self._fit(part).to_batches(_BATCH_ROWS))
        return pa.RecordBatchReader.from_batches(self.schema, batches)

    def _fit(self, data: Any) -> pa.Table:
        if isinstance(data, pa.RecordBatch):
            data = pa.Table.from_batches([data])
        elif isinstance(data, Mapping):
            data = pa.table({name: _column(data[name], self.schema, name) for name in data})
        elif not isinstance(data, pa.Table):
            arrow = hasattr(data, "__arrow_c_stream__") or hasattr(data, "__arrow_c_array__")
            data = pa.table(data) if arrow else pa.Table.from_pandas(data, preserve_index=False)
        names = self.schema.names
        odd = [name for name in data.column_names if name not in names]
        missing = [name for name in names if name not in data.column_names]
        if odd or any(not self.schema.field(name).nullable for name in missing):
            raise InvalidRequest(f"the table has the columns {names}, and not {odd or 'without ' + str(missing)}")
        for name in missing:
            data = data.append_column(name, pa.nulls(len(data), self.schema.field(name).type))
        columns = [data.column(name).cast(self.schema.field(name).type) for name in names]
        return pa.Table.from_arrays(columns, schema=self.schema)


_BATCH_ROWS = 1 << 18


def _parts_of(data: Any) -> Iterable[Any] | None:
    """The parts of something that need not be in memory at once, or `None` for a table."""
    if isinstance(data, (pa.Table, pa.RecordBatch, Mapping)):
        return None
    if isinstance(data, (pa.RecordBatchReader, Iterator)):
        return data
    if hasattr(data, "to_batches") and hasattr(data, "count_rows"):  # a dataset or a scanner of pyarrow
        return data.to_batches()
    if hasattr(data, "collect_batches"):  # a LazyFrame of Polars
        return data.collect_batches()
    return None


def _column(values: Any, schema: pa.Schema, name: str) -> Any:
    if isinstance(values, (pa.Array, pa.ChunkedArray)):
        return values
    if isinstance(values, np.ndarray):
        return pa.array(values)
    return pa.array(values, schema.field(name).type if name in schema.names else None)


@dataclass(frozen=True, repr=False)
class Batch:
    """Consecutive rows of a calendar. `batch["close"]` is a read-only array with a row for each time and a column for each key,
    and NaN where there is no value. No access copies anything, and the arrays stay valid for as long as somebody has them."""

    times: np.ndarray
    keys: tuple[Key, ...]
    """The columns: the same in each batch of a scan."""
    overlap: int
    """So many of the first rows were in the batch before, too."""
    _grids: dict[str, np.ndarray]

    def __getitem__(self, field: str) -> np.ndarray:
        return self._grids[field]

    def __repr__(self) -> str:
        return f"Batch(shape={self.shape}, fields={self.fields}, overlap={self.overlap})"

    @property
    def fields(self) -> tuple[str, ...]:
        return tuple(self._grids)

    @property
    def shape(self) -> tuple[int, int]:
        return len(self.times), len(self.keys)

    @property
    def nbytes(self) -> int:
        """The memory of all fields, with the rows that come again."""
        return sum(grid.nbytes for grid in self._grids.values())


class Bars:
    """Rows summed up by key and time bucket: how long a bucket is, and what each field says.

        ticklake.Bars("1m", close=ticklake.col("price").last(), volume=ticklake.col("size").sum(), trades=ticklake.count())

    Buckets start at multiples of `every` since 1970 (UTC). `order` names an integer column that orders rows of the same time. The
    same bars can be computed now (`Lake.aggregate`), kept by the nodes (`Lake.create_bars`) or followed (`Lake.follow_bars`)."""

    __slots__ = ("every", "fields", "order")

    def __init__(self, every: Duration, *, order: str | None = None, **fields: Aggregate) -> None:
        _measures(fields)  # an error comes here, and not when somebody uses them
        if isinstance(every, str):
            _duration(every)
        self.every, self.order, self.fields = every, order, fields

    @classmethod
    def ohlcv(cls, every: Duration, *, price: str = "price", volume: str = "size", order: str | None = None) -> Bars:
        """Open, high, low, close and volume. `with_columns` adds others."""
        of = col(price)
        fields = {"open": of.first(), "high": of.max(), "low": of.min(), "close": of.last()}
        return cls(every, order=order, **fields, volume=col(volume).sum())

    def with_columns(self, **fields: Aggregate) -> Bars:
        """These bars with more fields, or with others under a name that they have."""
        bars = Bars(self.every, order=self.order)
        _measures(fields)
        bars.fields = {**self.fields, **fields}
        return bars

    def __repr__(self) -> str:
        fields = "".join(f", {name}={measure!r}" for name, measure in self.fields.items())
        order = "" if self.order is None else f", order={self.order!r}"
        return f"Bars({self.every!r}{order}{fields})"

    def _encode(self, table: _Table) -> str:
        every = _span(self.every, table.unit)
        return json.dumps({"every": every, "measures": _measures(self.fields), "order": self.order})


@dataclass(frozen=True)
class Book:
    """An order book at a time. Each side has a row for each level, the best first: price, size, and the number of orders,
    which is 0 in a book of level 2."""

    time: np.datetime64
    bids: np.ndarray
    asks: np.ndarray
    seq: int | None
    """The number of the last change."""
    unknown: int
    """Changes since the last `clear` that could not be applied: of orders that the book did not have, or without what they
    need."""

    @property
    def complete(self) -> bool:
        """Whether all changes could be applied. If not, there is a gap in the feed, and the book may be wrong. A gap in a book
        of level 2 cannot be seen."""
        return self.unknown == 0


class Lake:
    """A lake. It can be used from several threads."""

    def __init__(
        self, url: str, *, cache_bytes: int = 0, cache_dir: str | None = None, cache_dir_bytes: int = 50 << 30
    ) -> None:
        self.url = url
        self._cached = cache_bytes > 0 or cache_dir is not None
        self._core = _Lake(url, cache_bytes, None if cache_dir is None else (cache_dir, cache_dir_bytes))
        self._known: dict[str, _Table] = {}
        self._nodes: list[Node] = []

    def __repr__(self) -> str:
        return f"Lake({self.url!r})"

    def _table(self, name: str) -> _Table:
        if name not in self._known:
            self._known[name] = _Table(*self._core.describe(name))
        return self._known[name]

    # Tables.

    def create_table(
        self,
        name: str,
        schema: pa.Schema,
        *,
        key: str | Sequence[str],
        cluster_by: str | Sequence[str] = (),
        time: str | None = None,
        partition_by: PartitionBy | None = None,
        file_bytes: int | None = None,
        file_rows: int | None = None,
        file_keys: int | None = None,
        time_first: bool = False,
        unique: bool = False,
        known_at: str | None = None,
        keep_days: int | None = None,
        keep_bytes: int | str | None = None,
        keep_commits_days: int | None = None,
        keep_commits_bytes: int | str | None = None,
        claim_idle: timedelta | None = timedelta(hours=8),
        units: Mapping[str, int] | None = None,
    ) -> Table:
        """Create `namespace.table`, and return it.

        * `key` is the column, or the columns, that say what a row is about, and `cluster_by` keeps related keys together: an
          option and its underlying.
        * `partition_by` divides the table by any columns: `"index_id"` has a partition for each index, and
          `["index_id", ticklake.month("date")]` for each index and month. There are `year`, `month`, `day`, `hour`, `bucket`
          and `truncate`. `ticklake.auto(bytes="1GB")` chooses, and changes them as the table grows. Without it there is
          one for each day, if there is a `time`, and `[]` is none.
        * `time_first` sorts files by time before the key, for reads of all keys at some times.
        * `unique` keeps one row for each key and time, the newest. Other engines can see older copies until a compaction.
        * `known_at` names a timestamp column that says when each row became known. Rows without it get the time of
          their writing. See `read_known`.
        * `keep_days` and `keep_bytes` limit how much is kept, and `keep_commits_days` and `keep_commits_bytes` how much of old
          versions. See `set_retention`, which can change them later.
        * `claim_idle`: a key whose producer has sent nothing for so long is free for another one. `None` is never. See
          `retire`.
        * `units` names integer columns that count parts of 1, such as `{"price": 64}`.
        """
        definition = {
            "key": _list(key),
            "cluster_by": _list(cluster_by),
            "time": time,
            **_partitions(partition_by),
            "file_bytes": file_bytes,
            "file_rows": file_rows,
            "file_keys": file_keys,
            "time_first": time_first,
            "unique": unique,
            "known_at": known_at,
            "keep_days": keep_days,
            "keep_bytes": _bytes_of(keep_bytes),
            "keep_commits_days": keep_commits_days,
            "keep_commits_bytes": _bytes_of(keep_commits_bytes),
            "claim_idle_s": None if claim_idle is None else max(1, int(claim_idle.total_seconds())),
            "units": dict(units or {}),
        }
        self._core.create_table(name, schema, json.dumps(definition))
        return Table(self, name)

    def table(self, name: str) -> Table:
        """A table that exists. If it does not, this is `NotFound`."""
        self._table(name)
        return Table(self, name)

    def tables(self) -> list[str]:
        return self._core.tables()

    def describe(self, name: str) -> TableInfo:
        """What a table was made with: its columns, key, partitions and the rest."""
        found = json.loads(self._core.definition(name))
        partition_by, chosen = _partitions_of(found)
        idle = found["claim_idle_s"]
        same = (
            "time",
            "file_bytes",
            "file_rows",
            "file_keys",
            "time_first",
            "unique",
            "known_at",
            "keep_days",
            "keep_bytes",
            "keep_commits_days",
            "keep_commits_bytes",
            "units",
        )
        return TableInfo(
            name=name,
            schema=self.schema(name),
            key=tuple(found["key"]),
            cluster_by=tuple(found["cluster_by"]),
            partition_by=partition_by,
            auto=chosen,
            claim_idle=None if idle is None else timedelta(seconds=idle),
            **{field: found[field] for field in same},
        )

    def schema(self, table: str) -> pa.Schema:
        return self._table(table).schema

    def set_retention(
        self,
        table: str,
        *,
        keep_days: int | None | EllipsisType = ...,
        keep_bytes: int | str | None | EllipsisType = ...,
        keep_commits_days: int | None | EllipsisType = ...,
        keep_commits_bytes: int | str | None | EllipsisType = ...,
    ) -> None:
        """Change how much a table keeps. What is not given stays as it is, and `None` takes a limit away.

        * `keep_days`: files go when all of their rows are older, by the `time` of the table.
        * `keep_bytes`, such as `"500GB"`: while the files of the table have more, those of the oldest day go. The newest day
          always stays.
        * `keep_commits_days`: how long old versions of the table can be read. `None` is 7 days.
        * `keep_commits_bytes`: while the files that only old versions have are more, the oldest versions go. Those of the last
          hour always stay.

        The nodes do it when they maintain the table, every hour, or now with `maintain`. What went is deleted from the store
        after `delete_after` of `serve`, which is a day."""
        given = {
            "keep_days": keep_days,
            "keep_bytes": _bytes_of(keep_bytes),
            "keep_commits_days": keep_commits_days,
            "keep_commits_bytes": _bytes_of(keep_commits_bytes),
        }
        limits = {name: limit for name, limit in given.items() if limit is not ...}
        if any(limit is not None and limit < 0 for limit in limits.values()):
            raise InvalidRequest("a limit cannot be negative")
        self._core.set_retention(table, limits)

    def drop_table(self, name: str, *, delete_files: bool = False) -> None:
        """Forget a table. Its files stay on the store, and nobody deletes them. Live rows that are not in the
        Iceberg table yet are lost: `promote` it first to keep them.

        With `delete_files` everything of it is deleted at once: its files, its old versions and the live rows of the nodes. **It
        cannot be undone.** Then its name is free for another table. Stop those who write it first. If this fails half
        way, call it again. It also deletes what an earlier `drop_table` has left."""
        self._core.drop_table(name, delete_files)
        self._known.pop(name, None)

    # History.

    def write(
        self, table: str, data: Any, *, replace: bool = False, memory_bytes: int = 4 << 30, id: str | None = None
    ) -> None:
        """Write rows straight into Iceberg, in one commit: all of them appear at once, or after an error none.

        `data` can be larger than memory if it comes in parts: a `RecordBatchReader`, a `pyarrow.dataset`, a Polars
        `LazyFrame`, or an iterator of tables. About `memory_bytes` are used. Rows in the order of time make the fewest
        files. `replace` first empties the partitions that they fall in, in the same commit: all of them, also of keys that
        are not in these rows. A load with an `id` is done
        once, however often it is tried."""
        self._core.write(table, self._table(table).rows(data), replace, memory_bytes, id)

    def write_matrix(
        self, table: str, times: Any, keys: Iterable[Any], fields: Mapping[str, Any], *, replace: bool = False
    ) -> None:
        """Write the cells that are not NaN. Each field is an array of `[len(times), len(keys)]`."""
        known = self._table(table)
        times, keys = known.times(times), _keys(keys) or []
        grids = []
        for name, values in fields.items():
            grid = np.ascontiguousarray(values, dtype=np.float64)
            if grid.shape != (len(times), len(keys)):
                raise InvalidRequest(f"{name} has the shape {grid.shape}, and not {(len(times), len(keys))}")
            grids.append((name, pa.array(grid.ravel(), from_pandas=False)))
        self._core.write_matrix(table, times, keys, grids, replace)

    # Reads, with the live rows.

    def read(
        self,
        table: str,
        *,
        where: Mapping[str, Any] | None = None,
        start: Time | None = None,
        end: Time | None = None,
        columns: Sequence[str] | None = None,
    ) -> pa.Table:
        """Rows by the values of key and cluster columns, and by time from `start` up to `end`, without it. In a
        table of bars, the bars with the newest rows of their source."""
        return _read(partial(self._core.read, table), self._table(table), where, start, end, columns)

    def read_matrix(
        self,
        table: str,
        calendar: Any,
        *,
        fields: Sequence[str] | None = None,
        keys: Iterable[Any] | None = None,
        lives: Mapping[Any, tuple[Time | None, Time | None]] | None = None,
        by_day: bool = True,
    ) -> Batch:
        """A dense NumPy array for each field: a row for each time of the calendar and a column for each key, all at once.
        Each field takes `8 * len(calendar) * len(keys)` bytes. For more than fits in memory there is `iter_matrix`, which
        explains the arguments."""
        return _read_matrix(
            partial(self._core.iter_matrix, table), self._table(table), calendar, fields, keys, lives, by_day
        )

    def iter_matrix(
        self,
        table: str,
        calendar: Any,
        *,
        fields: Sequence[str] | None = None,
        keys: Iterable[Any] | None = None,
        lives: Mapping[Any, tuple[Time | None, Time | None]] | None = None,
        batch_size: int | str | None = None,
        batch_rows: int | None = None,
        overlap: int = 0,
        prefetch: int = 1,
        by_day: bool = True,
    ) -> Iterator[Batch]:
        """The same as `read_matrix`, but batch after batch, for more than fits in memory.

        * `keys` are the columns, in this order. Without it they are all keys of the table, sorted, also those that are listed
          later: their names alone tell something of the future.
        * `lives` says when each key was listed and delisted: `{key: (first, end)}`, where `end` is not in it any more and
          `None` is open. Values outside are hidden.
        * `batch_size` is the memory that a batch takes, such as `"512MB"`, with all its fields and the rows of `overlap`. It is
          1 GiB unless you say otherwise. A batch has at least one new row, also if that takes more.
        * With `batch_rows`, each batch has so many new rows instead, whatever memory that takes.
        * With `overlap`, a batch begins with so many rows of before, for calculations that look back.
        * `prefetch` batches are read ahead while you compute, and take memory too: with 1, two batches are there. With 0, each is
          read when you ask for it.
        * With `by_day=False` the calendar has exact times. Otherwise a cell is the last value of its day (UTC).

        All batches see one moment of the table, live rows included."""
        call = partial(self._core.iter_matrix, table)
        sizes = (batch_size, batch_rows, overlap, prefetch)
        return _iter_matrix(call, self._table(table), calendar, fields, keys, lives, sizes, by_day)

    def last(
        self, table: str, *, where: Mapping[str, Any] | None = None, start: Time | None = None, end: Time | None = None
    ) -> pa.Table:
        """The newest row of each key."""
        known = self._table(table)
        return known.join([self._core.last(table, known.selection(where, start, end), None)], None)

    def recent(
        self,
        table: str,
        *,
        where: Mapping[str, Any] | None = None,
        start: Time | None = None,
        end: Time | None = None,
        last: bool = False,
    ) -> pa.Table:
        """The rows that the nodes have in memory: the last seconds or minutes, by how much memory they have. The store is not
        read, so this takes a millisecond or less for a few keys. With `last` only the newest row of each key.
        In a table with `unique`, the newest copy of each row that they have."""
        known = self._table(table)
        return known.join(self._core.recent(table, known.selection(where, start, end), last), None)

    def read_known(
        self,
        table: str,
        as_of: Time,
        *,
        where: Mapping[str, Any] | None = None,
        start: Time | None = None,
        end: Time | None = None,
        columns: Sequence[str] | None = None,
        revisions: str = "newest",
    ) -> pa.Table:
        """What was known at a time, in a table with `known_at`: of each key and time the newest revision of then, or with
        `revisions="all"` every one."""
        if revisions not in ("newest", "all"):
            raise InvalidRequest("revisions are 'newest' or 'all'")
        known = self._table(table)
        if known.known_at is None:
            raise InvalidRequest(f"{table} does not say when rows became known")
        time = _whole_time(as_of, _unit(known.schema.field(known.known_at).type))
        names = None if columns is None else list(columns)
        found = self._core.read_known(table, known.selection(where, start, end), names, time, revisions == "all")
        return known.join([found], columns)

    def scan(self, table: str) -> Any:
        """A Polars `LazyFrame` of the table with its live rows. Nothing is read before it is collected.

        Polars then reads the files straight from the store, only those that conditions on the key, the cluster and the time
        leave, and only the columns that it needs. The nodes are asked for nothing but the rows that they have not published
        yet, at most half a minute of them. With `collect(engine="streaming")` or `sink_parquet` the data need not fit in memory."""
        from ticklake._polars import scan

        known = self._table(table)

        def plan(bounds: Any, columns: list[str] | None) -> Any:
            where = {name: list(values) for name, values in bounds.values.items()}
            return self._core.plan(table, known.selection(where, bounds.start, bounds.end), columns)

        direct = not self._cached and not self.url.startswith("memory://")
        return scan(known, plan, self.url, direct)

    def pin(self, table: str, *, as_of: Time | None = None) -> Snapshot:
        """Hold a table as it is now, live rows included, so that several reads see the same. With `as_of`, as Iceberg had
        it at that time (UTC), for as long as snapshots are kept: 7 days."""
        moment = None if as_of is None else _whole_time(as_of, "us")
        return Snapshot(self._core.pin(table, moment), self._table(table))

    def read_chunk(self, chunk: bytes) -> pa.Table:
        """Read a part that `Snapshot.split` made, maybe in another process."""
        batches = self._core.read_chunk(chunk)
        if not batches:
            return pa.table({})
        return _join(batches, batches[0].schema)

    def replay(
        self,
        table: str,
        *,
        where: Mapping[str, Any] | None = None,
        start: Time | None = None,
        end: Time | None = None,
        order: str | None = None,
        batch_rows: int = 10_000,
        speed: float | None = None,
    ) -> Iterator[pa.RecordBatch]:
        """All rows that the table has now, live ones included, in the order of time: as fast as possible, or at `speed` times
        real time. `order` names a column that orders the rows of one time, such as the feed's number, and then a repeated row
        comes once. One time partition is in memory at a time. Rows that come in later are not in it: see `subscribe`."""
        known = self._table(table)
        replay = self._core.replay(table, known.selection(where, start, end), order, batch_rows, speed)
        while (rows := replay.next()) is not None:
            yield rows

    def sql(self, statement: str) -> pa.Table:
        """Run a statement of SQL (DataFusion) over the tables, live rows included. It can only read.

        This process reads the files straight from the store, and the nodes only give what they have not published yet. The
        rows stream through the statement, and the answer is a table in memory: for a large one see `sql_reader`."""
        schema, batches = self._core.sql(statement)
        return _join(batches, schema)

    def sql_reader(self, statement: str, *, memory_bytes: int | None = None) -> pa.RecordBatchReader:
        """Run a statement and give its rows as they come. With `memory_bytes`, sorts, groups and joins that need more go to
        temporary files."""
        schema, stream = self._core.sql_stream(statement, memory_bytes)
        plain = pa.schema([pa.field(field.name, field.type) for field in schema])

        def batches() -> Iterator[pa.RecordBatch]:
            while (rows := stream.next()) is not None:
                yield pa.RecordBatch.from_arrays(rows.columns, schema=plain)

        return pa.RecordBatchReader.from_batches(plain, batches())

    # Loads by many workers.

    def stage(self, table: str, data: Any, *, memory_bytes: int = 4 << 30) -> list[str]:
        """Write rows as files that nobody sees until `publish` gets what this returns. Any process can do it, with the same
        `data` as in `write`."""
        return self._core.stage(table, self._table(table).rows(data), memory_bytes)

    def publish(self, table: str, files: Iterable[str], *, replace: bool = False, id: str | None = None) -> None:
        """Add the files of all workers in one commit. `replace` first empties the partitions they fall in. A load with an
        `id` is added once, however often this is called."""
        self._core.publish(table, list(files), replace, id)

    # Bars.

    def aggregate(
        self,
        table: str,
        bars: Bars,
        *,
        where: Mapping[str, Any] | None = None,
        start: Time | None = None,
        end: Time | None = None,
    ) -> pa.Table:
        """Bars of any rows, computed now, live rows included."""
        known = self._table(table)
        batch = self._core.aggregate(table, known.selection(where, start, end), bars._encode(known))
        return pa.Table.from_batches([batch])

    def create_bars(self, table: str, name: str, bars: Bars) -> Table:
        """Create a table that keeps the bars of another, and return it. Nodes keep it up to date, or `update_bars` does.

        Functions of `ticklake.aggregate` are in this process and not in the table. The nodes cannot fold such bars row by row: the
        scheduler computes them from all their rows, and only if its process has the functions too. You get a warning."""
        if own := _functions(bars.fields):
            warnings.warn(
                f"{name} needs {', '.join(own)}. Nodes keep it up to date only if each of them runs in a Python process that has "
                "registered it, and `ticklake node` cannot. Otherwise call `update_bars` from a process that has",
                stacklevel=2,
            )
        self._core.create_bars(table, name, bars._encode(self._table(table)))
        return Table(self, name)

    def update_bars(self, name: str) -> bool:
        """Bring a table of bars up to date with its source. Returns whether there was anything new."""
        return self._core.update_bars(name)

    def follow_bars(
        self,
        table: str,
        bars: Bars,
        *,
        where: Mapping[str, Any] | None = None,
        start: Time | None = None,
        durable: bool = False,
        keep: int = 10,
    ) -> Subscription:
        """Bars as their rows come in, computed here: each answer has the new state of every bar that changed. They start with
        the bar of `start`. The newest `keep` buckets stay in memory; rows for older ones make them be read again."""
        known = self._table(table)
        selection = known.selection(where, start, None)
        return Subscription(self._core.follow_bars(table, selection, bars._encode(known), durable, keep))

    # Order books.

    def create_book(
        self,
        name: str,
        key: Mapping[str, type],
        *,
        cluster_by: str | Sequence[str] = (),
        level: int = 2,
        every: Duration = "1h",
        lateness: Duration = "5m",
    ) -> None:
        """Create the tables of an order book: `<name>_deltas` takes the changes of the feed, and `<name>_snapshots` the whole
        book every so often, which nodes or `advance_book` make. `key` has the key and cluster columns, each `int` or `str`.

        A change has the key, `time`, `seq` (the feed's number), `action`, `side` (`B` or `A`), `price`, `size` and
        `order_id`. With level 2 the action is `set` (the size at a price, 0 takes it away). With level 3 it is `add`,
        `modify`, `cancel` or `execute`. `clear` empties a book of any level."""
        columns = [(column, kind is str) for column, kind in key.items()]
        self._core.create_book(name, columns, _list(cluster_by), level, _span(every, "us"), _span(lateness, "us"))

    def book(self, name: str, at: Time | Sequence[Time], *, where: Mapping[str, Any]) -> Any:
        """The book of one key at a time, or at several, with all changes up to then, live ones included. A key that has no
        changes at all is `NotFound`."""
        many = isinstance(at, (list, tuple, np.ndarray))
        times = [_whole_time(time, "us") for time in (at if many else [at])]
        known = self._table(f"{name}_deltas")
        found = self._core.books_at(name, known.selection(where, None, None), times)
        levels = lambda side: np.array(side, dtype=np.float64).reshape(-1, 3)
        books = [
            Book(np.datetime64(time, "us"), levels(bids), levels(asks), seq, unknown)
            for time, (seq, unknown, bids, asks) in zip(times, found, strict=True)
        ]
        return books if many else books[0]

    def advance_book(self, name: str) -> bool:
        """Make the snapshots of a book that are due. Returns whether there were any."""
        return self._core.advance_book(name) is not None

    def rebuild_book(self, name: str, start: Time) -> None:
        """Make the snapshots again from the month of `start` on, after changes that came later than `lateness`."""
        self._core.rebuild_book(name, _whole_time(start, "us"))

    # Live rows.

    def producer(
        self,
        table: str,
        name: str,
        *,
        buffer_bytes: int = 256 << 20,
        overflow: str = "wait",
        patience: float = 60.0,
        take_over: bool = False,
        ahead: int = 0,
    ) -> Producer:
        """Send live rows. The name is that of a feed: a newer process with the same name ends the older one.

        A key belongs to the first producer that writes it, and rows of another one are refused with `Claimed`, unless
        it was made with `take_over`: then the key is its own from there on. Rows are kept here until they are in the
        store. If they fill the buffer, `write` waits.

        With `overflow="drop"`, `write` never waits, whatever the nodes do. If the buffer is full the oldest rows go: first
        copies of those that a node has, and then those that nobody has. `Producer.lost` counts the rows that are lost.

        With `ahead`, `write` only puts rows into a queue and returns while up to so many batches (and 32 MB) are not
        confirmed, which is much faster with small batches. A task sends them, and again if they were lost. An error may
        then be about rows of an earlier call. `receive` waits until the nodes have all rows."""
        if overflow not in ("wait", "drop"):
            raise InvalidRequest("overflow is 'wait' or 'drop'")
        core = self._core.producer(table, name, buffer_bytes, overflow == "drop", patience, take_over, ahead)
        return Producer(core, self._table(table))

    def retire(self, table: str, keys: Iterable[Any]) -> int:
        """Take keys from their producers, for options that have expired or a feed that is gone. Their rows stay, and the next
        producer that writes one of them has it. Returns how many had a producer."""
        return self._core.retire(table, _keys(keys) or [])

    def subscribe(
        self,
        table: str,
        *,
        where: Mapping[str, Any] | None = None,
        start: Time | None = None,
        history: bool = False,
        durable: bool = False,
    ) -> Subscription:
        """Follow the rows that come in. With `history` (or a `start`) first those that are there. With `durable` each row comes
        exactly once, up to half a minute later, also when nodes die."""
        known = self._table(table)
        selection = known.selection(where, start, None)
        return Subscription(self._core.subscribe(table, selection, history or start is not None, durable))

    def mirror(
        self,
        table: str,
        *,
        where: Mapping[str, Any] | None = None,
        start: Time | None = None,
        rows: int | None = None,
        span: Duration | None = None,
        durable: bool = False,
    ) -> Mirror:
        """Keep the newest rows of some keys in this process: the last `rows` of each, or those of the last `span`. With
        `start` it begins with the rows since then, and has them when this returns."""
        known = self._table(table)
        keep = None if span is None else _span(span, known.unit)
        return Mirror(self._core.mirror(table, known.selection(where, start, None), rows, keep, durable), known)

    # The cluster.

    def metrics(self) -> str:
        """The state of the nodes and the tables in the text format of Prometheus."""
        return self._core.metrics()

    def serve_gateway(
        self, name: str, *, bind: str = "127.0.0.1:8086", token: str | None = None, namespace: str = "lake"
    ) -> Server:
        """Take rows in the line protocol of InfluxDB over HTTP (`/api/v2/write`), and show metrics at `/metrics`. `name` is that
        of its producer. A measurement without a dot is a table in `namespace`."""
        return Server(self._core.serve_gateway(name, bind, token, namespace))

    def serve_sql(
        self, *, bind: str = "127.0.0.1:32010", token: str | None = None, certificate: tuple[bytes, bytes] | None = None
    ) -> Server:
        """Serve SQL over Arrow Flight, for ADBC and JDBC. `certificate` has the certificate and its key as PEM."""
        return Server(self._core.serve_sql(bind, token, certificate))

    def serve(
        self,
        name: str,
        *,
        bind: str = "127.0.0.1:0",
        advertise: str | None = None,
        log: str | bool = True,
        memory_bytes: int = 1 << 30,
        flush_every: float = 30.0,
        promote_every: float = 600.0,
        maintain_every: float = 3600.0,
        delete_after: float = 86400.0,
        encrypt: bool = True,
        open_files: int = 128 << 10,
    ) -> Node:
        """Run a node in this process. Other machines run `ticklake node`, or this.

        `log` keeps rows on the disk of the node until they are on the store. It can be a directory, or `False` for none. The
        times are in seconds: from memory to files on the store, from there to Iceberg, between two compactions, and until a
        file is deleted that nothing uses any more, which is an hour at least.

        Each client that is connected is an open file for the system, and so is each connection to the store. The limit of this
        process (`ulimit -n`) is raised to `open_files`, if the system lets it."""
        every = (flush_every, promote_every, maintain_every, delete_after)
        limits = (memory_bytes, open_files)
        directory = None if isinstance(log, bool) else log
        node = Node(self._core.serve(name, bind, advertise, directory, log is not False, limits, every, encrypt))
        # It works for as long as the lake is here, also if nobody keeps what this returns.
        self._nodes.append(node)
        node._owner = self._nodes
        return node

    def nodes(self) -> list[dict[str, Any]]:
        """Each node, whether it answers, and what of its own work does not succeed at the moment."""
        found = []
        for name, address, state in self._core.nodes():
            answers = state is not None
            leads, memory, failing = state or (False, None, [])
            names = ("work", "table", "error", "seconds")
            found.append(
                {
                    "name": name,
                    "address": address,
                    "answers": answers,
                    "scheduler": leads,
                    "memory_bytes": memory,
                    "failing": [dict(zip(names, each, strict=True)) for each in failing],
                }
            )
        return found

    def promote(self, table: str) -> None:
        """Publish live rows to Iceberg now, where any engine sees them. The scheduler does it every 10 minutes."""
        self._core.promote(table)

    def maintain(self, table: str) -> None:
        """Compact and clean a table now. The scheduler does it every hour, and leaves small files until they are worth it."""
        self._core.maintain(table)


def _read(
    call: Callable[..., Any],
    known: _Table,
    where: Mapping[str, Any] | None,
    start: Time | None,
    end: Time | None,
    columns: Sequence[str] | None,
) -> pa.Table:
    return known.join(call(known.selection(where, start, end), None if columns is None else list(columns)), columns)


def _memory(batch_size: int | str | None) -> int:
    if batch_size is None:
        return 1 << 30
    if not isinstance(batch_size, str) and batch_size < 1_000_000:
        raise InvalidRequest(
            f'batch_size is memory, such as "512MB", and {batch_size} bytes are too few. For a number of rows there is batch_rows'
        )
    return _size(batch_size)


def _iter_matrix(
    call: Callable[..., Any],
    known: _Table,
    calendar: Any,
    fields: Sequence[str] | None,
    keys: Iterable[Any] | None,
    lives: Mapping[Any, tuple[Time | None, Time | None]] | None,
    sizes: tuple[int | str | None, int | None, int, int],
    by_day: bool,
) -> Iterator[Batch]:
    batch_size, batch_rows, overlap, prefetch = sizes
    if batch_size is not None and batch_rows is not None:
        raise InvalidRequest("either batch_size or batch_rows")
    if min(overlap, prefetch, batch_rows or 0) < 0:
        raise InvalidRequest("batches, overlap and prefetch cannot be negative")
    unit = "D" if by_day else known.unit
    life = None
    if lives is not None:
        bound = lambda time: None if time is None else known.times([time], unit)[0]
        life = [(_parts(key), bound(first), bound(last)) for key, (first, last) in lives.items()]
    rows, wanted = known.times(calendar, unit), None if fields is None else list(fields)
    batches = call(rows, by_day, wanted, _keys(keys), life, batch_rows, _memory(batch_size), (overlap, prefetch))
    times = np.asarray(rows, dtype=np.int64).view(f"datetime64[{unit}]")
    times.flags.writeable = False
    return _batches(batches, times)


def _read_matrix(
    call: Callable[..., Any],
    known: _Table,
    calendar: Any,
    fields: Sequence[str] | None,
    keys: Iterable[Any] | None,
    lives: Mapping[Any, tuple[Time | None, Time | None]] | None,
    by_day: bool,
) -> Batch:
    whole = next(_iter_matrix(call, known, calendar, fields, keys, lives, (None, sys.maxsize, 0, 0), by_day), None)
    if whole is None:
        raise InvalidRequest("a matrix needs at least one time in its calendar")
    return whole


def _batches(batches: Any, times: np.ndarray) -> Iterator[Batch]:
    names, fields = tuple(_plain(name) for name in batches.series()), batches.fields()
    while (batch := batches.next()) is not None:
        first, end, overlap, grids = batch
        shape = (end - first, len(names))
        arrays = {field: _grid(values, shape) for field, values in zip(fields, grids, strict=True)}
        yield Batch(times[first:end], names, overlap, arrays)


class Snapshot:
    """One moment of a table. It reads as a `Lake` does, and always the same rows."""

    def __init__(self, core: Any, table: _Table) -> None:
        self._core, self._table = core, table

    def read(
        self,
        *,
        where: Mapping[str, Any] | None = None,
        start: Time | None = None,
        end: Time | None = None,
        columns: Sequence[str] | None = None,
    ) -> pa.Table:
        return _read(self._core.read, self._table, where, start, end, columns)

    def read_matrix(
        self,
        calendar: Any,
        *,
        fields: Sequence[str] | None = None,
        keys: Iterable[Any] | None = None,
        lives: Mapping[Any, tuple[Time | None, Time | None]] | None = None,
        by_day: bool = True,
    ) -> Batch:
        """As `Lake.read_matrix`."""
        return _read_matrix(self._core.iter_matrix, self._table, calendar, fields, keys, lives, by_day)

    def iter_matrix(
        self,
        calendar: Any,
        *,
        fields: Sequence[str] | None = None,
        keys: Iterable[Any] | None = None,
        lives: Mapping[Any, tuple[Time | None, Time | None]] | None = None,
        batch_size: int | str | None = None,
        batch_rows: int | None = None,
        overlap: int = 0,
        prefetch: int = 1,
        by_day: bool = True,
    ) -> Iterator[Batch]:
        """As `Lake.iter_matrix`."""
        sizes = (batch_size, batch_rows, overlap, prefetch)
        return _iter_matrix(self._core.iter_matrix, self._table, calendar, fields, keys, lives, sizes, by_day)

    def split(
        self,
        *,
        where: Mapping[str, Any] | None = None,
        start: Time | None = None,
        end: Time | None = None,
        columns: Sequence[str] | None = None,
        rows: int = 10_000_000,
    ) -> list[bytes]:
        """Divide a read into parts of about `rows` rows, for Dask, Ray or a pool of processes. `Lake.read_chunk` reads one."""
        names = None if columns is None else list(columns)
        return self._core.split(self._table.selection(where, start, end), names, rows)


def _join(batches: list[pa.RecordBatch], schema: pa.Schema) -> pa.Table:
    plain = pa.schema([pa.field(field.name, field.type) for field in schema])
    return pa.Table.from_batches(
        [pa.RecordBatch.from_arrays(batch.columns, schema=plain) for batch in batches], schema=plain
    )


def _grid(values: pa.Array, shape: tuple[int, int]) -> np.ndarray:
    return values.to_numpy(zero_copy_only=True).reshape(shape)


class Producer:
    """Sends live rows. When `write` returns, a node has them, unless `ahead` is set. When `receive` returns, a node has them,
    and when `flush` does, they are in the store."""

    def __init__(self, core: Any, table: _Table) -> None:
        self._core, self._table = core, table

    def write(self, data: Any) -> None:
        """After `Unavailable` the rows are kept, and the next call sends them: do not write them again. After `Claimed` only the
        rows of the keys of another producer are gone."""
        self._core.write(self._table.rows(data))

    def receive(self) -> None:
        """Wait until the nodes have all rows."""
        self._core.receive()

    def flush(self) -> None:
        self._core.flush()

    @property
    def buffered_bytes(self) -> int:
        return self._core.state()[0]

    @property
    def forgotten(self) -> int:
        """Batches whose copy was given up here before they were published. They may be stored all the same."""
        return self._core.state()[1]

    @property
    def lost(self) -> int:
        """Rows that were given up and are not stored anywhere."""
        return self._core.state()[2]

    def __enter__(self) -> Self:
        return self

    def __exit__(self, kind: type[BaseException] | None, *_: object) -> None:
        if kind is None:
            self.flush()


class Subscription:
    """Rows as they come in, as Arrow batches."""

    def __init__(self, core: Any) -> None:
        self._core = core

    def next(self, timeout: float = 1.0) -> pa.RecordBatch | None:
        """The next rows, or `None` if none came in time."""
        return self._core.next(timeout)

    def __iter__(self) -> Iterator[pa.RecordBatch]:
        while True:
            if (rows := self.next(5.0)) is not None:
                yield rows

    def close(self) -> None:
        self._core.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()


class Mirror:
    """The newest rows of some keys in this process. A task keeps them up to date."""

    def __init__(self, core: Any, table: _Table) -> None:
        self._core, self._table = core, table

    def last(self) -> pa.Table:
        """The newest row of each key."""
        return self._table.join([self._core.last()], None)

    def rows(self, keys: Iterable[Any] | None = None) -> pa.Table:
        """The rows of some keys by their whole identity (cluster columns first), or of all: each in the order of time."""
        return self._table.join([self._core.rows(_keys(keys))], None)

    @property
    def received(self) -> int:
        """How many rows have come in."""
        return self._core.received()

    def close(self) -> None:
        self._core.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()


class Server:
    """A server in this process."""

    def __init__(self, core: Any) -> None:
        self._core = core

    @property
    def address(self) -> str:
        return self._core.address

    def stop(self) -> None:
        self._core.stop()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.stop()


class Node:
    """A node in this process. It works until `stop` or `leave`, or until its `Lake` is gone."""

    def __init__(self, core: Any) -> None:
        self._core = core
        self._owner: list[Node] = []

    def _forget(self) -> None:
        if self in self._owner:
            self._owner.remove(self)

    @property
    def address(self) -> str | None:
        return self._core.address()

    def stop(self) -> None:
        """Publish everything and stop. The node keeps its keys for its next start."""
        self._core.stop(False)
        self._forget()

    def leave(self) -> None:
        """Give the keys to the other nodes, and stop."""
        self._core.stop(True)
        self._forget()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.stop()


_P = ParamSpec("_P")
_R = TypeVar("_R")


def _of_table(method: Callable[Concatenate[Lake, str, _P], _R]) -> Callable[Concatenate[Table, _P], _R]:
    """The same method, of a table instead of a lake and a name."""

    @wraps(method)
    def call(self: Table, *args: _P.args, **kwargs: _P.kwargs) -> _R:
        return method(self.lake, self.name, *args, **kwargs)

    whole = signature(method)
    own, _, *rest = whole.parameters.values()
    call.__signature__ = whole.replace(parameters=[own, *rest])  # type: ignore[attr-defined]
    del call.__wrapped__  # type: ignore[attr-defined]
    return call


class Table:
    """A table of a lake: `lake.table("market.trades")`. Each method is that of `Lake` with the same name."""

    def __init__(self, lake: Lake, name: str) -> None:
        self.lake = lake
        self.name = name

    def __repr__(self) -> str:
        return f"Table({self.name!r}, {self.lake!r})"

    @property
    def schema(self) -> pa.Schema:
        return self.lake.schema(self.name)

    def at(self, as_of: Time) -> Snapshot:
        """The table as it was then, for reads that all see the same. `pin()` is the one of now, with the live rows."""
        return self.lake.pin(self.name, as_of=as_of)

    def drop(self, *, delete_files: bool = False) -> None:
        """See `Lake.drop_table`."""
        self.lake.drop_table(self.name, delete_files=delete_files)

    describe = _of_table(Lake.describe)
    set_retention = _of_table(Lake.set_retention)
    promote = _of_table(Lake.promote)
    maintain = _of_table(Lake.maintain)

    write = _of_table(Lake.write)
    write_matrix = _of_table(Lake.write_matrix)
    stage = _of_table(Lake.stage)
    publish = _of_table(Lake.publish)

    read = _of_table(Lake.read)
    read_matrix = _of_table(Lake.read_matrix)
    iter_matrix = _of_table(Lake.iter_matrix)
    last = _of_table(Lake.last)
    recent = _of_table(Lake.recent)
    read_known = _of_table(Lake.read_known)
    scan = _of_table(Lake.scan)
    pin = _of_table(Lake.pin)
    replay = _of_table(Lake.replay)
    aggregate = _of_table(Lake.aggregate)
    create_bars = _of_table(Lake.create_bars)

    producer = _of_table(Lake.producer)
    retire = _of_table(Lake.retire)
    subscribe = _of_table(Lake.subscribe)
    mirror = _of_table(Lake.mirror)
