"""How a table is divided. These objects only describe it: Rust computes the partition of each row."""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from ticklake._core import InvalidRequest

_NUMBERED = ("bucket", "truncate")
_SIZES = {"B": 1, "KB": 10**3, "MB": 10**6, "GB": 10**9, "TB": 10**12}
_SIZES |= {"KIB": 1 << 10, "MIB": 1 << 20, "GIB": 1 << 30, "TIB": 1 << 40}


@dataclass(frozen=True, repr=False)
class Partition:
    """A column, and what is done with its values. The functions `month`, `bucket` and so on make it."""

    column: str
    by: str
    number: int | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.column, str):
            raise InvalidRequest(f"{self.by} takes the name of a column, and not {self.column!r}")
        if self.by in _NUMBERED and _positive(self.number, f"the number of {self.by}") >= 1 << 31:
            raise InvalidRequest(f"{self.number} is too much for {self.by}")

    def __repr__(self) -> str:
        return f"{self.by}({self.column!r}{'' if self.number is None else f', {self.number}'})"

    @property
    def _transform(self) -> str:
        return self.by if self.number is None else f"{self.by}[{self.number}]"


@dataclass(frozen=True, repr=False)
class Auto:
    """How large a partition should be. The function `auto` makes it."""

    bytes: int | None = None
    keys: int | None = None

    def __repr__(self) -> str:
        given = {"bytes": self.bytes, "keys": self.keys}
        return f"auto({', '.join(f'{name}={value}' for name, value in given.items() if value is not None)})"


def year(column: str) -> Partition:
    """A partition for each year of a date or timestamp (UTC)."""
    return Partition(column, "year")


def month(column: str) -> Partition:
    """A partition for each month of a date or timestamp (UTC)."""
    return Partition(column, "month")


def day(column: str) -> Partition:
    """A partition for each day of a date or timestamp (UTC)."""
    return Partition(column, "day")


def hour(column: str) -> Partition:
    """A partition for each hour of a timestamp (UTC)."""
    return Partition(column, "hour")


def bucket(column: str, count: int) -> Partition:
    """So many partitions, by the hash of a column with many values."""
    return Partition(column, "bucket", count)


def truncate(column: str, width: int) -> Partition:
    """A partition for each first `width` characters of a text, or for each `width` consecutive integers."""
    return Partition(column, "truncate", width)


def auto(*, bytes: int | str | None = None, keys: int | None = None) -> Auto:
    """Let Ticklake choose the partitions, time first, and change them as the table grows: each has about so many bytes, such as
    `"1GB"`, or so many keys. At least one of the two is needed."""
    if bytes is None and keys is None:
        raise InvalidRequest('auto needs a size or a number of keys, such as auto(bytes="1GB")')
    return Auto(None if bytes is None else _size(bytes), None if keys is None else _positive(keys, "keys"))


def _positive(value: Any, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise InvalidRequest(f"{name} is a positive whole number, and not {value!r}")
    return value


def _size(value: int | str) -> int:
    if not isinstance(value, str):
        return _positive(value, "bytes")
    found = re.fullmatch(r"(\d+(?:\.\d+)?)\s*([A-Z]+)", value.strip().upper())
    if found is None or found[2] not in _SIZES:
        raise InvalidRequest(f'{value!r} is no size, such as "512MB" or "1GB"')
    return _positive(int(float(found[1]) * _SIZES[found[2]]), "bytes")


PartitionBy = str | Partition | Auto | Iterable[str | Partition]


def encode(by: PartitionBy | None) -> dict[str, Any]:
    """What the definition of a table says of its partitions."""
    if by is None:
        return {"partition": None, "auto": None}
    if isinstance(by, Auto):
        return {"partition": None, "auto": [by.bytes, by.keys]}
    fields = [by] if isinstance(by, (str, Partition)) or not isinstance(by, Iterable) else list(by)
    return {"partition": [_field(one) for one in fields], "auto": None}


def _field(one: Any) -> tuple[str, str]:
    if isinstance(one, str):
        return one, "identity"
    if isinstance(one, Partition):
        return one.column, one._transform
    if isinstance(one, Auto):
        raise InvalidRequest("auto chooses all partitions, so nothing can stand next to it")
    raise InvalidRequest(f'partition_by takes names of columns, and functions such as month("date"), and not {one!r}')


def decode(found: Mapping[str, Any]) -> tuple[tuple[str | Partition, ...], Auto | None]:
    """The partitions of a table as they can be given to `create_table`."""
    fields: list[str | Partition] = []
    for column, transform in found["partition"]:
        parts = re.fullmatch(r"(\w+)(?:\[(\d+)\])?", transform)
        if transform == "identity" or parts is None:
            fields.append(column)
        else:
            fields.append(Partition(column, parts[1], None if parts[2] is None else int(parts[2])))
    return tuple(fields), None if found["auto"] is None else Auto(*found["auto"])
