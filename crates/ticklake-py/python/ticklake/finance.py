"""Joins by time, trading sessions, and splits and dividends, on any Arrow data.

    from ticklake import finance
    trades = lake.read("market.trades", where={"symbol": "SPX"})
    quotes = lake.read("market.quotes", where={"symbol": "SPX"})
    finance.asof_join(trades, quotes, by="symbol")

Rows come out in the order in which they went in, unless a function says otherwise.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from datetime import UTC, date, datetime, time, timedelta
from typing import Any

import numpy as np
import pyarrow as pa

from ticklake import (
    Aggregate,
    Duration,
    InvalidRequest,
    Time,
    _arrow,
    _core,
    _encode_measures,
    _list,
    _span,
    _unit_of,
    _whole_time,
)

__all__ = [
    "SessionCalendar",
    "adjust",
    "asof_join",
    "dividend_factors",
    "split_factors",
    "window_join",
]

Measures = Mapping[str, Aggregate]


def _table(batch: pa.RecordBatch) -> pa.Table:
    return pa.Table.from_batches([batch])


def asof_join(
    left: Any,
    right: Any,
    *,
    by: str | Sequence[str] = (),
    on: str = "time",
    right_on: str | None = None,
    direction: str = "backward",
    tolerance: Duration | None = None,
    strict: bool = False,
    known_at: str | None = None,
    suffix: str = "_right",
) -> pa.Table:
    """Give each left row the right row of its key that is nearest in time: the last one before it (`backward`), the first
    after it (`forward`), or the closer (`nearest`). A right row of the same time counts, unless `strict`.

    With `known_at`, a column of the right rows, only what was known at the time of the left row counts, and of that the
    newest period. Without a match the right columns are null."""
    left, right = _arrow(left), _arrow(right)
    limit = None if tolerance is None else _span(tolerance, _unit_of(left, on))
    return _table(
        _core.asof_join(
            left.to_reader(),
            right.to_reader(),
            _list(by),
            on,
            right_on,
            direction,
            limit,
            strict,
            known_at,
            suffix,
        )
    )


def window_join(
    left: Any,
    right: Any,
    window: tuple[Duration, Duration],
    measures: Measures,
    *,
    by: str | Sequence[str] = (),
    on: str = "time",
    right_on: str | None = None,
    prevailing: bool = True,
) -> pa.Table:
    """Add measures of the right rows between `window[0]` and `window[1]` around each left row, both included. With
    `prevailing` the row that is in force when the window opens counts too. Measures are as in `ticklake.Bars`:
    `{"best": ticklake.col("bid").max()}`."""
    left, right = _arrow(left), _arrow(right)
    unit = _unit_of(left, on)
    bounds = (_span(window[0], unit), _span(window[1], unit))
    return _table(
        _core.window_join(
            left.to_reader(), right.to_reader(), _list(by), on, right_on, bounds, prevailing, _encode_measures(measures)
        )
    )


def _day(value: Any) -> int:
    return int(np.datetime64(value, "D").astype(np.int64))


def _micros(value: datetime) -> int:
    if value.tzinfo is not None:
        value = value.astimezone(UTC).replace(tzinfo=None)
    return int(np.datetime64(value, "us").astype(np.int64))


def _date(day: int) -> date:
    return date(1970, 1, 1) + timedelta(days=day)


class SessionCalendar:
    """Trading sessions: a date, and when it opens and closes. A row belongs to a session from its open until before its
    close, and with `include_close` also at the close, when a closing auction prints."""

    def __init__(self, sessions: Iterable[tuple[date, datetime, datetime]]) -> None:
        """From your reference data. Times without a zone are UTC."""
        self._core = _core.Sessions([(_day(day), _micros(first), _micros(last)) for day, first, last in sessions])

    @classmethod
    def _of(cls, core: Any) -> SessionCalendar:
        new = cls.__new__(cls)
        new._core = core
        return new

    @classmethod
    def from_rules(
        cls,
        first: date | str,
        last: date | str,
        *,
        zone: str,
        open: time,
        close: time,
        weekdays: Iterable[int] = range(5),
        holidays: Iterable[date | str] = (),
        early_closes: Mapping[date | str, time] | None = None,
    ) -> SessionCalendar:
        """One session for each weekday (0 is Monday), in the time of a zone such as `America/New_York`. If it opens later
        than it closes, it opens on the evening before."""
        early = {_day(day): at.isoformat() for day, at in (early_closes or {}).items()}
        closed = {_day(day) for day in holidays}
        return cls._of(
            _core.Sessions.from_rules(
                _day(first), _day(last), zone, open.isoformat(), close.isoformat(), set(weekdays), closed, early
            )
        )

    def sessions(self) -> pa.Table:
        """The `session`, `open` and `close` of each, in UTC."""
        days, first, last = zip(*self._core.all(), strict=True) if self._core.all() else ((), (), ())
        return pa.table(
            {
                "session": pa.array(days, pa.int32()).cast(pa.date32()),
                "open": pa.array(first, pa.int64()).cast(pa.timestamp("us")),
                "close": pa.array(last, pa.int64()).cast(pa.timestamp("us")),
            }
        )

    @property
    def dates(self) -> np.ndarray:
        return np.array([day for day, _, _ in self._core.all()], dtype=np.int64).view("datetime64[D]")

    def between(self, first: date | str, last: date | str) -> SessionCalendar:
        return self._of(self._core.between(_day(first), _day(last)))

    def shift(self, day: date | str, sessions: int) -> date:
        """The date so many sessions later, or earlier. 0 gives the day itself, or the next session if it is none."""
        return _date(self._core.shift(_day(day), sessions))

    def label(self, rows: Any, *, on: str = "time", name: str = "session", include_close: bool = True) -> pa.Table:
        """Add the date of the session of each row, or null."""
        return _table(self._core.label(_arrow(rows).to_reader(), on, name, include_close))

    def only(self, rows: Any, *, on: str = "time", include_close: bool = True) -> pa.Table:
        """The rows inside a session."""
        return _table(self._core.only(_arrow(rows).to_reader(), on, include_close))

    def bars(
        self,
        rows: Any,
        measures: Measures,
        *,
        by: str | Sequence[str],
        every: Duration | None = None,
        on: str = "time",
        include_close: bool = True,
    ) -> pa.Table:
        """One bar for each key and session, or with `every` buckets that start at the open. Sorted by key and time."""
        micros = None if every is None else _span(every, "us")
        measures = _encode_measures(measures)
        return _table(self._core.bars(_arrow(rows).to_reader(), _list(by), measures, micros, on, include_close))


def split_factors(splits: Any, *, by: str | Sequence[str], ratio: str = "ratio") -> pa.Table:
    """Actions for `adjust` from rows with the key, `ex` and the new shares for each old one."""
    return _table(_core.split_factors(_arrow(splits).to_reader(), _list(by), ratio))


def dividend_factors(
    dividends: Any,
    closes: Any,
    *,
    by: str | Sequence[str],
    amount: str = "amount",
    close: str = "close",
    on: str = "date",
) -> pa.Table:
    """Actions for `adjust` from cash dividends with the key and `ex`, and unadjusted closes with the time `on`."""
    return _table(
        _core.dividend_factors(_arrow(dividends).to_reader(), _arrow(closes).to_reader(), _list(by), amount, close, on)
    )


def adjust(
    rows: Any,
    actions: Any,
    *,
    by: str | Sequence[str],
    prices: str | Sequence[str] = (),
    volumes: str | Sequence[str] = (),
    on: str = "time",
    as_of: Time | None = None,
    known_at: str | None = None,
    calendar: SessionCalendar | None = None,
) -> pa.Table:
    """Multiply prices and volumes by the factors of all actions after each row. The stored rows do not change.

    A backtest gives `as_of`, or its past prices know of later splits; `known_at` names the column of the actions that says
    when each was announced. Actions with a date as `ex` need rows with dates, or a `calendar`: then they count from the
    open. Several kinds of actions can be put together with `pyarrow.concat_tables`."""
    rows = _arrow(rows)
    limit = None if as_of is None else _whole_time(as_of, _unit_of(rows, on))
    if calendar is not None and not isinstance(calendar, SessionCalendar):
        raise InvalidRequest("the calendar must be a SessionCalendar")
    return _table(
        _core.adjust(
            rows.to_reader(),
            _arrow(actions).to_reader(),
            _list(by),
            on,
            _list(prices),
            _list(volumes),
            limit,
            known_at,
            None if calendar is None else calendar._core,
        )
    )
