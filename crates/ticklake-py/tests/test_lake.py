"""The Python package from end to end, on a directory and with real nodes."""

from datetime import date, datetime, timedelta

import numpy as np
import polars as pl
import pyarrow as pa
import pyarrow.dataset
import pytest
import ticklake

TRADES = pa.schema(
    [
        ("underlying", pa.string()),
        ("option_id", pa.int64()),
        ("time", pa.timestamp("us")),
        ("price", pa.decimal128(12, 2)),
        ("size", pa.float64()),
    ]
)
NAMES = ["SPX", "NDX", "VIX"]
START = datetime(2026, 1, 5, 14, 30)


def trades(first: int, count: int) -> dict:
    numbers = range(first, first + count)
    return {
        "option_id": [n % 30 for n in numbers],
        "underlying": [NAMES[n % 30 % 3] for n in numbers],
        "time": [START + timedelta(seconds=n) for n in numbers],
        "price": pa.array([n / 4 for n in numbers]).cast(pa.decimal128(12, 2)),
        "size": [float(n) for n in numbers],
    }


@pytest.fixture
def lake(tmp_path):
    return ticklake.connect(f"file://{tmp_path}/lake")


@pytest.fixture
def table(lake):
    lake.create_table("market.trades", TRADES, key="option_id", cluster_by="underlying", time="time", file_keys=10)
    return "market.trades"


def sizes(rows) -> list[float]:
    return sorted(rows.column("size").to_pylist())


def test_a_load_takes_anything_that_comes_in_parts(lake, table, tmp_path):
    parts = [trades(first, 100) for first in range(0, 1000, 100)]
    lake.write(table, (part for part in parts), id="monday")
    lake.write(table, iter(parts), id="monday")  # tried again
    assert sizes(lake.read(table)) == list(range(1000))

    whole = pa.table(trades(1000, 500))
    pyarrow.dataset.write_dataset(
        whole, tmp_path / "files", format="parquet", max_rows_per_file=100, max_rows_per_group=100
    )
    lake.write(table, pyarrow.dataset.dataset(tmp_path / "files"), memory_bytes=1 << 20)
    lake.write(table, pa.table(trades(1500, 100)).to_reader())
    lake.write(table, pl.from_arrow(pa.table(trades(1600, 100))).lazy())
    assert sizes(lake.read(table)) == list(range(1700))

    def broken():
        yield trades(5000, 10)
        raise ValueError("the source is gone")

    with pytest.raises(ticklake.TicklakeError, match="the source is gone"):
        lake.write(table, broken())
    files = [file for part in parts for file in lake.stage(table, iter([part]))]
    lake.publish(table, files, replace=True)
    assert sizes(lake.read(table)) == list(range(1000))


def test_history_is_found_by_key_cluster_and_time(lake, table):
    lake.write(table, trades(0, 3000))
    lake.write(table, pa.table(trades(3000, 300)))
    assert lake.tables() == [table]
    assert sizes(lake.read(table)) == list(range(3300))
    found = lake.read(table, where={"option_id": 7}, columns=["size", "price"])
    assert found.column_names == ["size", "price"] and sizes(found) == list(range(7, 3300, 30))
    both = lake.read(table, where={"underlying": "SPX", "option_id": [3, 4]})
    assert sizes(both) == list(range(3, 3300, 30))
    part = lake.read(table, start=START + timedelta(seconds=10), end=np.datetime64(START) + np.timedelta64(20, "s"))
    assert sizes(part) == list(range(10, 20))
    assert lake.read(table, where={"option_id": 99}).num_rows == 0
    # A new connection sees the same.
    assert ticklake.connect(lake.url).read(table).num_rows == 3300


def test_errors_say_what_is_wrong(lake, table):
    with pytest.raises(ticklake.AlreadyExists):
        lake.create_table(table, TRADES, key="option_id", cluster_by="underlying")
    with pytest.raises(ticklake.NotFound):
        lake.read("market.none")
    with pytest.raises(ticklake.InvalidRequest, match="size"):
        lake.read(table, where={"size": 1})
    with pytest.raises(ticklake.InvalidRequest, match="columns"):
        lake.write(table, {"option_id": [1]})
    with pytest.raises(ticklake.InvalidRequest):
        lake.create_table("market.other", TRADES, key="price")
    assert issubclass(ticklake.Unavailable, ticklake.TicklakeError)


def test_matrices_and_windows(lake):
    schema = pa.schema(
        [("quote", pa.int64()), ("date", pa.date32()), ("px", pa.decimal128(18, 2)), ("w", pa.float64())]
    )
    lake.create_table("eq.daily", schema, key="quote", time="date", partition=[("date", "month")], unique=True)
    days = np.arange("2026-01-01", "2026-04-01", dtype="datetime64[D]")
    quotes = np.array([30, 10, 20])
    px = np.round(np.random.default_rng(1).uniform(1, 500, (len(days), 3)), 2)
    px[:40, 1] = np.nan
    w = np.full_like(px, np.nan)
    w[5, 2] = 0.25
    lake.write_matrix("eq.daily", days, quotes, {"px": px, "w": w})
    found = lake.read_matrix("eq.daily", days, quotes)
    assert found.series == [30, 10, 20] and found.times.dtype == days.dtype
    np.testing.assert_array_equal(found["px"], px)
    np.testing.assert_array_equal(found["w"], w)
    lake.write_matrix("eq.daily", days[:1], [30], {"px": [[7.25]], "w": [[np.nan]]})
    assert lake.read_matrix("eq.daily", days[:1], [30], ["px"])["px"].tolist() == [[7.25]]
    px[0, 0] = 7.25

    order = np.argsort(quotes)
    windows = list(lake.scan_window("eq.daily", days, 20, step=10, fields=["px"], chunk_bytes=2000))
    assert len(windows) == (len(days) - 20) // 10 + 1
    for index, window in enumerate(windows):  # they stay valid
        rows = slice(index * 10, index * 10 + 20)
        assert window.series == ([10, 20, 30] if index * 10 + 20 > 40 else [20, 30])
        np.testing.assert_array_equal(window.times, days[rows])
        np.testing.assert_array_equal(window.grids["px"], px[rows][:, order])
        np.testing.assert_array_equal(window["px"], window.grids["px"][:, window.columns])
    lives = {10: (None, date(2026, 1, 5)), 30: ("2026-02-01", None)}
    first, *_, last = lake.scan_window("eq.daily", days, 30, lives=lives, fields=["px"])
    assert first.series == [10] and last.series == [30]
    with pytest.raises(ticklake.InvalidRequest, match="exactly"):
        lake.write_matrix("eq.daily", days[:1], [30], {"px": [[0.125]], "w": [[1.0]]})
    with pytest.raises(ticklake.InvalidRequest, match="shape"):
        lake.write_matrix("eq.daily", days[:2], [30], {"px": [[1.0]], "w": [[1.0]]})


def test_live_rows_bars_and_subscriptions(lake, table):
    lake.write(table, trades(0, 600))
    bars = ticklake.ohlcv(timedelta(minutes=1))
    lake.create_bars(table, "market.minutes", bars)
    with lake.serve("a") as node:
        assert node.address.startswith("127.0.0.1:")
        with lake.subscribe(table, history=True, durable=True, where={"option_id": [1, 2]}) as live:
            with lake.producer(table, "feed") as feed:
                feed.write(trades(600, 300))
                assert sizes(lake.read(table)) == list(range(900)), "before it is published"
                feed.write(trades(900, 300))
            assert feed.buffered_bytes == 0 and feed.forgotten == 0
            seen = []
            while len(seen) < 80:
                rows = live.next(10)
                assert rows is not None
                seen += sizes(rows)
            assert sorted(seen) == sorted([*range(1, 1200, 30), *range(2, 1200, 30)])
        assert [node["name"] for node in lake.nodes()] == ["a"] and lake.nodes()[0]["scheduler"]

        now = lake.sum(table, bars)
        kept = lake.read("market.minutes")
        assert now.sort_by([("option_id", "ascending"), ("time", "ascending")]).equals(
            kept.sort_by([("option_id", "ascending"), ("time", "ascending")]).cast(now.schema)
        )
        assert sum(now.column("volume").to_pylist()) == sum(range(1200))
        assert sum(now.column("count").to_pylist()) == 1200
        lake.promote(table)
        assert lake.update_bars("market.minutes")
        lake.maintain(table)
        assert sizes(lake.read(table)) == list(range(1200))
    # Without any node, everything that was written is there.
    assert sizes(lake.read(table)) == list(range(1200))


def test_other_libraries(lake, table):
    polars = pytest.importorskip("polars")
    lake.write(table, polars.DataFrame(pa.table(trades(0, 50))))
    assert sizes(polars.from_arrow(lake.read(table)).to_arrow()) == list(range(50))
    pandas = pytest.importorskip("pandas")
    lake.write(table, pandas.DataFrame({name: pa.array(values).to_pandas() for name, values in trades(50, 50).items()}))
    assert sizes(lake.read(table)) == list(range(100))


def test_a_key_has_one_producer(lake, table):
    with lake.serve("a"):
        first = lake.producer(table, "first")
        first.write(trades(0, 30))
        second = lake.producer(table, "second")
        with pytest.raises(ticklake.Claimed, match="first"):
            second.write(trades(0, 30))
        assert sizes(lake.read(table)) == list(range(30)), "no copies"
        with lake.producer(table, "second", take_over=True) as second:
            second.write(trades(30, 30))
        with pytest.raises(ticklake.Claimed, match="second"):
            first.write(trades(60, 30))
        # History can be loaded all the same, and does not change whose the keys are.
        lake.write(table, trades(90, 30))
        second.write(trades(120, 30))
        second.flush()
        assert sizes(lake.read(table)) == [*range(60), *range(90, 150)]
