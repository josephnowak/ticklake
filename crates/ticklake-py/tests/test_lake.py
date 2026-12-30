"""The Python package from end to end, on a directory and with real nodes."""

import gc
import inspect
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


def test_matrices(lake):
    schema = pa.schema(
        [("quote", pa.int64()), ("date", pa.date32()), ("px", pa.decimal128(18, 2)), ("w", pa.float64())]
    )
    lake.create_table("eq.daily", schema, key="quote", time="date", partition_by=ticklake.month("date"), unique=True)
    days = np.arange("2026-01-01", "2026-04-01", dtype="datetime64[D]")
    quotes = np.array([30, 10, 20])
    px = np.round(np.random.default_rng(1).uniform(1, 500, (len(days), 3)), 2)
    px[:40, 1] = np.nan
    w = np.full_like(px, np.nan)
    w[5, 2] = 0.25
    lake.write_matrix("eq.daily", days, quotes, {"px": px, "w": w})
    whole = lake.read_matrix("eq.daily", days, keys=quotes)
    assert whole.keys == (30, 10, 20) and whole.times.dtype == days.dtype and whole.fields == ("px", "w")
    assert whole.shape == (len(days), 3) and whole.nbytes == 2 * 8 * len(days) * 3
    np.testing.assert_array_equal(whole["px"], px)
    np.testing.assert_array_equal(whole["w"], w)
    lake.write_matrix("eq.daily", days[:1], [30], {"px": [[7.25]], "w": [[np.nan]]})
    assert lake.read_matrix("eq.daily", days[:1], keys=[30], fields=["px"])["px"].tolist() == [[7.25]]
    px[0, 0] = 7.25

    order = np.argsort(quotes)
    for sizes in (
        {"batch_rows": 7},
        {"batch_rows": 7, "overlap": 5, "prefetch": 0},
        {"batch_rows": 3, "overlap": 20, "prefetch": 3},
        {"batch_size": "500B", "overlap": 2},
    ):
        batches = list(lake.iter_matrix("eq.daily", days, fields=["px"], **sizes))
        start = 0
        for batch in batches:  # they stay valid
            assert batch.keys == (10, 20, 30) and batch.overlap == min(start, sizes.get("overlap", 0))
            rows = slice(start - batch.overlap, start - batch.overlap + len(batch.times))
            np.testing.assert_array_equal(batch.times, days[rows])
            np.testing.assert_array_equal(batch["px"], px[rows][:, order])
            start = rows.stop
        assert start == len(days) and len(batches) > 4
        assert "batch_size" not in sizes or max(batch.nbytes for batch in batches) <= 500

    # Nothing is copied on the way out, nobody can change what others see, and what is kept outlives the scan.
    scan = lake.iter_matrix("eq.daily", days, fields=["px"], batch_rows=30)
    batch = next(scan)
    kept, row = batch["px"], batch["px"][3:5]
    assert np.shares_memory(kept, batch["px"]) and np.shares_memory(kept, row)
    assert kept.flags.c_contiguous and not kept.flags.writeable and not batch.times.flags.writeable
    next(scan)
    scan.close()
    del scan, batch
    np.testing.assert_array_equal(kept, px[:30][:, order])

    lives = {10: (None, date(2026, 1, 5)), 30: ("2026-02-01", None)}
    (batch,) = lake.iter_matrix("eq.daily", days, lives=lives, fields=["px"])
    assert batch.keys == (10, 30)
    inside = np.stack([days < np.datetime64("2026-01-05"), days >= np.datetime64("2026-02-01")], axis=1)
    np.testing.assert_array_equal(batch["px"], np.where(inside, px[:, [1, 0]], np.nan))
    for odd in (
        {"batch_size": "1GB", "batch_rows": 1},
        {"batch_rows": 0},
        {"batch_size": 30},
        {"overlap": -1},
        {"fields": ["quote"]},
    ):
        with pytest.raises(ticklake.InvalidRequest):  # at once, and not with the first batch
            lake.iter_matrix("eq.daily", days, **odd)
    with pytest.raises(ticklake.InvalidRequest, match="exactly"):
        lake.write_matrix("eq.daily", days[:1], [30], {"px": [[0.125]], "w": [[1.0]]})
    with pytest.raises(ticklake.InvalidRequest, match="shape"):
        lake.write_matrix("eq.daily", days[:2], [30], {"px": [[1.0]], "w": [[1.0]]})


def test_live_rows_bars_and_subscriptions(lake, table):
    lake.write(table, trades(0, 600))
    price = ticklake.col("price")
    bars = ticklake.Bars.ohlcv("1m").with_columns(count=price.count(), vwap=price.weighted_mean("size"))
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

        now = lake.aggregate(table, bars)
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


WEIGHTS = pa.schema(
    [("index_id", pa.int64()), ("security_id", pa.int64()), ("date", pa.date32()), ("weight", pa.float64())]
)


def weights(index: int, days: list[date], weight: float) -> dict:
    return {
        "index_id": [index] * len(days),
        "security_id": [7] * len(days),
        "date": days,
        "weight": [float(weight)] * len(days),
    }


@pytest.mark.parametrize(
    ("given", "kept"),
    [
        (None, [ticklake.day("date")]),
        ([], []),
        ("index_id", ["index_id"]),
        (["index_id"], ["index_id"]),
        (ticklake.year("date"), [ticklake.year("date")]),
        (("index_id", ticklake.month("date")), ["index_id", ticklake.month("date")]),
        ([ticklake.month("date"), ticklake.bucket("index_id", 64)],) * 2,
        ([ticklake.truncate("security_id", 100)],) * 2,
    ],
)
def test_partitions_by_any_columns(lake, given, kept):
    make = {"cluster_by": "index_id", "time": "date"}
    lake.create_table("index.weights", WEIGHTS, key="security_id", partition_by=given, **make)
    found = lake.describe("index.weights")
    assert found.partition_by == tuple(kept) and found.auto is None
    assert (found.key, found.cluster_by, found.time) == (("security_id",), ("index_id",), "date")
    assert found.claim_idle == timedelta(hours=8) and found.schema.names == WEIGHTS.names and not found.unique
    # What it says makes the same table again.
    lake.create_table("index.again", WEIGHTS, key=found.key, partition_by=found.partition_by, **make)
    assert lake.describe("index.again").partition_by == found.partition_by
    for index in range(5):
        lake.write("index.weights", weights(index, [date(2026, 1, 5), date(2026, 2, 5)], index))
    assert lake.read("index.weights", where={"index_id": 3}).column("weight").to_pylist() == [3, 3]
    assert lake.read("index.weights").num_rows == 10


def test_one_index_is_replaced_alone_if_it_has_partitions_of_its_own(lake):
    days = [date(2026, 1, 5), date(2026, 2, 5)]
    for name, by, left in (
        ("by.index", "index_id", {1: [9.0], 2: [2.0, 2.0]}),
        ("by.both", ["index_id", ticklake.month("date")], {1: [1.0, 9.0], 2: [2.0, 2.0]}),
        ("by.month", ticklake.month("date"), {1: [1.0, 9.0], 2: [2.0]}),  # the month goes, for all of them
    ):
        lake.create_table(name, WEIGHTS, key="security_id", cluster_by="index_id", time="date", partition_by=by)
        for index in (1, 2):
            lake.write(name, weights(index, days, index))
        lake.write(name, weights(1, days[:1], 9), replace=True)
        found = {i: sorted(lake.read(name, where={"index_id": i}).column("weight").to_pylist()) for i in (1, 2)}
        assert found == left, name


def test_partitions_that_are_chosen(lake):
    chosen = ticklake.auto(bytes="1GB", keys=500)
    lake.create_table("index.auto", WEIGHTS, key="security_id", time="date", partition_by=chosen)
    found = lake.describe("index.auto")
    assert found.auto == ticklake.auto(bytes=10**9, keys=500) and found.partition_by == (ticklake.day("date"),)
    assert ticklake.auto(bytes="1.5 GiB").bytes == 3 << 29
    assert repr(ticklake.auto(keys=5)) == "auto(keys=5)" and repr(ticklake.bucket("a", 4)) == "bucket('a', 4)"


@pytest.mark.parametrize(
    ("wrong", "says"),
    [
        (lambda: ticklake.auto(), "needs a size"),
        (lambda: ticklake.auto(bytes="1 potato"), "no size"),
        (lambda: ticklake.auto(keys=0), "positive"),
        (lambda: ticklake.bucket("index_id", 0), "positive"),
        (lambda: ticklake.truncate("index_id", "4"), "positive"),
        (lambda: ticklake.month(3), "name of a column"),
        (lambda: [("date", "month")], "names of columns"),
        (lambda: 5, "names of columns"),
        (lambda: ["index_id", ticklake.auto(keys=5)], "next to it"),
        (lambda: "nothing", "no column"),
        (lambda: ticklake.month("index_id"), "month"),
    ],
)
def test_wrong_partitions_are_refused(lake, wrong, says):
    with pytest.raises(ticklake.InvalidRequest, match=says):
        lake.create_table("index.weights", WEIGHTS, key="security_id", time="date", partition_by=wrong())


def test_a_table_does_what_the_lake_does_with_its_name(lake):
    table = lake.create_table("market.trades", TRADES, key="option_id", cluster_by="underlying", time="time")
    assert table.name == "market.trades" and table.schema == lake.schema("market.trades")
    assert table.describe() == lake.describe("market.trades")
    table.write(trades(0, 100))
    before = datetime.now()
    lake.serve("a")  # nobody keeps what it returns
    gc.collect()
    same = lake.table("market.trades")
    with same.producer("feed") as feed:
        feed.write(pa.concat_tables([pa.table(trades(first, 50)) for first in (100, 150)]))
    assert sizes(same.read(where={"option_id": 7})) == sizes(lake.read("market.trades", where={"option_id": 7}))
    assert sizes(same.read()) == list(range(200))
    assert same.last(where={"option_id": [1, 2]}).num_rows == 2
    assert sizes(same.at(before).read()) == list(range(100))
    names = {name for name in vars(ticklake.Table) if not name.startswith("_")}
    for name in names & set(vars(ticklake.Lake)) - {"schema"}:
        of_lake = list(inspect.signature(getattr(ticklake.Lake, name)).parameters.values())
        of_table = list(inspect.signature(getattr(ticklake.Table, name)).parameters.values())
        assert of_table == [of_lake[0], *of_lake[2:]], name
    with pytest.raises(ticklake.NotFound):
        lake.table("market.none")
    for node in list(lake._nodes):
        node.stop()
    assert not lake._nodes
    same.drop(delete_files=True)
    assert lake.tables() == []
