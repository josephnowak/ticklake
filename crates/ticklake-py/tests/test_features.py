"""What is built on tables: finance, books, mirrors, SQL, divided reads and staged loads."""

import json
import time
import urllib.request
from concurrent.futures import ProcessPoolExecutor
from datetime import UTC, date, datetime, timedelta
from datetime import time as clock
from multiprocessing import get_context

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pytest
import ticklake
from ticklake import finance

START = datetime(2026, 1, 5, 14, 30)
TICKS = pa.schema([("symbol", pa.string()), ("time", pa.timestamp("us")), ("price", pa.float64())])


def ticks(first: int, count: int) -> pa.Table:
    numbers = range(first, first + count)
    return pa.table(
        {
            "symbol": ["ABC"[n % 3] for n in numbers],
            "time": [START + timedelta(seconds=n) for n in numbers],
            "price": [float(n) for n in numbers],
        },
        schema=TICKS,
    )


@pytest.fixture
def lake(tmp_path):
    return ticklake.connect(f"file://{tmp_path}/lake")


@pytest.fixture
def table(lake):
    lake.create_table("market.ticks", TICKS, key="symbol", time="time")
    return "market.ticks"


def prices(rows) -> list[float]:
    return sorted(rows.column("price").to_pylist())


def test_joins():
    trades = pa.table({"symbol": ["A", "B", "A"], "time": [START, START, START + timedelta(seconds=5)]})
    quotes = {
        "symbol": ["A", "A", "B"],
        "time": [START - timedelta(seconds=1), START + timedelta(seconds=4), START + timedelta(seconds=1)],
        "bid": [1.0, 2.0, 3.0],
    }
    assert finance.asof_join(trades, quotes, by="symbol").column("bid").to_pylist() == [1.0, None, 2.0]
    ahead = finance.asof_join(trades, quotes, by="symbol", direction="forward", tolerance=timedelta(seconds=3))
    assert ahead.column("bid").to_pylist() == [None, 3.0, None]
    around = (timedelta(seconds=-2), timedelta(seconds=4))
    found = finance.window_join(
        trades, quotes, around, {"n": ticklake.col("bid").count(), "top": ticklake.col("bid").max()}, by="symbol"
    )
    assert found.column("n").to_pylist() == [2.0, 1.0, 2.0] and found.column("top").to_pylist() == [2.0, 3.0, 2.0]
    with pytest.raises(ticklake.InvalidRequest, match="direction"):
        finance.asof_join(trades, quotes, by="symbol", direction="sideways")


def test_sessions_and_functions():
    sessions = finance.SessionCalendar.from_rules(
        "2025-12-31", "2026-01-31", zone="America/New_York", open=clock(9, 30), close=clock(16), holidays=["2026-01-01"]
    )
    assert sessions.shift("2025-12-31", 1) == date(2026, 1, 2) and len(sessions.dates) == 22
    first = sessions.sessions().slice(0, 1).to_pylist()[0]
    assert first == {
        "session": date(2025, 12, 31),
        "open": datetime(2025, 12, 31, 14, 30),
        "close": datetime(2025, 12, 31, 21),
    }
    same = finance.SessionCalendar([(row["session"], row["open"], row["close"]) for row in [first]])
    assert same.dates.tolist() == [date(2025, 12, 31)]
    rows = ticks(-60, 7200)
    assert sessions.only(rows).num_rows == 7140
    assert pc.sum(pc.is_null(sessions.label(rows).column("session"))).as_py() == 60
    ticklake.aggregate("steps")(lambda times, price: np.abs(np.diff(price)).sum())
    bars = sessions.bars(rows, {"steps": ticklake.col("price").apply("steps")}, by="symbol", every="1h")
    assert bars.num_rows == 6 and bars.column("steps").to_pylist()[0] == 3 * 1199
    ticklake.aggregate("bad")(lambda times, price: 1 / 0)
    with pytest.raises(ticklake.InvalidRequest, match="division"):
        sessions.bars(rows, {"x": ticklake.col("price").apply("bad")}, by="symbol")


def test_adjusted_prices():
    days = [date(2026, 1, day) for day in (5, 6, 7)]
    closes = pa.table({"symbol": ["A"] * 3, "date": days, "close": [100.0, 100.0, 50.0], "volume": [10, 10, 20]})
    splits = finance.split_factors({"symbol": ["A"], "ex": [days[2]], "ratio": [2.0]}, by="symbol")
    paid = finance.dividend_factors({"symbol": ["A"], "ex": [days[1]], "amount": [10.0]}, closes, by="symbol")
    how = {"by": "symbol", "prices": "close", "volumes": "volume", "on": "date"}
    found = finance.adjust(closes, pa.concat_tables([splits, paid]), **how)
    np.testing.assert_allclose(found.column("close").to_numpy(), [45, 50, 50])
    assert found.column("volume").to_pylist() == [20, 20, 20]
    then = finance.adjust(closes, splits, as_of="2026-01-06", **how)
    assert then.column("close").to_pylist() == [100, 100, 50]


def test_what_was_known(lake):
    schema = pa.schema([*TICKS, ("known", pa.timestamp("us"))])
    lake.create_table("ref.eps", schema, key="symbol", time="time", known_at="known")
    known = [START + timedelta(days=day) for day in (1, 2, 3)]
    rows = {"symbol": ["A"] * 3, "time": [START, START + timedelta(hours=1), START], "price": [1.0, 2.0, 1.5]}
    lake.write("ref.eps", {**rows, "known": known})
    assert prices(lake.read_known("ref.eps", known[1])) == [1, 2]
    assert prices(lake.read_known("ref.eps", known[2], columns=["price"])) == [1.5, 2]
    assert prices(lake.read_known("ref.eps", known[2], revisions="all")) == [1, 1.5, 2]
    assert prices(lake.last("ref.eps")) == [2]


def test_pinned_tables_and_past_ones(lake, table):
    lake.write(table, ticks(0, 100))
    pinned = lake.pin(table)
    time.sleep(0.05)
    before = datetime.now(UTC)
    time.sleep(0.05)
    lake.write(table, ticks(100, 100))
    assert prices(pinned.read()) == list(range(100))
    assert prices(lake.pin(table, as_of=before).read(where={"symbol": "A"})) == list(range(0, 100, 3))
    assert pinned.read_matrix([START], keys=["A"], fields=["price"], by_day=False)["price"].tolist() == [[0.0]]
    with pytest.raises(ticklake.NotFound):
        lake.pin(table, as_of="2020-01-01")


def _read_part(job: tuple[str, bytes]) -> list[float]:
    url, chunk = job
    return prices(ticklake.connect(url).read_chunk(chunk))


def _load_part(job: tuple[str, str, int]) -> list[str]:
    url, table, first = job
    return ticklake.connect(url).stage(table, ticks(first, 1000))


def test_many_processes_load_and_read(lake, table):
    with ProcessPoolExecutor(2, mp_context=get_context("spawn")) as pool:
        parts = list(pool.map(_load_part, [(lake.url, table, first) for first in range(0, 4000, 1000)]))
        files = [file for part in parts for file in part]
        assert lake.read(table).num_rows == 0
        for _ in range(2):
            lake.publish(table, files, id="load")
        assert prices(lake.read(table)) == list(range(4000))
        chunks = lake.pin(table).split(rows=1000)
        assert len(chunks) == 4
        found = [price for part in pool.map(_read_part, [(lake.url, chunk) for chunk in chunks]) for price in part]
    assert sorted(found) == list(range(4000))


def _load_keys(job: tuple[str, str, int]) -> list[str]:
    url, table, worker = job
    rows = ticks(0, 3000).set_column(0, "symbol", pa.array([f"{worker}-{n % 5}" for n in range(3000)]))
    return ticklake.connect(url).stage(table, rows)


def test_many_processes_write_the_same_day_at_once(lake, table):
    """As a cluster does. Each has new keys, so all of them change the list of series at the same time."""
    with ProcessPoolExecutor(4, mp_context=get_context("spawn")) as pool:
        parts = list(pool.map(_load_keys, [(lake.url, table, worker) for worker in range(12)]))
    lake.publish(table, [file for part in parts for file in part], id="load")
    assert lake.read(table).num_rows == 12 * 3000
    # A key is found by itself, so each of them is in the list.
    for worker in range(12):
        assert lake.read(table, where={"symbol": f"{worker}-3"}).num_rows == 600


@pytest.mark.parametrize("cached", [False, True])
def test_polars_pushes_conditions_down(lake, table, cached):
    pl = pytest.importorskip("polars")
    lake.write(table, ticks(0, 600))
    if cached:  # then Ticklake reads the files, and not Polars
        lake = ticklake.connect(lake.url, cache_bytes=1 << 20)
    asked, core = [], lake._core

    class Spy:
        def __getattr__(self, name):
            return getattr(core, name)

        def plan(self, name, selection, columns):
            asked.append(json.loads(selection))
            return core.plan(name, selection, columns)

    lake._core = Spy()
    end = START + timedelta(seconds=30)
    symbol, when = pl.col("symbol"), pl.col("time")
    for filters, where, start, until in [
        ([symbol == "A", when < end], {"symbol": ["A"]}, None, 30),
        ([symbol.is_in(["A", "B"]), when.is_between(START, end)], {"symbol": ["A", "B"]}, 0, 31),
        ([pl.lit(end) >= when, when > START], {}, 1, 31),
        ([(symbol == "A") | (pl.col("price") == 1)], {}, None, None),
    ]:
        frame = lake.scan(table).filter(*filters).select("price")
        assert not asked, "nothing happens before it is collected"
        plain = pl.from_arrow(ticks(0, 600)).filter(*filters).select("price")
        assert sorted(frame.collect()["price"]) == sorted(plain["price"])
        how = asked.pop()
        assert {name: sorted(values) for name, values in how["values"].items()} == where
        base = int(np.datetime64(START, "us").astype(np.int64))
        # A bound is a second here, or a microsecond after one.
        seconds = [None if bound is None else -(-(bound - base) // 1_000_000) for bound in (how["from"], how["until"])]
        assert seconds == [start, until]
    assert lake.scan(table).head(5).collect().height == 5
    assert lake.scan(table).filter(symbol == "Z").collect().height == 0
    both = lake.scan(table).join(lake.scan(table), on=["symbol", "time"]).select(pl.len())
    assert both.collect(engine="streaming").item() == 600


@pytest.mark.parametrize("unique", [False, True])
def test_polars_and_sql_see_what_a_read_sees(lake, unique):
    """Files that overlap, segments that are not in Iceberg, and rows that only a node has."""
    pl = pytest.importorskip("polars")
    schema = pa.schema(
        [*TICKS, ("exact", pa.decimal128(12, 2)), ("day", pa.date32()), ("note", pa.string()), ("seq", pa.int64())]
    )
    lake.create_table("market.all", schema, key="symbol", time="time", unique=unique)

    def rows(first: int, count: int, by: int) -> pa.Table:
        found = ticks(first, count)
        prices = [price + by for price in found.column("price").to_pylist()]
        exact = pa.array(prices).cast(pa.decimal128(12, 2))
        columns = [found.column("symbol"), found.column("time"), pa.array(prices), exact]
        columns += [pa.array([date(2026, 1, 5)] * count), pa.array([None] * count, pa.string())]
        return pa.table([*columns, pa.array([int(price) for price in prices])], schema)

    for part in range(4):
        lake.write("market.all", rows(part * 100, 200, part * 1000))
    with lake.serve("a", flush_every=0.2), lake.producer("market.all", "feed") as feed:
        feed.write(rows(350, 100, 10_000))
        feed.flush()
        feed.write(rows(420, 100, 20_000))
        order = ["time", "price"]
        whole = pl.from_arrow(lake.read("market.all")).sort(order)
        assert whole.height == (520 if unique else 1000)
        assert lake.scan("market.all").collect().sort(order).equals(whole)
        assert pl.from_arrow(lake.sql("SELECT * FROM market.all")).sort(order).equals(whole)
        some = pl.col("symbol") == "B", pl.col("price") > 10_000
        found = lake.scan("market.all").filter(*some).select("time", "exact").collect().sort("time", "exact")
        assert found.equals(whole.filter(*some).select("time", "exact").sort("time", "exact"))
        count = "SELECT count(*), sum(price) FROM market.all WHERE symbol = 'B' AND price > 10000"
        assert list(lake.sql(count).to_pylist()[0].values()) == [found.height, whole.filter(*some)["price"].sum()]
        played = pa.Table.from_batches(lake.replay("market.all", batch_rows=70))
        assert sorted(played.column("price").to_pylist()) == sorted(whole["price"])
        assert played.column("time").to_pylist() == sorted(whole["time"])
        # A table of bars has the live rows of its source, too.
        # Several rows have the same time, and only `order` says which of them opens a bar.
        bars = ticklake.Bars.ohlcv("1m", volume="price", order="seq").with_columns(count=ticklake.count())
        lake.create_bars("market.all", "market.bars", bars)
        feed.write(rows(520, 60, 0))
        minutes = pl.from_arrow(lake.read("market.bars")).sort("symbol", "time")
        assert lake.scan("market.bars").collect().sort("symbol", "time").equals(minutes)
        assert pl.from_arrow(lake.sql("SELECT * FROM market.bars ORDER BY symbol, time")).equals(minutes)
        assert minutes["count"].sum() == (580 if unique else 1060)


def test_sql(lake, table):
    lake.write(table, ticks(0, 300))
    found = lake.sql("SELECT symbol, max(price) AS top FROM market.ticks GROUP BY symbol ORDER BY symbol")
    assert found.to_pydict() == {"symbol": ["A", "B", "C"], "top": [297.0, 298.0, 299.0]}
    assert lake.sql("SELECT price FROM market.ticks WHERE symbol = 'Z'").num_rows == 0
    reader = lake.sql_reader("SELECT price FROM market.ticks ORDER BY price DESC", memory_bytes=64 << 20)
    assert reader.read_all().column("price").to_pylist() == list(range(299, -1, -1))
    with pytest.raises(ticklake.InvalidRequest):
        lake.sql("DROP TABLE market.ticks")
    with lake.serve_sql(bind="127.0.0.1:0", token="secret") as server:
        assert server.address.startswith("127.0.0.1:")


def test_a_producer_can_be_ahead(lake, table):
    with lake.serve("a"), lake.producer(table, "feed", ahead=50) as feed:
        for at in range(300):
            feed.write(ticks(at, 1))
        feed.receive()
        assert prices(lake.read(table)) == list(range(300)), "a node has all rows, each once"
    assert prices(lake.read(table)) == list(range(300))


def test_bars_of_expressions(lake):
    """One definition for bars that are computed now, kept and followed, next to Polars."""
    import polars as pl
    from polars.testing import assert_frame_equal

    table, count = "market.sized", 3000
    rows = ticks(0, count).append_column("seq", pa.array(range(count), pa.int64()))
    rows = rows.append_column(
        "ask", pa.array([None if n % 7 == 0 else n + n % 5 / 4 for n in range(count)], pa.float64())
    )
    lake.create_table(table, rows.schema, key="symbol", time="time")
    lake.write(table, rows)
    price, ask, seq = ticklake.col("price"), ticklake.col("ask"), ticklake.col("seq")

    @ticklake.aggregate("widest")
    def widest(times, price, seq):
        return (price - seq).max()

    bars = ticklake.Bars(
        "5m",
        order="seq",
        turnover=(price * seq).sum(),
        mid=((price + ask) / 2).last(),
        spread=(ask - price).mean(),
        asks=ask.count(),
        mean=(2 - -price).mean(),
        std=price.std(),
        span=(price.max() - price.min()) / 2,
        half=1 - ticklake.count() / 2,
        rows=ticklake.count(),
        vwap=price.weighted_mean("seq"),
    )
    p, q = pl.col("price"), pl.col("seq").cast(pl.Float64)
    frame = pl.from_arrow(rows).sort("time", "seq")
    wanted = (
        frame.group_by("symbol", pl.col("time").dt.truncate("5m"))
        .agg(
            turnover=(p * q).sum(),
            mid=((p + pl.col("ask")) / 2).drop_nulls().last(),
            spread=(pl.col("ask") - p).mean(),
            asks=pl.col("ask").count().cast(pl.Int64),
            mean=(2 + p).mean(),
            std=p.std(),
            span=(p.max() - p.min()) / 2,
            half=1 - pl.len() / 2,
            rows=pl.len().cast(pl.Int64),
            vwap=(p * q).sum() / q.sum(),
        )
        .sort("symbol", "time")
    )
    check = lambda found: assert_frame_equal(pl.from_arrow(found).sort("symbol", "time").select(wanted.columns), wanted)
    check(lake.aggregate(table, bars))
    lake.create_bars(table, "market.wide", bars)
    check(lake.read("market.wide"))
    with pytest.warns(UserWarning, match="widest"):
        lake.create_bars(table, "market.own", ticklake.Bars("5m", own=price.apply("widest", seq)))
    assert lake.read("market.own").num_rows == wanted.height

    assert repr(bars.with_columns(half=price.max())) == repr(bars).replace(
        "half=(1.0 - (count() / 2.0))", "half=col('price').max()"
    )
    assert list(ticklake.Bars.ohlcv("1m").fields) == ["open", "high", "low", "close", "volume"]
    nothing = {"x": price, "y": 3, "z": ("last", "price")}
    for name, odd in nothing.items():
        with pytest.raises(ticklake.InvalidRequest, match=name):
            ticklake.Bars("1m", **{name: odd})
    with pytest.raises(ticklake.InvalidRequest, match="both"):
        price.max() - price
    with pytest.raises(TypeError):
        price + "seq"
    for odd in ("", "5", "m", "1 h", "5m3", "1y", "1.5h"):
        with pytest.raises(ticklake.InvalidRequest, match="duration"):
            ticklake.Bars(odd, n=ticklake.count())
    for text, same in (
        ("1h30m", timedelta(minutes=90)),
        ("1500ms", timedelta(milliseconds=1500)),
        ("1d", 86_400_000_000),
    ):
        n = [lake.aggregate(table, ticklake.Bars(every, n=ticklake.count())) for every in (text, same)]
        assert n[0].equals(n[1]) and n[0].num_rows > 0
    for odd in (
        ticklake.Bars("1m", price=ticklake.col("nothing").sum()),
        ticklake.Bars("1m", symbol=ticklake.count()),
        ticklake.Bars("1ns", n=ticklake.count()),
        ticklake.Bars("1m"),
    ):
        with pytest.raises(ticklake.TicklakeError):
            lake.aggregate(table, odd)


def test_mirror_replay_and_live_bars(lake, table):
    lake.write(table, ticks(0, 300))
    with (
        lake.serve("a"),
        lake.mirror(table, start=START, rows=20) as mirror,
        lake.follow_bars(
            table, ticklake.Bars.ohlcv("1m", volume="price").with_columns(count=ticklake.count()), start=START
        ) as bars,
        lake.producer(table, "feed") as feed,
    ):
        feed.write(ticks(300, 60))
        deadline, states = time.monotonic() + 30, {}
        while time.monotonic() < deadline and (mirror.received < 360 or sum(row[1] for row in states.values()) < 360):
            if (rows := bars.next(0.2)) is not None:
                for row in rows.to_pylist():
                    states[row["symbol"], row["time"]] = (row["close"], row["count"])
        assert prices(mirror.last()) == [357, 358, 359] == prices(lake.last(table))
        assert prices(lake.recent(table, last=True)) == [357, 358, 359]
        assert prices(lake.recent(table, where={"symbol": "A"})) == list(range(300, 360, 3)), "history is not in memory"
        assert prices(mirror.rows(["A"])) == list(range(300, 360, 3))
        assert states["A", START + timedelta(minutes=5)] == (357.0, 20)
        played = [price for rows in lake.replay(table, batch_rows=50) for price in rows.column("price").to_pylist()]
        assert played == list(range(360)), "in order"


def test_a_book(lake):
    lake.create_book("market.book", {"symbol": str}, level=3)
    at = [START + timedelta(seconds=n) for n in range(4)]
    changes = {
        "symbol": ["A"] * 4,
        "time": at,
        "seq": [1, 2, 3, 4],
        "action": ["add", "add", "add", "execute"],
        "side": ["B", "B", "A", None],
        "price": [10.0, 10.0, 11.0, None],
        "size": [5.0, 6.0, 7.0, 5.0],
        "order_id": [1, 2, 3, 1],
    }
    lake.write("market.book_deltas", changes)
    before = lake.book("market.book", [at[0], at[2], at[3]], where={"symbol": "A"})
    assert [book.bids.tolist() for book in before] == [[[10, 5, 1]], [[10, 11, 2]], [[10, 6, 1]]]
    assert before[2].asks.tolist() == [[11, 7, 1]] and before[2].seq == 4 and before[2].unknown == 0
    assert lake.advance_book("market.book") and not lake.advance_book("market.book")
    after = lake.book("market.book", datetime.now(), where={"symbol": "A"})
    assert after.bids.tolist() == [[10, 6, 1]]
    assert after.complete
    with pytest.raises(ticklake.NotFound):
        lake.book("market.book", datetime.now(), where={"symbol": "B"})
    late = {name: values[:1] for name, values in changes.items()}
    late |= {"time": [at[3] + timedelta(seconds=1)], "seq": [5], "price": [9.0], "order_id": [4]}
    lake.write("market.book_deltas", late)
    assert lake.book("market.book", datetime.now(), where={"symbol": "A"}).bids.tolist() == [[10, 6, 1]]
    lake.rebuild_book("market.book", START)
    assert lake.book("market.book", datetime.now(), where={"symbol": "A"}).bids.tolist() == [[10, 6, 1], [9, 5, 1]]


def test_the_gateway(lake, table):
    with lake.serve("a"), lake.serve_gateway("http", bind="127.0.0.1:0", namespace="market") as gateway:
        base = f"http://{gateway.address}"
        body = b"ticks,symbol=A price=1.5 1767623400000000000\n"
        with urllib.request.urlopen(f"{base}/api/v2/write", body) as answer:
            assert answer.status == 204
        assert lake.read(table).to_pylist() == [{"symbol": "A", "time": START, "price": 1.5}]
        with urllib.request.urlopen(f"{base}/metrics") as answer:
            assert b'ticklake_node_up{node="a"} 1' in answer.read()
        assert 'table="market.ticks"' in lake.metrics()


def test_a_cache_on_disk(lake, table, tmp_path):
    lake.write(table, ticks(0, 1000))
    cached = ticklake.connect(lake.url, cache_bytes=1 << 20, cache_dir=str(tmp_path / "cache"))
    for _ in range(2):
        assert prices(cached.read(table)) == list(range(1000))
    assert any(file.is_file() for file in (tmp_path / "cache").rglob("*"))


def test_a_table_forgets_its_oldest_days(lake):
    lake.create_table("market.ticks", TICKS, key="symbol", time="time", keep_bytes="1GB")
    assert lake.describe("market.ticks").keep_bytes == 10**9
    days = [START + timedelta(days=day) for day in range(4)]
    for day in days:
        lake.write("market.ticks", {"symbol": ["A"], "time": [day], "price": [1.0]})

    def kept():
        return sorted(lake.read("market.ticks").column("time").to_pylist())

    with lake.serve("node"):
        lake.maintain("market.ticks")
        assert kept() == days
        # Less than any file has: only the newest day stays.
        lake.set_retention("market.ticks", keep_bytes=1)
        lake.maintain("market.ticks")
        assert kept() == days[-1:]
        lake.set_retention("market.ticks", keep_days=100_000, keep_bytes=None, keep_commits_bytes="2GB")
        lake.maintain("market.ticks")
        assert kept() == days[-1:]
    found = lake.describe("market.ticks")
    assert (found.keep_days, found.keep_bytes, found.keep_commits_bytes) == (100_000, None, 2 * 10**9)
    # What is not given stays.
    lake.set_retention("market.ticks", keep_commits_days=2)
    found = lake.describe("market.ticks")
    assert (found.keep_days, found.keep_commits_days, found.keep_commits_bytes) == (100_000, 2, 2 * 10**9)
    with pytest.raises(ticklake.InvalidRequest):
        lake.create_table("market.whole", TICKS, key="symbol", time="time", partition_by=[], keep_bytes="1GB")


def test_a_table_is_deleted_with_its_files(tmp_path):
    lake = ticklake.connect(f"file://{tmp_path}/lake")

    def files():
        return [path for path in (tmp_path / "lake" / "market").rglob("*") if path.is_file()]

    def create():
        lake.create_table("market.ticks", TICKS, key="symbol", time="time")

    # Without a node.
    create()
    lake.write("market.ticks", ticks(0, 10))
    lake.drop_table("market.ticks")
    assert files()
    with pytest.raises(ticklake.AlreadyExists, match="that was dropped"):
        create()
    lake.drop_table("market.ticks", delete_files=True)
    assert not files()
    with pytest.raises(ticklake.NotFound):
        lake.drop_table("market.ticks", delete_files=True)

    # With one that has rows of it, on the store and only in its memory and its log.
    create()
    log = str(tmp_path / "log")
    with lake.serve("node", log=log):
        with lake.producer("market.ticks", "feed") as feed:
            feed.write(ticks(0, 10))
            feed.flush()
            feed.write(ticks(10, 10))
            lake.create_bars("market.ticks", "market.bars", ticklake.Bars("1m", last=ticklake.col("price").last()))
            with pytest.raises(ticklake.InvalidRequest, match="drop market.bars first"):
                lake.drop_table("market.ticks", delete_files=True)
            lake.drop_table("market.bars", delete_files=True)
            feed.write(ticks(20, 10))
            feed.flush()
            assert prices(lake.read("market.ticks")) == [float(n) for n in range(30)]
            feed.write(ticks(30, 10))
        lake.drop_table("market.ticks", delete_files=True)
        assert not files()
        # The same name, in the same life of the node.
        create()
        assert lake.read("market.ticks").num_rows == 0
        with lake.producer("market.ticks", "feed") as feed:
            feed.write(ticks(100, 5))
            feed.flush()
        lake.promote("market.ticks")
        assert prices(lake.read("market.ticks")) == [float(n) for n in range(100, 105)]
        assert lake.read("market.ticks", where={"symbol": "A"}).num_rows > 0
    with lake.serve("node", log=log):
        assert prices(lake.read("market.ticks")) == [float(n) for n in range(100, 105)]


def test_unique_rows_are_read_once(lake):
    """Also if all copies came in one batch, and nothing else has rows of that time."""
    lake.create_table("market.last", TICKS, key="symbol", time="time", unique=True)

    def found():
        frame = lake.scan("market.last").collect()
        rows = [frame.to_arrow(), lake.sql("SELECT * FROM market.last"), lake.read("market.last")]
        rows += [pa.Table.from_batches(lake.replay("market.last")), lake.recent("market.last")]
        return [prices(each) for each in rows]

    with lake.serve("node"), lake.producer("market.last", "feed") as feed:
        feed.write({"symbol": ["A", "B", "A"], "time": [START] * 3, "price": [1.0, 2.0, 3.0]})
        assert found() == [[2.0, 3.0]] * 5
        feed.write({"symbol": ["A"], "time": [START], "price": [4.0]})
        assert found() == [[2.0, 4.0]] * 5
        feed.flush()
        feed.write({"symbol": ["B"], "time": [START], "price": [5.0]})
        assert found() == [[4.0, 5.0]] * 5
        assert lake.read_matrix("market.last", [START], keys=["A", "B"], by_day=False)["price"].tolist() == [[4.0, 5.0]]
