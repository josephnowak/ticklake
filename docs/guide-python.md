# Ticklake in Python

[Documentation](README.md) / Python guide

**New to Ticklake?** [Run the in-memory quickstart](quickstart.md) for a complete example without a cluster.
Use this guide to build a lake step by step, from the first connection through live feeds and multi-machine deployment.

Run the Python blocks in order in the same interpreter. Later examples reuse the tables, nodes and sample
data from earlier sections. The [guide test](../crates/ticklake-py/tests/test_guide.py) executes the blocks
marked `python`. Examples marked `python no-run` need extra setup or external data.

| Topic | Sections |
| --- | --- |
| Setup | [The parts](#1-the-parts) &middot; [Install](#2-install) &middot; [Connect, and start a cluster](#3-connect-and-start-a-cluster) &middot; [Tables](#4-tables) |
| Ingest | [Bulk writes](#5-bulk-writes) &middot; [Live writes](#6-live-writes) |
| Read and subscribe | [Reads](#7-reads) &middot; [Follow live rows](#8-follow-live-rows) |
| Research | [Matrices and rolling windows](#9-matrices) &middot; [Bars](#10-bars) &middot; [Order books](#11-order-books) &middot; [Joins, sessions, splits and dividends](#12-joins-sessions-splits-and-dividends) |
| Deploy | [Other programs: SQL, HTTP, metrics](#13-other-programs-sql-http-metrics) &middot; [Run it on several machines](#14-run-it-on-several-machines) |
| Look up a call | [Errors](#15-errors) &middot; [Which call do I need?](#16-which-call-do-i-need) |

## 1. The parts

```mermaid
flowchart TD
    A["Application"] -->|Bulk write| S["Store"]
    A -->|Live write| N["Nodes"]
    N -->|Publish files| S
    N -->|Live updates| F["Subscriber or mirror"]
    S -->|Parquet files| R["Read, scan or SQL"]
    N -->|Unpublished rows| R
```

* A **lake** is a place on a store. Opening it needs no server.
* **History** goes straight to the store and back. It needs no node.
* **Nodes** are only for live rows. Each owns some of the keys. They find each other through the store: there is no broker,
  no database and no catalog service.
* A **query runs where you are**. It reads files from the store and asks nodes only for rows that are not published yet.

## 2. Install

```bash
pip install ticklake
```

There are ready packages for Linux and macOS (x86-64 and ARM) and for Windows (x86-64). Elsewhere, or to change it, build it from the repository, with Rust installed:

```bash
pip install maturin
cd crates/ticklake-py && maturin develop --release
```

It needs Python 3.11 or later, NumPy and PyArrow. Polars is needed only for `scan`.

## 3. Connect, and start a cluster

`connect` opens a lake. The URL says where it is:

| URL | For |
|---|---|
| `s3://bucket/prefix` | the real thing. Credentials come from the usual `AWS_` variables. S3 Express buckets work too |
| `file:///data/lake` | local directory on Linux or macOS |
| `file://C:/data/lake` | local directory on Windows. The drive letter follows `file://` directly |
| `memory://name` | tests. It lives as long as the `Lake` object, and no other process sees it |

For a local path, Ticklake removes the `file://` prefix and passes the rest directly to the filesystem.
Use `"file://" + path.resolve().as_posix()` with a `pathlib.Path` on either platform.

A cluster in this process, all in memory:

```python
from datetime import date, datetime, time, timedelta

import numpy as np
import pyarrow as pa
import ticklake
from ticklake import finance

lake = ticklake.connect("memory://demo")

node_1 = lake.serve("node-1")
node_2 = lake.serve("node-2", memory_bytes=512 << 20)

for node in lake.nodes():
    print(node["name"], node["address"], node["scheduler"], node["memory_bytes"])
```

`serve` returns once the node is in the cluster. A new node gets its share of the keys by itself. One of the nodes is also
the scheduler, which decides who owns what.

| Setting of `serve` | Default | |
|---|---|---|
| `bind`, `advertise` | `127.0.0.1:0` | where it listens, and how others reach it. Port 0 is any free one |
| `memory_bytes` | 1 GB | for rows in memory. Published rows stay there until the room is needed |
| `flush_every` | 30 seconds | how long rows wait before they become files on the store, or until they are 256 MB. Everybody sees them before that. Each time costs requests to the store |
| `promote_every` | 10 minutes | how often those files are added to the Iceberg table, where other engines see them |
| `maintain_every` | 1 hour | how often small files are joined, if there is enough to join, and old data and versions are removed |
| `delete_after` | 1 day | how long a file stays that nothing uses any more. An hour at least. A load that takes longer from its first file to its commit would lose files |
| `log` | yes | keeps rows on the disk of the node until they are on the store, so that a restart loses nothing. It goes to `~/.local/state/ticklake` (`%LOCALAPPDATA%\ticklake` on Windows), or to the directory that you give. `False` turns it off. In a container, give it a volume |
| `encrypt` | yes | TLS with a certificate of its own. Nothing to set up |

## 4. Tables

A table is an Arrow schema, and which columns are its key.

```python
trades = pa.schema(
    [
        ("underlying", pa.string()),
        ("option_id", pa.int64()),
        ("time", pa.timestamp("us")),
        ("price", pa.float64()),
        ("size", pa.float64()),
    ]
)
table = lake.create_table("market.trades", trades, key="option_id", cluster_by="underlying", time="time")

assert lake.tables() == ["market.trades"]
assert table.schema.names == trades.names
```

`lake.table("market.trades")` gives a table that exists. What `Lake` does with the name of a table, a `Table` does without it, so
these two are the same, and this guide uses the first:

```python
assert lake.read("market.trades").num_rows == lake.table("market.trades").read().num_rows == 0
```

* `key` says what a row is about, such as an option with an identifier of its own. It can be several columns, of integers or text:
  `key=["exchange", "symbol"]`. Many rows have the same key, at different times: together they are a series.
* `cluster_by` keeps related keys on one node and side by side in files. Here, all options of an underlying.
* `time` is a date or a timestamp. Without it the table is a plain keyed table. It says when each row happened: `start` and `end`,
  the newest row, matrices, bars, replays, `unique`, `keep_days` and `keep_bytes` go by it. How the files are divided is another question, and
  `partition_by` answers it below.

What else a table can say:

| Setting | |
|---|---|
| `partition_by="underlying"` | how the table is divided: see below. By default a partition is a day |
| `file_bytes`, `file_rows`, `file_keys` | when a file is full |
| `time_first=True` | sort files by time and then key, for reads of all keys at some times |
| `unique=True` | one row for each key and time: a newer one replaces the older. See below for other engines |
| `known_at="column"` | when each row became known, for reads as of then |
| `keep_days=30` | forget older rows: see below |
| `keep_bytes="500GB"` | forget the oldest days while the table is larger: see below |
| `keep_commits_days=7`, `keep_commits_bytes="100GB"` | the same for old versions of the table: see below |
| `units={"price": 64}` | an integer column that counts parts, such as 1/64 |

```python
daily = pa.schema([("quote", pa.int64()), ("date", pa.date32()), ("close", pa.decimal128(18, 2)), ("weight", pa.float64())])
lake.create_table("eq.daily", daily, key="quote", time="date", partition_by=ticklake.month("date"), unique=True)
```

**Unique rows.** Iceberg does not enforce uniqueness, so Ticklake does it when it reads. With `unique=True` a write never looks for the
older row: both are stored, every read with Ticklake gives only the newest, and a compaction removes the older one. Only `subscribe` gives
both, as they come in.

* **Other engines, such as DuckDB or Spark, can see both** when they read the Iceberg table directly. A compaction removes copies only when
  it joins their files, and a partition with few files can wait for long. In those engines, keep one row for each key and time yourself.
* A second row for the same key and time replaces the first. It is no error, as it would be in PostgreSQL.

**Old data.** By default a table keeps all rows, and old versions of itself for 7 days. Limits can be given to `create_table`, and
changed at any time:

```python
lake.set_retention("eq.daily", keep_days=3650, keep_bytes="500GB", keep_commits_bytes="100GB")
assert lake.describe("eq.daily").keep_bytes == 500 * 10**9
lake.set_retention("eq.daily", keep_days=None, keep_bytes=None)  # no limits of rows any more
```

| Limit | |
|---|---|
| `keep_days` | rows that are older go, by their `time` and not by when they were written |
| `keep_bytes` | the oldest days go until the files of the table fit. The newest day always stays. It needs a table that is divided by time |
| `keep_commits_days` | how long old versions can be read. 7 days if you do not say |
| `keep_commits_bytes` | the oldest versions go until the files that only old versions have fit. Those of the last hour always stay |

* What you do not give to `set_retention` stays as it is. `None` takes a limit away.
* A node applies them when it maintains the table, every hour, or now with `lake.maintain(name)`. Without a node nothing is removed.
* Only whole files go: with a partition for each month, a month goes when all of it is old.
* **What you pay for**: rows that go are still in old versions. So a table takes about `keep_bytes` and `keep_commits_bytes` together,
  and what became free in the last day: files are deleted a day after nothing uses them (`delete_after` of `serve`).
* A read that takes longer than its version is kept, and that day, can fail.

**Dropping a table.** `lake.drop_table(name)` forgets a table. Its files stay on the store, and you go on paying for them.
Nodes let go of live rows that are not in the Iceberg table yet: call `lake.promote(name)` first if you want to keep them there.
`lake.drop_table(name, delete_files=True)` deletes everything of it at once, also the live rows that nodes have. **This cannot be
undone.** Then the name can be used again. Stop the producers and loads of the table first. If it fails half way, call it again. It also
deletes the files of a table that was dropped without them. A table that has bars or a book can only be deleted after those.

**Partitions.** `partition_by` takes the name of any column, a function of one, or a list of both. A read opens only the partitions
that it needs. Here every index has its own, one for each month:

```python
weights = pa.schema(
    [("index_id", pa.int64()), ("security_id", pa.int64()), ("date", pa.date32()), ("weight", pa.float64())]
)
lake.create_table(
    "index.weights", weights, key="security_id", cluster_by="index_id", time="date",
    partition_by=["index_id", ticklake.month("date")],
)
```

| `partition_by=` | A partition for each |
|---|---|
| `"index_id"` | index |
| `["index_id", ticklake.month("date")]` | index and month |
| `[ticklake.month("date"), ticklake.bucket("index_id", 64)]` | month and one of 64 groups of indexes |
| `ticklake.truncate("symbol", 2)` | first two letters. For integers, that many consecutive ones |
| `ticklake.auto(bytes="1GB")`, `ticklake.auto(keys=5000)` | about that much. Ticklake chooses, time first, and changes it as the table grows |
| `[]` | the whole table is one |
| nothing | day of `time`, if there is one |

`year`, `month`, `day` and `hour` follow UTC. `auto` stands alone. `describe` tells what a table has:

```python
assert lake.describe("index.weights").partition_by == ("index_id", ticklake.month("date"))
```

## 5. Bulk writes

For multiple machines, see [parallel loads and distributed reads](parallel-workloads.md).

`write` puts rows straight into Iceberg, without any node. **All rows of a call appear at once, in one commit, or none do.**

```python
start = datetime(2026, 1, 5, 14, 30)


def ticks(first: int, count: int) -> dict:
    numbers = np.arange(first, first + count)
    return {
        "underlying": [("SPX", "NDX", "VIX")[n % 3] for n in numbers],
        "option_id": numbers % 30,
        "time": np.datetime64(start, "us") + numbers * np.timedelta64(1, "s"),
        "price": 100 + numbers % 7 / 4,
        "size": np.ones(count),
    }


lake.write("market.trades", ticks(0, 1000))                    # a dictionary of columns
lake.write("market.trades", pa.table(ticks(1000, 1000)))       # Arrow. Polars and pandas frames work too
assert lake.read("market.trades").num_rows == 2000
```

**More than fits in memory.** Give anything that comes in parts: an iterator of tables, a `RecordBatchReader`, a
`pyarrow.dataset`, or a Polars `LazyFrame`. It is still one commit, and it uses about `memory_bytes`:

```python
parts = (ticks(first, 1000) for first in range(2000, 10_000, 1000))
lake.write("market.trades", parts, memory_bytes=1 << 30)
assert lake.read("market.trades").num_rows == 10_000
```

```python no-run
import pyarrow.dataset as ds

lake.write("market.trades", ds.dataset("s3://bucket/old-parquet/", format="parquet"))
```

Rows can come in any order. In the order of time they make the fewest files.

**Replace, and retry.** `replace=True` empties the partitions that the rows fall in, in the same commit. **It empties all of them,
not only the keys that you give**: in a table by month, new weights of one index would remove those of all others in that month.
Divide the table by `"index_id"`, too, and each index can be replaced alone. An `id` makes a load safe to repeat: the second time does nothing.

```python
day = pa.table(ticks(0, 10_000))
lake.write("market.trades", day, replace=True, id="reload-2026-01-05")
lake.write("market.trades", day, replace=True, id="reload-2026-01-05")  # a retry
assert lake.read("market.trades").num_rows == 10_000
```

**Many processes.** Each one stages its part, which nobody sees. One call then publishes them all, in one commit:

```python
files = []
for worker in range(4):  # in reality on many machines
    files += lake.stage("market.trades", ticks(10_000 + worker * 500, 500))
assert lake.read("market.trades").num_rows == 10_000

lake.publish("market.trades", files, id="load-7")
assert lake.read("market.trades").num_rows == 12_000
```

Files that nobody publishes are deleted after a day.

**On a cluster.** The workers write straight to the store, each as fast as its own cores and network allow. No node takes part, and
only the small descriptions of the files go back to whoever publishes. 16 machines of 4 cores wrote 1.6 billion ticks of one day in
12 to 14 s, 16 times what one of them does ([measured](../benchmarks/rust-dask/RESULTS.md)).
Pass a worker pool with a blocking `map` method and give each worker access to its input files.

```python no-run
import pyarrow.dataset
import ticklake

URL, TABLE = "s3://bucket/lake", "market.trades"


def load(path: str) -> list[str]:
    rows = pyarrow.dataset.dataset(path, format="parquet")          # anything that `write` takes
    return ticklake.connect(URL).stage(TABLE, rows, memory_bytes=4 << 30)


def publish_inputs(pool, paths, load_id):
    files = [file for part in pool.map(load, paths) for file in part]
    ticklake.connect(URL).publish(TABLE, files, id=load_id)
```

* **All workers can write the same day at once.** Each makes files of its own in that partition, and nobody waits for anybody.
* **Divide the rows by key or by time if you can.** Then each key is in few files, and is read fast from the start. Any other way works
  too, but then every file has some rows of every key, until a compaction joins them.
* **If a worker fails, let it stage its part again.** Nothing was visible, and what it had written is deleted after a day. Publish only
  the files of the calls that succeeded.
* **In a table with unique rows**, two workers must not get the same row: files of one commit have no order, so nobody could say which
  copy is the newer one.

## 6. Live writes

See the [delivery sequence](how-it-works.md#11-from-memory-to-iceberg) for the difference between receiving, publishing and promoting rows.

A producer sends rows to the nodes that own their keys.

```python
with lake.producer("market.trades", "opra-feed") as feed:
    feed.write(ticks(12_000, 100))
    # A node has the rows now, and everybody can read them.
    assert lake.read("market.trades").num_rows == 12_100

    feed.flush()
    # Now they are on the store, and survive the loss of every machine.
```

Leaving the `with` flushes. What each call promises:

| Call | When it returns |
|---|---|
| `write` | a node has the rows in memory, and readers see them |
| `write`, with `ahead=N` | the rows are in the queue of the producer. Nobody has confirmed them |
| `receive` | a node has all rows |
| `flush` | all rows are on the store. The nodes publish at once for it, but not more than once a second |

The producer keeps every row until it is on the store, and sends it again if a node dies.

**For speed, do not wait.** With `ahead`, `write` only queues the rows, and small batches are sent together:

```python
with lake.producer("market.trades", "opra-feed", ahead=10_000) as feed:
    for first in range(12_100, 13_100, 10):
        feed.write(ticks(first, 10))
    feed.receive()
    assert lake.read("market.trades").num_rows == 13_100
```

An error may then be about rows of an earlier call.

**Send many new keys together.** A batch with keys that the table has never seen waits until they are in its list of series, which is a
commit on the store. One batch with all options of the day costs one commit, and a batch for each of them costs thousands.

**One producer owns a key.** Two feeds of the same data cannot both store it:

```python
backup = lake.producer("market.trades", "backup-feed")
try:
    backup.write(ticks(0, 30))
except ticklake.Claimed as error:
    print(error)

taking = lake.producer("market.trades", "backup-feed", take_over=True)  # on purpose
taking.write(ticks(13_100, 30))
taking.flush()
```

Only the rows of keys that belong to somebody else are refused. All others of the call are stored.

A process that starts again with the same producer name replaces the one before it. Bulk writes ignore owners.

**Keys become free.** After 8 hours without a row (`claim_idle` of `create_table`) the next producer can have a key. For options
that have expired, free them at once. Their rows stay:

```python
freed = lake.retire("market.trades", [0, 3])        # by key, or by (cluster, key)
assert freed == 2
```

**Never wait.** For a feed that must not stop, whatever happens to the nodes:

```python
with lake.producer("market.trades", "backup-feed", overflow="drop", buffer_bytes=64 << 20) as feed:
    feed.write(ticks(13_160, 30))       # returns at once, always
    feed.receive()
    assert feed.lost == 0               # rows that were given up and are nowhere
```

| Setting of `producer` | Default | |
|---|---|---|
| `ahead` | 0 | how many batches may be unconfirmed when `write` returns. Never more than 32 MB |
| `buffer_bytes` | 256 MB | rows that are kept until they are on the store |
| `overflow` | `"wait"` | when the buffer is full. With `"drop"`, `write` never waits, and the oldest rows go |
| `patience` | 60 s | how long a call tries before `Unavailable` |
| `take_over` | no | take keys from another producer |

## 7. Reads

A standard read combines history and live rows. For the memory-only path, see `recent` below.
The [read sequence](how-it-works.md#13-reads) explains how Ticklake avoids duplicates during publication.

```python
one = lake.read("market.trades", where={"option_id": 7})
some = lake.read(
    "market.trades",
    where={"underlying": "SPX", "option_id": [3, 6, 9]},
    start=start,                              # included
    end=start + timedelta(minutes=10),        # not included
    columns=["time", "price"],
)
assert some.column_names == ["time", "price"]
```

Rows are found by key, by cluster, by both, and by time. By key alone is as fast as by both. For other conditions use
`scan` or `sql`.

```python
newest = lake.last("market.trades", where={"underlying": "SPX"})     # the last row of each key
assert newest.num_rows == 10

quick = lake.recent("market.trades", where={"option_id": 7}, last=True)  # from the memory of the nodes alone
assert quick.num_rows == 1
```

`recent` does not touch the store, so it takes well under a millisecond on a fast network. It only knows what the nodes
still hold: the last seconds or minutes.

**Lazily, with Polars.** Nothing is read before `collect`. Polars then reads only the files and columns that it needs, straight
from the store:

```python
import polars as pl

frame = (
    lake.scan("market.trades")
    .filter(pl.col("underlying") == "SPX", pl.col("time") < start + timedelta(hours=1))
    .group_by("option_id")
    .agg(pl.col("price").mean(), pl.len())
)
assert frame.collect().height == 10
```

`collect(engine="streaming")` and `sink_parquet` handle more than fits in memory.

**With SQL.** Statements can only read:

```python
busy = lake.sql("SELECT option_id, sum(size) AS volume FROM market.trades GROUP BY option_id ORDER BY volume DESC LIMIT 5")
reader = lake.sql_reader("SELECT * FROM market.trades ORDER BY price", memory_bytes=256 << 20)  # as a stream
assert busy.num_rows == 5 and reader.read_all().num_rows == lake.read("market.trades").num_rows
```

**The same rows several times.** `pin` holds one moment, and `as_of` goes back in time:

```python
now = lake.pin("market.trades")
before = now.read().num_rows
lake.write("market.trades", ticks(20_000, 10))
assert now.read().num_rows == before
```

```python no-run
yesterday = lake.pin("market.trades", as_of="2026-01-04T22:00:00").read()   # snapshots are kept for 7 days
```

**On many machines.** A pinned table divides itself. Each part is a few bytes that any process can read:

```python
parts = lake.pin("market.trades").split(rows=5_000)
assert sum(lake.read_chunk(part).num_rows for part in parts) == before + 10
```

**What was known.** In a table with `known_at`, a backtest can ask for what was known at a time:

```python
eps = pa.schema([("symbol", pa.string()), ("period", pa.date32()), ("known", pa.timestamp("us")), ("eps", pa.float64())])
lake.create_table("ref.eps", eps, key="symbol", time="period", known_at="known")
lake.write(
    "ref.eps",
    {
        "symbol": ["A", "A"],
        "period": [date(2025, 12, 31)] * 2,
        "known": [datetime(2026, 1, 20), datetime(2026, 3, 1)],
        "eps": [1.00, 0.90],  # revised in March
    },
)
assert lake.read_known("ref.eps", datetime(2026, 2, 1)).column("eps").to_pylist() == [1.00]
```

**A cache.** `ticklake.connect(url, cache_bytes=1 << 30, cache_dir="/nvme/cache")` keeps data files in memory and on a disk.

## 8. Follow live rows

```python
with lake.subscribe("market.trades", where={"underlying": "SPX"}) as live:
    live.next(0.1)                      # take the place first, so that no row is missed
    taking = lake.producer("market.trades", "backup-feed")
    taking.write(ticks(13_130, 30))
    rows = live.next(timeout=10)        # an Arrow batch, or None
    assert set(rows.column("underlying").to_pylist()) == {"SPX"}
```

`for rows in live:` goes on for ever.

| Setting of `subscribe` | |
|---|---|
| (none) | new rows, a fraction of a millisecond after a node has them. After a node dies some may come twice |
| `durable=True` | rows once they are on the store, up to 30 seconds later, **each exactly once** |
| `history=True`, or `start=...` | first the rows that are there, then the new ones, without a gap |

**A mirror** keeps the newest rows of some keys in your process, always up to date:

```python
with lake.mirror("market.trades", where={"option_id": [7, 8]}, start=start, rows=100) as mirror:
    assert mirror.last().num_rows == 2
    assert mirror.rows([("NDX", 7)]).num_rows <= 100     # a whole identity: cluster columns first
```

**With many strategies, share mirrors.** Open one mirror in a process, for all keys that its strategies want, and let them read from it.
Each mirror with keys of its own is work for the node. With 100,000 rows/s in batches of 10 ms, a node on 2 cores served 2,000 of them,
each with its rows after about 70 ms, and fewer of them sooner: 200 after 2 ms
([measured](../benchmarks/rust-mirrors/RESULTS.md)).

**A replay** gives all rows that the table has now, live ones included, in the order of time, at once or at a pace. For the rows that come in
after that, `subscribe`:

```python
for batch in lake.replay("market.trades", where={"option_id": 7}, start=start, speed=None):
    pass    # speed=60 plays a minute in a second
```

## 9. Matrices

[Try a complete two-day window](quickstart.md#slide-the-window) or review [matrix memory use](how-it-works.md#15-matrices-and-windows).

For backtests: a row for each time, a column for each key, NaN where there is nothing.

```python
days = np.arange("2026-01-01", "2026-04-01", dtype="datetime64[D]")
quotes = [30, 10, 20]
close = np.round(np.random.default_rng(1).uniform(1, 500, (len(days), 3)), 2)
weight = np.full_like(close, 1 / 3)
lake.write_matrix("eq.daily", days, quotes, {"close": close, "weight": weight})

prices = lake.read_matrix("eq.daily", days, keys=quotes)       # all at once
np.testing.assert_array_equal(prices["close"], close)
prices.times, prices.keys, prices["close"]      # a row for each day, a column for each key, nothing is copied

for batch in lake.iter_matrix("eq.daily", days, keys=quotes, fields=["close"], batch_size="512MB"):
    batch["close"]                                # the same in parts, for more than fits in memory
```

Each field takes 8 bytes for each day and key, so 10 years of 34,000 securities are about 0.7 GB.

**`batch_size` is the memory of a batch**, with all its fields and the days that come again: 1 GiB if you do not say. For a number of days
there is `batch_rows` instead. The next batch is read while you compute, so two of them are in memory; `prefetch=0` reads it only when
you ask for it. The columns are the same in each batch.

**To look back**, let each batch begin with some days of the one before:

```python
for batch in lake.iter_matrix("eq.daily", days, fields=["close"], batch_rows=30, overlap=5):
    close = batch["close"]
    returns = close[5:] / close[:-5] - 1               # of 5 days, for batch.times[5:]
    windows = np.lib.stride_tricks.sliding_window_view(close, 5, axis=0)   # all windows of 5 days, without a copy
```

The first batch has nothing before it. `batch.overlap` says how many rows come again.

**For backtests:**

* A batch has many days at once, so take care that your code does not look at later rows.
* Without `keys` or `lives`, the columns are all keys that the table has today, also those that were listed later.
* With `lives={quote: (listed, delisted)}` values outside of a key's life are hidden.

**Many indexes in one table.** Divide the table by index and year, and name a security by its index and its own number. An index is
then written, read and replaced alone, and the others cost it almost nothing:

```python
lake.create_table(
    "index.history", weights, key="security_id", cluster_by="index_id", time="date",
    partition_by=["index_id", ticklake.year("date")],
)
securities = [101, 102, 103]
for index in (1, 2):
    members = [(index, security) for security in securities]
    lake.write_matrix("index.history", days, members, {"weight": weight})

members = [(2, security) for security in securities]
found = lake.read_matrix("index.history", days, keys=members)
np.testing.assert_array_equal(found["weight"], weight)

lake.write_matrix("index.history", days, members, {"weight": weight}, replace=True)     # index 2 in this year, and no other
```

* **Always give `keys`.** It says which index you want: without it, all of them are read, with a column for each
  member of each index.
* **`replace=True` empties the whole year** of that index, so give it all days of the year that you want to keep.
* **A partition for each year suits large indexes.** For thousands of small ones, prefer
  `[ticklake.month("date"), ticklake.bucket("index_id", 64)]`: else there is a tiny file for each.
* **Commits to one table come one after another.** If many processes write indexes at once, let them `stage`, and `publish` all files
  in one commit (section 5).

[How it works](how-it-works.md#many-indexes-in-one-table), and [how fast it is with 100 indexes of 34,000
securities](../benchmarks/rust-indexes/RESULTS.md).

A value that a column cannot hold exactly, such as 0.125 in `decimal(18, 2)`, is refused by `write_matrix` and never rounded.

## 10. Bars

```python
price, size = ticklake.col("price"), ticklake.col("size")
minutes = ticklake.Bars(
    "1m",
    open=price.first(),
    high=price.max(),
    low=price.min(),
    close=price.last(),
    volume=size.sum(),
    trades=ticklake.count(),
    vwap=price.weighted_mean(size),
)
now = lake.aggregate("market.trades", minutes, where={"option_id": 7})  # computed now, live rows included

lake.create_bars("market.trades", "market.minutes", minutes)    # or a table: the node that owns a key keeps its bars
kept = lake.read("market.minutes", where={"option_id": 7})      # up to the last row, although it is stored later
assert kept.num_rows == now.num_rows
```

`ticklake.Bars.ohlcv("1m")` has the first five of these fields, and `.with_columns(trades=ticklake.count())` adds others.

If ticks of a key can have the same time, name the column that says which one is first, such as the number that the feed gives
them: `ticklake.Bars("1m", order="seq", ...)`. Without it either one can be the open or the close.

**Any numbers, of any table.** Compute with columns before you sum them up, and with the sums:

```python
stats = ticklake.Bars(
    "5m",
    turnover=(price * size).sum(),
    spread=price.max() - price.min(),
    mean=price.mean(),
    deviation=price.std(),
)
assert lake.aggregate("market.trades", stats).num_rows > 0
```

There are `first`, `last`, `min`, `max`, `sum`, `count`, `mean`, `var`, `std` and `weighted_mean`. Rows where a number is null do not
count, and `ticklake.count()` counts all. Rust computes them, so Python is not called for any row.

**A function of yours** gets all rows of a bucket at once, as NumPy arrays:

```python
@ticklake.aggregate("volatility")
def volatility(times, price):
    return np.sqrt(np.sum(np.diff(np.log(price)) ** 2))


own = ticklake.Bars("5m", close=price.last(), volatility=price.apply("volatility"))
assert lake.aggregate("market.trades", own).num_rows > 0
```

Every process that computes such bars must register the function. `create_bars` warns you, because `ticklake node` cannot run it.

A table of bars can be followed and mirrored like any other. The node sends the new state of each bar that changed:

```python
with lake.mirror("market.minutes", start=start, rows=60) as last_hour:
    assert last_hour.last().num_rows > 0
```

`lake.follow_bars(table, bars)` does the same for bars without a table, and computes them in your process.

## 11. Order books

```python
lake.create_book("market.book", {"symbol": str}, level=2)       # or level=3, with single orders
lake.write(
    "market.book_deltas",
    {
        "symbol": ["A"] * 3,
        "time": [start, start + timedelta(seconds=1), start + timedelta(seconds=2)],
        "seq": [1, 2, 3],
        "action": ["set"] * 3,
        "side": ["B", "A", "B"],
        "price": [10.0, 10.5, 10.0],
        "size": [5.0, 7.0, 0.0],        # 0 takes the price away
        "order_id": [None] * 3,
    },
)
book = lake.book("market.book", start + timedelta(seconds=1), where={"symbol": "A"})
assert book.bids.tolist() == [[10.0, 5.0, 0.0]] and book.asks[0][0] == 10.5
```

Rows with the same `time` and `seq` are one event, such as a message with several levels. A whole book is one, too: a `clear`, and
all of its levels. Two changes of one price or order need two numbers. If changes could not be applied, `book.complete` is false, and the book may be wrong. A gap in a book of level 2
cannot be seen. A key that has no changes is `NotFound`.

A live feed writes the changes with a producer on `market.book_deltas`. Nodes store whole books every so often, so that a
read goes through few changes.

## 12. Joins, sessions, splits and dividends

These work on any Arrow data, also without a lake.

```python
prints = pa.table({"symbol": ["A"], "time": [start + timedelta(seconds=5)], "price": [10.2]})
book_top = {"symbol": ["A", "A"], "time": [start, start + timedelta(seconds=9)], "bid": [10.0, 10.1]}
joined = finance.asof_join(prints, book_top, by="symbol")                    # the quote in force
assert joined.column("bid").to_pylist() == [10.0]

around = (timedelta(seconds=-5), timedelta(seconds=5))
finance.window_join(prints, book_top, around, {"best": ticklake.col("bid").max()}, by="symbol")

nyse = finance.SessionCalendar.from_rules(
    "2026-01-01", "2026-12-31", zone="America/New_York", open=time(9, 30), close=time(16), holidays=["2026-01-01"]
)
regular = nyse.only(lake.read("market.trades"))                              # only rows inside a session
hourly = nyse.bars(regular, {"close": ticklake.col("price").last()}, by="option_id", every="1h")

closes = pa.table({"symbol": ["A"] * 2, "date": [date(2026, 1, 5), date(2026, 1, 6)], "close": [100.0, 50.0]})
splits = finance.split_factors({"symbol": ["A"], "ex": [date(2026, 1, 6)], "ratio": [2.0]}, by="symbol")
adjusted = finance.adjust(closes, splits, by="symbol", prices="close", on="date")
assert adjusted.column("close").to_pylist() == [50.0, 50.0]                  # the stored rows do not change
```

## 13. Other programs: SQL, HTTP, metrics

```python
with (
    lake.serve_sql(bind="127.0.0.1:0", token="secret") as sql,               # Arrow Flight SQL, for ADBC and JDBC
    lake.serve_gateway("http", bind="127.0.0.1:0", namespace="market") as gateway,  # InfluxDB's line protocol
):
    print(sql.address, gateway.address)      # GET /metrics of the gateway is for Prometheus

print(lake.metrics().splitlines()[0])
```

Any engine that reads Iceberg (DuckDB, Spark, ClickHouse, pyiceberg) reads the tables without Ticklake. It sees what was
promoted: live rows get there every 10 minutes, or now with

```python
lake.promote("market.trades")
```

## 14. Run it on several machines

For live feeds, follow the [cluster diagram](how-it-works.md#12-the-scheduler-who-owns-what).
For historical loads alone, [run workers without nodes](parallel-workloads.md).

Each machine runs one process. They only need the same URL, and to reach each other:

```bash
export AWS_REGION=us-east-2    # and credentials, or a role
ticklake node --store s3://bucket/lake --name node-1 --bind 0.0.0.0:7420 --advertise 10.0.0.1:7420 --memory-mb 16000
```

`lake.serve(...)` with the same settings does the same from Python. Programs connect to the store and find the nodes there:

```python no-run
lake = ticklake.connect("s3://bucket/lake")
```

**Many clients.** For the system, each program that is connected is an open file of the node, and many systems let a process open only 1,024.
A node raises this by itself to 128 K (`--open-files`, `open_files=`), as far as the system lets it, and writes to its log if it gets less.
Then raise the hard limit: `LimitNOFILE=` in systemd, `--ulimit nofile=` in Docker.

| Command | |
|---|---|
| `ticklake status --store URL` | nodes, memory, and who leads |
| `ticklake promote`, `ticklake maintain` | publish, or compact, a table now |
| `ticklake gateway` | the HTTP door as a process of its own |
| `ticklake grant --name NAME --read 'market.*' --write ...` | rights for a name. The first one turns the check on for everybody |
| `ticklake-sql --store URL` | the SQL server as a process of its own |

Whoever can read the store can talk to the nodes, because their certificates and secrets are there. Once there are rights,
each process also needs `TICKLAKE_IDENTITY=name:key`.

Stop a node with `stop()` (Ctrl-C) if it comes back: it publishes its rows and keeps its keys. Use `leave()` (`--leave`) to
take it out for good: its keys go to the others.

```python
taking.flush()
node_2.leave()
assert [node["name"] for node in lake.nodes()] == ["node-1"]
print(lake.nodes()[0]["failing"])                   # what does not work at the moment, with the error
node_1.stop()
assert lake.read("market.trades").num_rows > 0       # history and all flushed rows need no node
```

## 15. Errors

All of them are `ticklake.TicklakeError`.

| Error | What it means | What to do |
|---|---|---|
| `InvalidRequest` | it can never work: a wrong column, type or setting | fix the call |
| `NotFound`, `AlreadyExists` | a table, or the key of an order book | |
| `Unavailable` | nodes are changing or do not answer, and the patience is over | try again. A producer still has its rows: **do not write them again** |
| `Claimed` | another producer owns a key | find out why there are two, or use `take_over` |
| `Forbidden` | this identity may not do that | `ticklake grant` |

## 16. Which call do I need?

| I want to | Call |
|---|---|
| load history, of any size | `write` |
| load it from many processes | `stage`, then `publish` |
| store a feed as it comes | `producer` |
| get some keys or some hours | `read` |
| query with other conditions, or more than fits in memory | `scan`, `sql_reader` |
| know the last price, as fast as possible | `mirror` (in your process) or `recent` (one question) |
| react to every row | `subscribe` |
| get every row exactly once into another system | `subscribe(durable=True)` |
| run a backtest over dates and keys | `read_matrix`, or `iter_matrix` if it does not fit in memory |
| read the same data several times | `pin` |
| read a table as it was | `lake.table(...).at(time)` |
| divide a read among machines | `pin(...).split`, `read_chunk` |
