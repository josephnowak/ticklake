"""How much memory a query needs, and who does the work: the reader, or the node.

    python scan.py s3://bucket/testing/<run> [million rows]

It writes trades of 20 days, runs a node with some live rows, and then each query in a process of its own. The table
stays: delete the prefix afterwards.
"""

import json
import resource
import subprocess
import sys
import time

import numpy as np
import pyarrow as pa
import ticklake

TABLE = "market.trades"
DAYS, KEYS = 20, 5_000
START = np.datetime64("2026-01-05", "us").astype(np.int64)
SCHEMA = pa.schema(
    [("option_id", pa.int64()), ("time", pa.timestamp("us")), ("price", pa.float64()), ("size", pa.float64())]
)


def trades(rng: np.random.Generator, day: int, rows: int) -> pa.Table:
    times = START + day * 86_400_000_000 + np.sort(rng.integers(0, 86_400_000_000, rows))
    return pa.table(
        [
            pa.array(rng.integers(0, KEYS, rows)),
            pa.array(times).cast(pa.timestamp("us")),
            pa.array(np.round(rng.uniform(1, 500, rows), 2)),
            pa.array(rng.integers(1, 500, rows).astype(np.float64)),
        ],
        schema=SCHEMA,
    )


def query(url: str, name: str) -> object:
    import polars as pl

    lake = ticklake.connect(url)
    group = "SELECT option_id, sum(size) AS size, max(price) AS price FROM market.trades GROUP BY option_id"
    if name == "nothing":
        return 0
    if name == "read into memory":
        return lake.read(TABLE).num_rows
    if name == "polars, group all":
        frame = lake.lazy(TABLE).group_by("option_id").agg(pl.col("size").sum(), pl.col("price").max())
        return frame.collect(engine="streaming").height
    if name == "sql, group all":
        return lake.sql(group).num_rows
    if name == "polars, one key":
        return lake.lazy(TABLE).filter(pl.col("option_id") == 77).collect().height
    if name == "sql, one key":
        return lake.sql("SELECT * FROM market.trades WHERE option_id = 77").num_rows
    if name == "replay, all":
        return sum(rows.num_rows for rows in lake.replay(TABLE, batch_rows=100_000))
    raise ValueError(name)


def main() -> None:
    url = sys.argv[1]
    if len(sys.argv) == 4 and sys.argv[2] == "query":
        begun = time.perf_counter()
        found = query(url, sys.argv[3])
        seconds = time.perf_counter() - begun
        # `ru_maxrss` would include the process that started this one.
        with open("/proc/self/status") as status:
            peak = next(int(line.split()[1]) for line in status if line.startswith("VmHWM")) / 1024
        print(json.dumps({"rows": found, "seconds": round(seconds, 2), "peak_mb": round(peak)}))
        return
    rows = int(float(sys.argv[2]) * 1e6) if len(sys.argv) > 2 else 60_000_000
    rng = np.random.default_rng(1)
    lake = ticklake.connect(url)
    lake.create_table(TABLE, SCHEMA, key="option_id", time="time")
    begun = time.perf_counter()
    for day in range(DAYS):
        lake.write(TABLE, trades(rng, day, rows // DAYS))
    print(f"wrote {rows / 1e6:.0f} million rows in {time.perf_counter() - begun:.1f} s", flush=True)
    with lake.serve("a"), lake.producer(TABLE, "feed") as feed:
        for name in (
            "nothing",
            "read into memory",
            "polars, group all",
            "sql, group all",
            "replay, all",
            "polars, one key",
            "sql, one key",
        ):
            feed.write(trades(rng, DAYS, 50_000))
            before = resource.getrusage(resource.RUSAGE_SELF)
            done = subprocess.run(
                [sys.executable, __file__, url, "query", name], capture_output=True, text=True, check=False
            )
            after = resource.getrusage(resource.RUSAGE_SELF)
            node = after.ru_utime + after.ru_stime - before.ru_utime - before.ru_stime
            answer = done.stdout.strip() or done.stderr[-500:]
            print(f"{name:<20} {answer}  node: {node:.2f} s of CPU", flush=True)


if __name__ == "__main__":
    main()
