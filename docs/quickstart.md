# Your first backtest window

[Documentation](README.md) / Python quickstart

Load three trading days for two instruments, check when a staged batch becomes visible, then calculate
a price change over each two-day window. This example uses a temporary in-memory lake and starts no nodes.
You need Python 3.11 or later. Run the Python blocks in order in the same interpreter.

```bash
python -m pip install ticklake
```

If you are working from a checkout, see the [source installation instructions](guide-python.md#2-install).

## Create a table

Each row holds one closing price. The instrument identifies the series and the date places the observation in time.

```python
from datetime import date

import numpy as np
import pyarrow as pa
import ticklake

lake = ticklake.connect("memory://first-window")
table = "market.daily"
schema = pa.schema(
    [
        ("instrument", pa.int64()),
        ("day", pa.date32()),
        ("close", pa.float64()),
    ]
)
lake.create_table(table, schema, key="instrument", time="day")
```

## Publish two batches together

Each call to `stage` writes files and returns their descriptions. A reader cannot see the rows yet.
This example stages both instruments in one process. On S3, [separate workers](parallel-workloads.md)
can do the same work on different machines.

```python
days = [date(2026, 1, d) for d in (5, 6, 7)]
files = []
for instrument, prices in [(10, [100.0, 102.0, 101.0]), (20, [50.0, 49.0, 52.0])]:
    files.extend(
        lake.stage(
            table,
            {
                "instrument": [instrument] * 3,
                "day": days,
                "close": prices,
            },
        )
    )

assert lake.read(table).num_rows == 0
lake.publish(table, files, id="first-three-days")
assert lake.read(table).num_rows == 6
```

For a single batch, [`lake.write`](guide-python.md#5-bulk-writes) combines both steps.

## Inspect the matrix

Choose the order of the columns explicitly. The first column below is instrument 10.

```python
calendar = np.array(days, dtype="datetime64[D]")
instruments = [10, 20]
prices = next(
    lake.scan_matrix(
        table, calendar, series=instruments, fields=["close"], batch_size=len(days)
    )
)
np.testing.assert_array_equal(prices["close"], [[100, 50], [102, 49], [101, 52]])
```

| Day | Instrument 10 | Instrument 20 | Window membership |
| --- | ---: | ---: | --- |
| Jan 5 | 100 | 50 | First |
| Jan 6 | 102 | 49 | First and second |
| Jan 7 | 101 | 52 | Second |

## Slide the window

Read two new dates per batch. With `overlap=1` the next batch includes the previous close, so a one-day difference works across the batch boundary.

```python
changes = []
for batch in lake.scan_matrix(
    table, calendar, series=instruments, fields=["close"], batch_size=2, overlap=1
):
    changes.extend(np.diff(batch["close"], axis=0).tolist())

assert changes == [[2.0, -1.0], [-1.0, 3.0]]
print(changes)
```

Both windows include Jan 6. The second uses its closing prices as the starting point.
Missing observations appear as `NaN`. Choose how your model handles them before computing a signal.

## Keep the data

The in-memory lake disappears when its handle is released. For a persistent lake, start with a
[new store URL](guide-python.md#3-connect-and-start-a-cluster) and create the table there.
For a shared lake, use a bucket that enforces conditional writes.

**Next** · [Rolling windows and listing dates](guide-python.md#9-matrices) · [Parallel jobs](parallel-workloads.md) · [Live producers](guide-python.md#6-live-writes)
