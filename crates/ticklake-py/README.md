# Ticklake

Live and historical time series on an object store, in Apache Iceberg tables. The engine is written in Rust, and this package
brings it to Python with Arrow, NumPy and Polars.

* **History** goes straight to S3 and back. It needs no server.
* **Live rows** go to one or more nodes, which can run inside your program. Readers see them at once.
* **S3 is all that machines share**: no broker, no database and no catalog service.
* **For market data**: bars, order books, as-of joins, dense matrices for backtests, SQL.

This is an early version: the API and what is stored can still change.

```bash
pip install ticklake
```

```python
from datetime import datetime

import pyarrow as pa
import ticklake

# Or s3://bucket/lake, with the usual AWS_* variables, or file:///data/lake.
lake = ticklake.connect("memory://demo")

schema = pa.schema([("symbol", pa.string()), ("time", pa.timestamp("us")), ("price", pa.float64())])
lake.create_table("market.trades", schema, key="symbol", time="time")

# History, straight into Iceberg.
monday = datetime(2026, 1, 5, 14, 30)
lake.write("market.trades", {"symbol": ["AAPL", "MSFT"], "time": [monday, monday], "price": [190.5, 410.25]})

# Live rows, through a node in this process.
tuesday = datetime(2026, 1, 6, 14, 30)
with lake.serve("node-1"), lake.producer("market.trades", "my-feed") as feed:
    feed.write({"symbol": ["AAPL"], "time": [tuesday], "price": [191.25]})

    # A read has both.
    apple = lake.read("market.trades", where={"symbol": "AAPL"})
    assert apple.num_rows == 2

highs = lake.sql("SELECT symbol, max(price) AS high FROM market.trades GROUP BY symbol ORDER BY symbol")
assert highs.to_pydict() == {"symbol": ["AAPL", "MSFT"], "high": [191.25, 410.25]}
```

It needs Python 3.11 or later. Polars is needed only for `scan`: `pip install ticklake[polars]`.

* [The guide](https://github.com/josephnowak/ticklake/blob/main/docs/guide-python.md) shows every feature.
* [How it works](https://github.com/josephnowak/ticklake/blob/main/docs/how-it-works.md): what is guaranteed, and what happens when
  something fails.
* The same engine for Rust is the crate [`ticklake`](https://crates.io/crates/ticklake).

## License

Apache License 2.0
