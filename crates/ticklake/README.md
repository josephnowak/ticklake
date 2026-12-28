# Ticklake

Live and historical time series on an object store, in Apache Iceberg tables.

* **History** goes straight to S3 and back. It needs no server.
* **Live rows** go to one or more nodes, which run inside your program or as `ticklake node`. Readers see them at once. Nodes
  find each other through the object store: there is no broker, no database and no catalog service.
* **Tables are Iceberg**, so other engines can read them.

This is an early version: the API and what is stored can still change.

```toml
[dependencies]
ticklake = "0.1"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

```rust
use std::sync::Arc;
use std::time::Duration;

use ticklake::arrow_array::{ArrayRef, Float64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use ticklake::arrow_schema::{ArrowError, DataType, Field, Schema, TimeUnit};
use ticklake::{Lake, Start, TableSpec};

fn trades(second: i64) -> Result<RecordBatch, ArrowError> {
    let time = second * 1_000_000;
    let columns: [(&str, ArrayRef); 3] = [
        ("symbol", Arc::new(StringArray::from(vec!["AAPL", "MSFT"]))),
        ("time", Arc::new(TimestampMicrosecondArray::from(vec![time, time]))),
        ("price", Arc::new(Float64Array::from(vec![190.5, 410.25]))),
    ];
    RecordBatch::try_from_iter(columns)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Or s3://bucket/lake, with the usual AWS_* variables, or file:///data/lake.
    let lake = Lake::open("memory://lake").await?;

    let columns = Schema::new(vec![
        Field::new("symbol", DataType::Utf8, false),
        Field::new("time", DataType::Timestamp(TimeUnit::Microsecond, None), false),
        Field::new("price", DataType::Float64, true),
    ]);
    let spec = TableSpec::new(&["symbol"], &[], Some("time"));
    let table = lake.create_table("market.trades", &spec, &columns).await?; // later: lake.table("market.trades")

    // History, straight into Iceberg.
    table.write(&trades(1)?).await?;

    // Live rows, through a node in this process.
    let node = lake.serve("node-1").await?;
    let mut feed = table.producer("my-feed").await?;
    let mut live = table.scan().subscribe(Start::default()).await?;
    live.next(Duration::from_millis(1)).await?; // from here on it hears of every row
    feed.write(&trades(2)?).await?;
    let new = live.next(Duration::from_secs(10)).await?.ok_or("no rows came")?;
    assert_eq!(new.num_rows(), 2);

    // A read has both. `scan` prepares it, and `collect` reads. Without `with` it has all keys.
    let rows = table
        .scan()
        .with("symbol", ["AAPL"])
        .between("1970-01-01", "1970-01-02")
        .columns(["time", "price"])
        .collect()
        .await?;
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    assert_eq!(table.scan().last().await?.num_rows(), 2); // the newest row of each key

    feed.flush().await?; // now all of it is on the store
    node.stop().await?;
    Ok(())
}
```

A program that only uses a lake that others serve does the same without `serve`. `table.scan_matrix` reads dense grids for
backtests. Bars, books and older versions of a table
are in `lake.client()`.

## Partitions

A table with a time has a partition for each day. `partition_by` divides it by any columns instead:

```rust
use ticklake::TableSpec;
use ticklake::partition::{Goal, bucket, identity, month};

let weights = TableSpec::new(&["security_id"], &["index_id"], Some("date"));
let by_index = weights.clone().partition_by([identity("index_id"), month("date")]); // for each index and month
let by_group = weights.clone().partition_by([month("date"), bucket("index_id", 64)]); // 64 groups of indexes for each month
let chosen = weights.partition_auto(Goal { bytes: Some(1 << 30), keys: None }); // about 1 GiB each, as the table grows
```

A replace empties whole partitions. So one index can be replaced alone only if the table is divided by `identity("index_id")`.

## A cluster

```bash
cargo install ticklake
ticklake node --store s3://bucket/lake --name node-1 --bind 0.0.0.0:7420 --advertise 10.0.0.1:7420
```

Run one on each machine. They only need the same URL, and to reach each other. The store must refuse conditional writes that
should fail (`If-None-Match`, `If-Match`), as S3 does.

## More

* [How it works](https://github.com/josephnowak/ticklake/blob/main/docs/how-it-works.md): what is guaranteed, what happens when something fails, and all settings.
* [The guide](https://github.com/josephnowak/ticklake/blob/main/docs/guide-python.md) shows every feature. It is written for Python, and the names are the same.
* SQL is in a crate of its own, [`ticklake-sql`](https://crates.io/crates/ticklake-sql).

## License

Apache License 2.0
