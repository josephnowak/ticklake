# Rust guide

Use the [complete Rust example](../crates/ticklake/README.md) for the Arrow imports, `trades(second)` helper and async main function. The following recipes run inside that function. Each recipe assumes the setup it describes.

## 1. The parts

Open a `Lake`, then take a `Table` handle. Build a query with `table.scan()` and call `collect` to read it. Use `lake.client()` for lower-level operations such as pinning a snapshot.

| Task | Entry point |
| --- | --- |
| Connect and serve | `Lake::open`, `Lake::serve` |
| Write Arrow batches | `Table::write` or `Producer::write` |
| Freeze a research view | `Client::pin` |
| Run window calculations | `ticklake::MatrixRead` |
| Execute SQL or serve Flight | `ticklake_sql::Sql`, `ticklake_sql::serve_flight` |

## 2. Install

Create a binary crate with `cargo new market-demo`. Add the dependencies from the [Rust example](../crates/ticklake/README.md) to Cargo.toml, replace src/main.rs with the example and run `cargo run`. For a checkout, point Cargo at the local crates. Adjust the paths relative to your manifest.

```toml
[dependencies]
ticklake = { path = "../ticklake/crates/ticklake" }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
# Optional SQL, streaming and HTTP
ticklake-sql = { path = "../ticklake/crates/ticklake-sql" }
futures-util = "0.3"
ticklake-gateway = { path = "../ticklake/crates/ticklake-gateway" }
```

Use `ticklake::arrow_array` and `ticklake::arrow_schema` so the array types match the library.

## 3. Connect and start a cluster

For history alone, open a client. For live feeds, run nodes against the same bucket and prefix. This example starts a node in your process.

```rust
let url = "s3://bucket/lake";
let lake = ticklake::Lake::open(url).await?;
let node = lake.serve("desk-1").await?;
println!("{} members", lake.client().nodes().await?.len());
```

Keep the handle alive. After flushing producers, call `node.stop().await?` to retain placement for restart or `node.leave().await?` to hand keys to other nodes. See [node lifecycle](how-it-works.md#9-nodes).

## 4. Tables

Create the table once. The symbol identifies the series. Time is in microseconds and the price is nullable. Use `lake.table("market.trades").await?` to reopen it.

```rust
use ticklake::arrow_schema::{DataType, Field, Schema, TimeUnit};
let schema = Schema::new(vec![
    Field::new("symbol", DataType::Utf8, false),
    Field::new("time", DataType::Timestamp(TimeUnit::Microsecond, None), false),
    Field::new("price", DataType::Float64, true),
]);
let spec = ticklake::TableSpec::new(&["symbol"], &[], Some("time"));
let table = lake.create_table("market.trades", &spec, &schema).await?;
```

For composite keys, pass clustering columns in the second slice to keep related series together. Check [table layout](how-it-works.md#6-tables) before choosing the grouping.

### Partition index weights

For a table with `security_id`, `index_id` and `date` columns, group related securities by index and split files by index and month. Use the resulting spec when creating the table.

```rust
use ticklake::partition::{identity, month};
let weights = ticklake::TableSpec::new(&["security_id"], &["index_id"], Some("date"))
    .partition_by([identity("index_id"), month("date")]);
```

Replacement covers whole partitions. Prepare the complete month for that index before replacing it.

## 5. Bulk writes

Use `table.write(&batch).await?` for an immediate append. For parallel loads, workers prepare files independently. Gather the file references from successful attempts and publish once. Here two calls stand in for two workers. Add `futures-util` from the installation example to create the input streams.

```rust
use futures_util::stream;
let mut files = table.stage(stream::iter([Ok(trades(3)?)]), 64 << 20).await?;
files.extend(table.stage(stream::iter([Ok(trades(4)?)]), 64 << 20).await?);
table.publish(&files, false, Some("trade-import-003".into())).await?;
```

Keep the same ID when retrying that logical load. Use a fresh ID for different data. Replacement covers entire affected partitions. See [commit conflicts](how-it-works.md#7-commits).

## 6. Live writes

With a ready node and the trades table, open a named feed. Use one producer per key at a time. Keep it alive across batches.

```rust
let mut feed = table.producer("exchange-a").await?;
feed.write(&trades(5)?).await?;
feed.flush().await?;
lake.client().promote("market.trades").await?;
```

A received batch can be visible before it is durable. Flush waits for publication to storage. Promote when an external Iceberg reader needs the files now. See [producer recovery](how-it-works.md#10-producers) before implementing retries.

## 7. Reads

Read through the client for a current view. For a repeatable parallel job, pin once, split that view and send chunks to workers connected to the same lake. The target row count guides planning.

```rust
let filter = ticklake::Lookup::default().with("symbol", [ticklake::Datum::string("AAPL")]);
let rows = table.scan().with("symbol", ["AAPL"]).collect().await?;
let pinned = lake.client().pin("market.trades").await?;
for chunk in pinned.split(&filter, 100_000).await? {
    let batches = lake.client().read_chunk(&chunk).await?;
    println!("{} batches", batches.len());
}
```

Use `pin_as_of` with a timestamp in microseconds for historical snapshots. See [read consistency](how-it-works.md#13-reads).

## 8. Follow live rows

Create the subscription before writing. The first poll establishes the starting position. A timeout gives `None` and you can poll again.

```rust
let mut live = table.scan().subscribe(ticklake::Start::default()).await?;
let wait = std::time::Duration::from_secs(1);
if let Some(batch) = live.next(wait).await? {
    println!("{} updates", batch.num_rows());
}
```

Process every batch, including any returned by the first call. For replay boundaries and gaps see [subscriptions](how-it-works.md#14-subscriptions-mirrors-and-replays).

## 9. Matrices and rolling windows

For a two-observation calculation, retain the previous observation across batches. The calendar uses microseconds here. Use `Calendar::Days` for daily closes in UTC.

```rust
use ticklake::{BatchSize, Calendar, MatrixRead};
let mut scan = MatrixRead::new(Calendar::Times(vec![1_000_000, 2_000_000, 3_000_000]));
scan.size = BatchSize::Rows(2);
scan.fields = Some(vec!["price".into()]);
scan.overlap = 1;
let mut batches = table.iter_matrix(scan).await?;
while let Some(batch) = batches.next().await? {
    let prices = batch.field("price").ok_or("missing price")?;
    println!("{:?} -> {} cells", batch.times(), prices.len());
}
```

`batch.series()` identifies the columns. `table.read_matrix` gives everything as one batch. `BatchSize::Bytes` limits the memory of a batch, overlap included. Use `batch.overlap()` to avoid processing repeated observations twice. The default reads one batch ahead. Set `scan.prefetch = 0` before scanning to disable that behavior. Specify listing intervals with `lives` and restrict each calculation to information available at that time.

## 10. Bars

A minute contains 60 million microseconds. Aggregate within each series. Add an order column for first or last when timestamps can tie.

```rust
use ticklake::table::col;
let bars = ticklake::Bars::new(60_000_000)
    .with("high", col("price").max());
let highs = table.scan().aggregate(&bars).await?;
```

See [stored bars](how-it-works.md#16-bars) for late rows and refresh behavior.

## 11. Order books

Use one book per instrument. Apply deltas in sequence order. Level 2 maintains aggregate size at each price. Set size to zero to remove a level.

```rust
use ticklake::finance::{OrderBook, Change, Side};
let mut book = OrderBook::new(2);
book.apply(&Change {
    time: 1_000_000, seq: 1, action: "set".into(), side: Some("B".into()),
    price: Some(190.5), size: Some(25.0), order_id: None,
})?;
assert_eq!(book.side(Side::Bid).len(), 1);
```

For persistent books, use `book_tables` for the two schemas, restore a snapshot with `OrderBook::restore` and replay subsequent `changes`. Level 3 tracks order IDs. See [snapshot and replay](how-it-works.md#17-order-books).

## 12. Joins, sessions, splits and dividends

Associate each trade with a quote for its symbol. Supply Arrow batches with matching key and time types. The default backward search avoids looking ahead.

```rust
use ticklake::finance::{Asof, asof_join};
let rule = Asof::new(&["symbol"], "time");
let joined = asof_join(&trade_batch, &quote_batch, &rule)?;
```

Set `rule.tolerance` on a mutable rule to reject stale matches. Use `window_join` for a range of events, `Sessions::bars` for exchange calendars and `split_factors` or `dividend_factors` with `adjust` for corporate actions. See [finance semantics](how-it-works.md#18-finance-functions).

## 13. HTTP and metrics

Add `ticklake-gateway`. Start a node for live writes, create compatible tables and retain the running handle. Give each gateway its own producer name.

```rust
let mut settings = ticklake_gateway::Settings::new("127.0.0.1:8086");
settings.namespace = "market".into();
settings.producer = "desk-gateway".into();
let gateway = ticklake_gateway::serve(lake.clone(), settings).await?;
```

Read `GET /metrics` on the gateway. See [gateway routes and commands](how-it-works.md#19-sql-gateway-metrics-and-commands) and the [SQL guide](sql.md).

## 14. Run on several machines

Run the following command on each host with a unique stable name and reachable advertised address. Set credentials and region for the same store on every machine.

```bash
cargo install ticklake
ticklake node --store s3://bucket/lake --name node-1 --bind 0.0.0.0:7420 --advertise 10.0.0.1:7420
ticklake status --store s3://bucket/lake
```

From another process discover members through the store.

```rust
let lake = ticklake::Lake::open("s3://bucket/lake").await?;
println!("{} members", lake.client().nodes().await?.len());
```

Review [access control](how-it-works.md#20-access-and-encryption) and [ownership](how-it-works.md#12-the-scheduler-who-owns-what) before deploying.

## 15. Errors

Match typed errors and propagate those you cannot resolve. A failed response can leave the outcome unknown. Check the original load ID before repeating a mutation.

```rust
match lake.table("market.trades").await {
    Ok(_) => println!("ready"),
    Err(ticklake::Error::NotFound(_)) => println!("create the table first"),
    Err(error) => return Err(error.into()),
}
```

Replan outdated changes. For an unavailable producer, check its retained buffer before resubmitting input. See [failure handling](how-it-works.md#22-what-happens-when).
