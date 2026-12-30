function highPriceSQL(symbol) {
  return `SELECT MAX(price) AS price
FROM market.trades
WHERE symbol = '${symbol}'`;
}

// Each snippet has a complete, independent local program behind the copy button.
function pythonExample(mode, symbol, values) {
  const snippets = {
    write: `# A Polars DataFrame goes straight in
frame = pl.from_arrow(ticks)
lake.write(table, frame)

# read() returns a PyArrow Table
print(lake.read(table).num_rows)`,
    query: `# scan() returns a Polars LazyFrame
query = (
    lake.scan(table)
    .filter(pl.col("symbol") == "${symbol}")
    .select(pl.col("price").mean())
)
print(f"{query.collect().item():.2f}")`,
    sql: `result = lake.sql("""
${highPriceSQL(symbol)}
""")
print(result["price"][0].as_py())`,
    subscribe: `with lake.subscribe(table) as live:
    live.next(0.1)  # subscribe before writing
    with lake.producer(table, "feed") as feed:
        feed.write(ticks)
        batch = live.next(timeout=10)
        if batch is not None:
            print(batch.num_rows)`,
    mirror: `# Keep three rows per symbol in memory
with lake.mirror(
    table, start=start, rows=3
) as mirror:
    print(mirror.rows())
    print(mirror.last()["price"][0].as_py())`,
    replay: `# Play stored ticks in time order
for batch in lake.replay(
    table, batch_rows=1, speed=2
):
    print(batch.column("price")[0].as_py())`,
    backtest: `# One NumPy column per symbol
batch = next(lake.scan_matrix(
    table, calendar, series=["${symbol}"],
    fields=["price"], by_day=False,
    batch_size=len(calendar),
))
p = batch["price"][:, 0]
print(f"{p[-1] / p[0] - 1:+.2%}")`,
  };
  const polars = mode === "write" || mode === "query";
  const install = polars ? 'pip install "ticklake[polars]"' : "pip install ticklake";
  let setup = `# ${install}
from datetime import datetime, timedelta

import pyarrow as pa
import ticklake
${polars ? "import polars as pl\n" : ""}${mode === "backtest" ? "import numpy as np\n" : ""}
lake = ticklake.connect("memory://sample")
table = "market.trades"
prices = [${values.join(", ")}]
start = datetime(2026, 1, 5, 9, 30)
times = [start + timedelta(seconds=i) for i in range(len(prices))]
ticks = pa.table({
    "symbol": ["${symbol}"] * len(prices),
    "time": times,
    "price": prices,
})
lake.create_table(table, ticks.schema, key="symbol", time="time")
`;
  if (mode !== "write" && mode !== "subscribe") setup += "lake.write(table, ticks)\n";
  if (mode === "backtest") setup += 'calendar = np.array(times, dtype="datetime64[us]")\n';
  if (mode === "subscribe" || mode === "mirror") setup += 'node = lake.serve("demo", log=False)\n';
  return { snippet: snippets[mode], program: setup + "\n" + snippets[mode] + "\n", install };
}

function rustExample(mode, symbol, values) {
  const snippets = {
    write: `// Publish one Arrow batch
table.write(&ticks).await?;
let rows = table.scan().collect().await?;
let count: usize = rows.iter()
    .map(RecordBatch::num_rows).sum();
println!("{count}");`,
    query: `let rows = table.scan()
    .with("symbol", ["${symbol}"])
    .columns(["price"])
    .collect().await?;
let p = prices(&rows);
let mean = p.iter().sum::<f64>() / p.len() as f64;
println!("{mean:.2}");`,
    sql: `let sql = ticklake_sql::Sql::new(lake);
let (_, rows) = sql.query("
${highPriceSQL(symbol)}
").await?;
println!("{}", prices(&rows)[0]);`,
    subscribe: `let mut live = table.scan()
    .subscribe(Default::default()).await?;
live.next(Duration::from_millis(100)).await?;
let mut feed = table.producer("feed").await?;
feed.write(&ticks).await?;
if let Some(batch) = live.next(Duration::from_secs(10)).await? {
    println!("{}", batch.num_rows());
}
feed.flush().await?;`,
    mirror: `let mut selection = ticklake::Selection::default();
selection.from = Some(0);
let keep = ticklake::node::Keep {
    rows: Some(3), time: None,
};
let mirror = lake.client().mirror(
    table.name(), selection, keep, false,
).await?;
println!("{:?}", prices(&[mirror.rows(None)?]));
println!("{:?}", prices(&[mirror.last()?]));`,
    replay: `let settings = ticklake::node::ReplaySettings {
    batch_rows: 1, speed: Some(2.0), order: None,
};
let mut replay = lake.client().replay(
    table.name(), &Default::default(), &settings,
).await?;
while let Some(batch) = replay.next().await? {
    println!("{:?}", prices(&[batch]));
}`,
    backtest: `use ticklake::{BatchSize, Calendar, MatrixScan};

let size = times.len();
let mut scan = MatrixScan::new(Calendar::Times(times));
scan.size = BatchSize::Rows(size);
scan.fields = Some(vec!["price".into()]);

let mut batches = table.scan_matrix(scan).await?;
let batch = batches.next().await?.ok_or("no ticks")?;
let p = batch.field("price").ok_or("no prices")?;
let change = p[p.len()-1] / p[0] - 1.0;
println!("{:+.2}%", change * 100.0);`,
  };
  const live = mode === "subscribe" || mode === "mirror";
  const helper = ["query", "mirror", "replay", "sql"].includes(mode) ? `
fn prices(rows: &[RecordBatch]) -> Vec<f64> {
    rows.iter().flat_map(|batch| {
        let prices = batch.column_by_name("price").unwrap();
        prices.as_any().downcast_ref::<Float64Array>().unwrap().values().iter().copied()
    }).collect()
}
` : "";
  const program = `// Cargo.toml dependencies
// ticklake = "0.1"
${mode === "sql" ? '// ticklake-sql = "0.1"\n' : ""}// tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
use std::sync::Arc;
${mode === "subscribe" ? "use std::time::Duration;\n" : ""}use ticklake::arrow_array::{ArrayRef, Float64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use ticklake::{Lake, TableSpec};
${helper}
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let lake = Lake::open("memory://sample").await?;
    let data = vec![${values.join(", ")}];
    let times: Vec<i64> = (0..data.len()).map(|i| 1767605400000000 + i as i64 * 1_000_000).collect();
    let columns: [(&str, ArrayRef); 3] = [
        ("symbol", Arc::new(StringArray::from(vec!["${symbol}"; data.len()]))),
        ("time", Arc::new(TimestampMicrosecondArray::from(${mode === "backtest" ? "times.clone()" : "times"}))),
        ("price", Arc::new(Float64Array::from(data))),
    ];
    let ticks = RecordBatch::try_from_iter(columns)?;
    let spec = TableSpec::new(&["symbol"], &[], Some("time"));
    let table = lake.create_table("market.trades", &spec, ticks.schema().as_ref()).await?;
${mode !== "write" && mode !== "subscribe" ? "    table.write(&ticks).await?;\n" : ""}${live ? '    let node = lake.serve("demo").await?;\n' : ""}
    ${snippets[mode].replaceAll("\n", "\n    ")}
${live ? "    node.stop().await?;\n" : ""}    Ok(())
}
`;
  return { snippet: snippets[mode], program, install: "Cargo · ticklake + tokio" + (mode === "sql" ? " + ticklake-sql" : "") };
}
