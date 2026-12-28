# DataFusion and Arrow Flight SQL

## Query with DataFusion

Run SQL inside a process that can reach the lake. For backtest workers, this lets each process fetch its own Parquet data. For applications without bucket access, use [Flight SQL](#serve-arrow-flight-sql) to send results over the network.

### Start with a local query

The following example works without a bucket or nodes. For Rust use the dependencies in the [Rust guide](guide-rust.md#2-install). In Python install `ticklake`.

```python
import ticklake

lake = ticklake.connect("memory://sql-demo")
print(lake.sql("SELECT 6 * 7 AS answer").to_pylist())
```

```rust
#[tokio::main]
async fn main() -> ticklake::Result<()> {
    let lake = ticklake::Lake::open("memory://sql-demo").await?;
    let sql = ticklake_sql::Sql::new(lake);
    let (_, batches) = sql.query("SELECT 6 * 7 AS answer").await?;
    println!("{batches:?}");
    Ok(())
}
```

Expect one row with `answer` equal to 42. For a lake with existing tables, use its actual store URL. Each statement captures a view of each table at the start. DDL, DML and `SET` are refused. Create tables and write data through the native API.

### Stream a result

After creating `market.trades` in the tables guide, use this query in the same process. In Rust, insert it inside async main with the existing `lake`. It returns one row per distinct price with its trade count. Add `ORDER BY` when output order matters.

```python
statement = """
SELECT price, count(*) AS trades
FROM market.trades
WHERE price IS NOT NULL
GROUP BY price ORDER BY price
"""
with lake.sql_reader(statement, memory_bytes=256 << 20) as reader:
    for batch in reader:
        print(batch.num_rows)
```

```rust
use futures_util::TryStreamExt;
let sql = ticklake_sql::Sql::new(lake.clone()).with_memory(256 << 20)?;
let statement = "SELECT price, count(*) AS trades FROM market.trades
                 WHERE price IS NOT NULL GROUP BY price ORDER BY price";
let (schema, mut stream) = sql.stream(statement).await?;
while let Some(batch) = stream.try_next().await? {
    println!("{}", batch.num_rows());
}
```

The example gives DataFusion a 256 MiB budget for memory-managed operations. Sorts, joins and groups can spill to temporary storage. Leave room for Arrow batches and the application. Collecting all batches still requires memory for the whole answer.

### Reduce the scan

Filter on key, cluster and time columns so Ticklake can prune files and owners. Select only the columns you need. The query process reads published data directly and requests unpublished rows from the relevant nodes. See the [read sequence](how-it-works.md#13-reads).

## Serve Arrow Flight SQL

Flight SQL exposes the read-only DataFusion engine to remote clients. The server needs access to the store and live owners. Each client receives Arrow batches over gRPC. Shared servers carry the result traffic for all their clients. For many independent, wide scans consider [distributed reads](parallel-workloads.md#split-a-read-across-machines).

```mermaid
sequenceDiagram
    participant C as Client
    participant F as Flight SQL server
    participant N as Live owners
    participant S as Store
    C->>F: Request statement
    F-->>C: Schema and ticket
    C->>F: DoGet with ticket
    F->>N: Request live tail
    N-->>F: Unpublished rows and references
    F->>S: Read selected Parquet data
    S-->>F: File contents
    F-->>C: Stream Arrow record batches
```

### Start a server

The standalone command runs against an existing lake. Replace the store URL and configure the server's AWS credentials.

```bash
cargo install ticklake-sql
ticklake-sql --store s3://bucket/lake --bind 127.0.0.1:32010 --memory-mb 256
```

Alternatively embed a local server. Run only one server on that port. The in-memory examples support the client smoke test below. Keep the context or Rust handle alive while clients connect.

```python
import ticklake

lake = ticklake.connect("memory://flight-demo")
with lake.serve_sql(bind="127.0.0.1:32010") as server:
    print(server.address)
    input("Press Enter to stop serving")
```

```rust
#[tokio::main]
async fn main() -> ticklake::Result<()> {
    let lake = ticklake::Lake::open("memory://flight-demo").await?;
    let sql = ticklake_sql::Sql::new(lake).with_memory(256 << 20)?;
    let server = ticklake_sql::serve_flight(sql, "127.0.0.1:32010", None, None).await?;
    println!("{}", server.address);
    std::future::pending::<()>().await;
    Ok(())
}
```

### Connect from another process

Python clients can install `adbc-driver-flightsql` and `pyarrow`. Rust clients need `arrow-flight` 58.4 with the `flight-sql` feature, `tonic` 0.14, `futures-util` 0.3 and Tokio with macros and the multithreaded runtime.

```python
import adbc_driver_flightsql.dbapi as db

with db.connect("grpc://127.0.0.1:32010", autocommit=True) as conn:
    with conn.cursor() as cursor:
        cursor.execute("SELECT 1 AS connected")
        for batch in cursor.fetch_record_batch():
            print(batch.to_pylist())
```

```rust
use arrow_flight::sql::client::FlightSqlServiceClient;
use futures_util::TryStreamExt;
use tonic::transport::Endpoint;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let channel = Endpoint::from_static("http://127.0.0.1:32010").connect().await?;
    let mut client = FlightSqlServiceClient::new(channel);
    let info = client.execute("SELECT 1 AS connected".into(), None).await?;
    for endpoint in info.endpoint {
        let mut rows = client.do_get(endpoint.ticket.ok_or("no ticket")?).await?;
        while let Some(batch) = rows.try_next().await? {
            println!("{batch:?}");
        }
    }
    Ok(())
}
```

Expect one row containing 1. Then substitute a query against a table in the server's lake. Each statement ticket can be consumed once. Reissue the statement if a ticket has already been used. Prepared statements with bound parameters are unsupported.

### Connect beyond localhost

A non-loopback listener requires a token. Configure `TICKLAKE_TOKEN` for the standalone server and pass `--certificate cert.pem --key key.pem` for TLS. Embedded servers take a token and a pair of PEM byte buffers. Configure the client to trust the certificate and send the bearer token. The local examples above use plaintext loopback only.

| Symptom | Check |
| --- | --- |
| Connection refused | Check bind address, port and server lifetime. |
| Unauthenticated | Match the bearer token on every request. |
| Table missing | Check the server's store prefix and namespace. Separate in-memory stores do not share tables. |
| Query fails during a sort | Check the memory budget and free temporary space. |
