# ticklake-sql

SQL over a [Ticklake](https://crates.io/crates/ticklake) lake with DataFusion, also for the rows that are not in Iceberg yet, and a
server for Arrow Flight SQL (ADBC and JDBC).

```rust,no_run
# async fn example() -> ticklake::Result<()> {
let lake = ticklake::Lake::open("s3://bucket/lake").await?;
let sql = ticklake_sql::Sql::new(lake);
let (schema, rows) = sql.query("SELECT symbol, max(price) FROM market.trades GROUP BY symbol").await?;
# Ok(())
# }
```

```bash
cargo install ticklake-sql
ticklake-sql --store s3://bucket/lake
```

## License

Apache License 2.0
