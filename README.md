# Ticklake

**[Explore Ticklake](https://josephnowak.github.io/ticklake/)** &nbsp;·&nbsp; [Python and Rust quickstart](https://josephnowak.github.io/ticklake/docs.html#quickstart) &nbsp;·&nbsp; [API reference](https://josephnowak.github.io/ticklake/docs.html#api) &nbsp;·&nbsp; [Benchmarks](https://josephnowak.github.io/ticklake/benchmarks.html)

Ticklake is an open-source time-series database for backtesting, market data and live streams.
Visit the [website](https://josephnowak.github.io/ticklake/) for interactive diagrams, code examples and detailed measurements.

- **Run backtests in parallel.** Workers read history directly from S3 and write their own Parquet files. Publish a set of files to one Iceberg table in a single commit.
- **Scan a portfolio as a matrix.** Use [`iter_matrix`](https://josephnowak.github.io/ticklake/docs.html#guide-9) to read batches of dates with a consistent column per instrument. Carry observations across batches for rolling calculations.
- **Add live feeds when you need them.** [Nodes](https://josephnowak.github.io/ticklake/cluster.html) buffer recent rows, serve subscriptions and rebalance series ownership. The bucket is the only shared state.
- **Use your existing tools.** Work in Python or Rust, query with [DataFusion SQL](https://josephnowak.github.io/ticklake/docs.html#sql), or serve results over [Arrow Flight SQL](https://josephnowak.github.io/ticklake/docs.html#flight).

## Get started

This is an early release. The API and storage layout may change.

```bash
pip install ticklake      # Python
cargo add ticklake        # Rust
```

For offline reading, see the [documentation index](docs/README.md), [Rust example](crates/ticklake/README.md) and [benchmark reports](benchmarks/README.md).

## The crates

Applications add `ticklake`, and `ticklake-sql` if they want SQL. The others are their parts.

| Crate | |
|---|---|
| `ticklake` | opens a lake, runs nodes; the program `ticklake` |
| `ticklake-sql` | SQL with DataFusion, and a server for Arrow Flight SQL |
| `ticklake-node` | nodes, scheduler, producers, subscriptions |
| `ticklake-table` | tables of series, bars, matrices |
| `ticklake-iceberg` | the Iceberg catalog and commits on an object store |
| `ticklake-finance` | joins by time, sessions, splits, order books |
| `ticklake-gateway` | HTTP: line protocol of InfluxDB, metrics |
| `ticklake-store`, `ticklake-s3`, `ticklake-control`, `ticklake-core` | object stores, leases, placement |
| `ticklake-py`, `ticklake-sim`, `ticklake-conformance` | the Python package, the simulator and test data. Not for crates.io |

## Development

```bash
cargo test --workspace
cargo run --release -p ticklake-sim -- cluster --seeds 20    # a cluster that fails in simulated time
```

[AGENTS.md](AGENTS.md) has the rules, and [docs/release.md](docs/release.md) says how to publish.

## License

Apache License 2.0. See [LICENSE](LICENSE).
