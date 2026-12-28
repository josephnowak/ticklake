# Ticklake

Live and historical time series on an object store, in Apache Iceberg tables.

* **History** goes straight to S3 and back. It needs no server.
* **Live rows** go to one or more nodes. Readers see them at once, and nodes write them to S3 as files of the table.
* **S3 is all that machines share**: no broker, no database and no catalog service.
* **For market data**: bars, order books, as-of joins, dense matrices for backtests, SQL.

It is written in Rust, with a Python package on top. This is an early version: the API and what is stored can still
change.

```bash
pip install ticklake      # Python
cargo add ticklake        # Rust
```

| Start here | |
|---|---|
| [Ticklake website](https://josephnowak.github.io/ticklake/) | interactive examples, [API reference](https://josephnowak.github.io/ticklake/docs.html#api) and [benchmarks](https://josephnowak.github.io/ticklake/benchmarks.html) |
| [Documentation](docs/README.md) | choose a workflow, find an API or troubleshoot a deployment |
| [Python quickstart](docs/quickstart.md) | publish two batches and run a rolling calculation without a cluster |
| [Rust example](crates/ticklake/README.md) | the crate `ticklake`, which is what an application adds |
| [Guide](docs/guide-python.md) | every feature, in Python |
| [Parallel workloads](docs/parallel-workloads.md) | restore historical data, publish risk results and split reads across machines |
| [How it works](docs/how-it-works.md) | guarantees, failures, settings, and what is missing |
| [Benchmarks](benchmarks/README.md) | measurements, also [against QuestDB](benchmarks/rust-questdb/RESULTS.md) |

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
