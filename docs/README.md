# Ticklake documentation

Ticklake stores live and historical time series in Apache Iceberg tables. Start with a Python process and a
local store. Add nodes when you need live feeds, or bring a pool of workers to load history and run queries.

**[Run the Python quickstart](quickstart.md)** · [Rust guide](guide-rust.md) · [DataFusion and Flight SQL](sql.md) · [Rust example](../crates/ticklake/README.md) · [Python guide](guide-python.md) · [Architecture reference](how-it-works.md)

See the [roadmap and limitations](how-it-works.md#3-what-is-missing) for planned client protocols and the semi-dense financial matrix study.

## Choose a workflow

| I want to… | Start here | Check before deploying |
| --- | --- | --- |
| Load an archive or replace trading days | [Parallel ingestion](parallel-workloads.md#restore-a-historical-archive) | [Commits and retries](how-it-works.md#7-commits) |
| Write live ticks and follow prices | [Live writes](guide-python.md#6-live-writes) and [subscriptions](guide-python.md#8-follow-live-rows) | [Durability levels](how-it-works.md#1-what-it-promises) |
| Connect machines to one bucket | [Cluster setup](guide-python.md#14-run-it-on-several-machines) | [Ownership and failover](how-it-works.md#12-the-scheduler-who-owns-what) |
| Read by key, time, SQL or Polars | [Read examples](guide-python.md#7-reads) | [How a read combines rows and files](how-it-works.md#13-reads) |
| Backtest with rolling windows | [Matrix example](guide-python.md#9-matrices) | [Memory and missing values](how-it-works.md#15-matrices-and-windows) |
| Distribute a risk run | [Scenario workers](parallel-workloads.md#publish-a-risk-run) | [Repeatable reads](parallel-workloads.md#split-a-read-across-machines) |
| Build market features | [Bars](guide-python.md#10-bars), [order books](guide-python.md#11-order-books), [joins and corporate actions](guide-python.md#12-joins-sessions-splits-and-dividends) | [Known limitations](how-it-works.md#3-what-is-missing) |

## Which machines do I need?

```mermaid
flowchart TD
    P["Live producer"] -->|Ticks| N["Ticklake nodes"]
    N -->|Parquet and manifests| S["Shared S3 bucket"]
    W["Your bulk workers"] -->|Parquet files| S
    N -->|Unpublished rows| Q["Your query process"]
    S -->|History and metadata| Q
```

- **History only.** A process can write and query the store directly. On one machine, a local directory works too.
- **Live data.** Nodes own series, buffer incoming rows and serve subscribers. One of the nodes also schedules placement.
- **Parallel jobs.** Your worker pool handles compute. The machines can stage files and read history without running live nodes.

## Operate a lake

| Topic | Reference |
| --- | --- |
| Storage | [Bucket layout](how-it-works.md#5-what-is-on-the-store) · [Table design](how-it-works.md#6-tables) · [Maintenance](how-it-works.md#21-maintenance) |
| Networking | [Access and encryption](how-it-works.md#20-access-and-encryption) · [HTTP gateway and metrics](gateway.md) · [Flight SQL](sql.md#serve-arrow-flight-sql) |
| Troubleshooting | [Python errors](guide-python.md#15-errors) · [Failure scenarios](how-it-works.md#22-what-happens-when) · [Limits and settings](how-it-works.md#23-limits-and-settings) |
| Evaluation | [Guarantees](how-it-works.md#1-what-it-promises) · [Trade-offs](how-it-works.md#2-the-main-choices) · [Benchmarks and test conditions](../benchmarks/README.md) |

Ticklake is an early release. The API and storage layout may change.
See the [repository](../README.md) for development and the [release guide](release.md) for publishing.
