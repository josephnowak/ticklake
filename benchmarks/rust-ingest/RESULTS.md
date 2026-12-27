# Live rows in Rust: first numbers

`cargo test --release -p ticklake --test cluster ingest_speed -- --ignored --nocapture`, 2026-12-26, on the Jupyter host
(m6i.2xlarge, 8 vCPU). Producer, node and subscriber are in one process and talk over TCP and TLS on loopback. One producer
sends one batch after another and waits for each. A row is an underlying, an option, a time and a number. With `TICKLAKE_LAKE`
the same runs on S3.

| | Directory | S3 Express |
|---|---:|---:|
| 1 row per batch, received | 10,300 rows/s | 11,300 rows/s |
| 100 rows per batch, received | 382,000 rows/s | 364,000 rows/s |
| 10,000 rows per batch, received | 1,159,000 rows/s | 1,140,000 rows/s |
| 10,000 rows per batch, until all are in the store | 782,000 rows/s | 763,000 rows/s |
| A batch of 1 row (p50 / p99) | 0.10 / 0.14 ms | 0.09 / 0.13 ms |
| From a producer to a subscriber (p50 / p99) | 1.3 / 1.4 ms | 1.3 / 1.5 ms |
| Read one series of 40, 10 M rows in the table (p50) | 775 ms | 835 ms |

This is a baseline and not a result. What is known to cost: a producer has one batch on its way, the node looks for a series by going through all rows in its memory,
and each batch is checked, converted and copied more than once. The read was measured before nodes left out rows that
Iceberg has.
