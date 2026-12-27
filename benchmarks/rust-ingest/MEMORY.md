# The live path with many keys

`cargo run --release -p ticklake --example memory -- 5000 4`, 2026-12-26, on the build server (8 cores). Producers, node and
receivers are in **one process** and talk over TCP and TLS on loopback, so they share the cores. A row is an option, its
underlying, a time, a price and a size, 5,000 keys in no order. The lake is a local directory. One run each.

| | Before | After |
|---|---:|---:|
| A row from a producer to the node (p50 / p99) | 0.109 / 0.175 ms | 0.091 / 0.126 ms |
| A row from a producer to a receiver | 1.285 / 1.501 ms | 0.172 / 0.217 ms |
| 1 producer, batches of 100 rows | 0.26 M rows/s | 0.97 M rows/s |
| 1 producer, batches of 10,000 | 0.51 M rows/s | 3.95 M rows/s |
| 4 producers, batches of 10,000 | 2.41 M rows/s | 5.41 M rows/s |
| The same, until all is in the store | 0.61 M rows/s | 4.68 M rows/s |
| 1 producer and 4 receivers of everything: out | 1.63 M rows/s | 10.14 M rows/s |
| A segment of 1 M rows | 616 ms | 118 ms |

Before this there was no question to the memory alone. With 3.5 GB of rows in it (p50 / p99):

| | |
|---|---:|
| The last row of one key | 0.14 / 0.20 ms |
| The last row of each of the 5,000 keys | 0.86 / 1.21 ms |
| All rows of one key in memory | 3.2 / 4.4 ms |

The segment "before" was timed in between, after its sort and its encoder had changed already; 461 of the 616 ms were the
splitter of `iceberg-rust`, which makes a value for each row.

What it was: a key built for every row, several times on its way. A timer of no time at all, which takes a millisecond.
Sizes that counted the memory of a message once for each column, so a node thought that it was full.

What limits it now: a producer has one batch on its way at a time. Producers and receivers were on
the same cores.
