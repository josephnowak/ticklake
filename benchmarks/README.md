# Benchmarks

Every folder has a `RESULTS.md` with the date, the machines, the numbers and what was not measured. "S3" is S3 Express in the zone of
the machines, unless a report says otherwise. Raw outputs and data are not kept.

## Ticklake

| What | Folder |
|---|---|
| Live rows, bulk writes and reads next to QuestDB, and a cluster whose nodes die | [rust-questdb](rust-questdb/RESULTS.md), [versions before](rust-questdb/HISTORY.md) |
| Bulk writes from a Dask cluster: 1 to 16 machines | [rust-dask](rust-dask/RESULTS.md) |
| Matrices: write and scan | [rust-matrix](rust-matrix/RESULTS.md) |
| 100 indexes of 34,000 securities in one table, and Parquet next to Vortex | [rust-indexes](rust-indexes/RESULTS.md) |
| Folding rows into bars | [rust-bars](rust-bars/RESULTS.md) |
| How many mirrors and subscribers a node can serve | [rust-mirrors](rust-mirrors/RESULTS.md) |
| Memory and time of queries | [rust-scan](rust-scan/RESULTS.md) |
| TCP, ZeroMQ and QUIC between machines | [rust-transport](rust-transport/RESULTS.md) |
| Live rows in one process, and memory of a node | [rust-ingest](rust-ingest/RESULTS.md) |
| Ways to keep unpublished rows in memory | [rust-memory](rust-memory/RESULTS.md) |
| How long it compiles | [rust-build](rust-build/RESULTS.md) |

## S3 and Parquet

Measured with scripts in Python that are not kept.

| What | Folder |
|---|---|
| Conditional writes and concurrent commits | [s3commits](s3commits/RESULTS.md) |
| What reading and decoding costs in CPU | [s3decode](s3decode/RESULTS.md) |
| Writing and reading matrices | [matrixwrite](matrixwrite/RESULTS.md) |
| Files written twice against files written once | [bulkingest](bulkingest/RESULTS.md) |
