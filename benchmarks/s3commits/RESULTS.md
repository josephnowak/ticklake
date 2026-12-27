# Commits on S3

Measured on S3 Express, 2026-12-13, with pyiceberg from one machine. Conditional writes behave as needed. Several processes that
commit to one table at once block each other, so Ticklake lets one process commit to a table at a time.

## S3 conditional writes

Semantics (all as the design requires):
- (a) `PutObject` with `If-None-Match: *` on an existing key: **HTTP 412 PreconditionFailed**. The body stayed `v1`. On a new key it succeeds (200).
- (b) `PutObject` with `If-Match: <etag>`: succeeds (200) with the current etag, and fails with **412** with a stale etag. The body stayed `v2` after the failed write. `If-Match` on a missing key returns 404 NoSuchKey (not 412), so a CAS on a missing key must use `If-None-Match`.

Latency, 300 sequential operations each, from the host:

| Operation | p50 ms | p99 ms | max ms |
|---|---:|---:|---:|
| Unconditional PUT (success) | 10.7 | 24.0 | 40.1 |
| `If-None-Match: *` create (success) | 8.6 | 20.0 | 185.0 |
| `If-None-Match: *` on existing key (412) | 16.3 | 142.3 | 237.3 |
| `If-Match` CAS chain (success, 0 failures) | 7.6 | 9.1 | 9.4 |

General-purpose bucket: not tested. No general-purpose bucket is documented in the repo.

Conclusion: conditional writes work on S3 Express with the expected 412 semantics. Conditional PUTs are about as fast as unconditional ones (p50 ~8 to 11 ms). The 412 path is slower at the tail (p99 142 ms), so retries cost more than successes.

## Concurrent Iceberg commits 

The committer is a pyiceberg `MetastoreCatalog` subclass. `commit_table` probes `v(N+1)` (a stale base raises `CommitFailedException`, and pyiceberg rebases and retries), stages the update with pyiceberg's own manifests, snapshot and metadata, writes `v(N+1).metadata.json` with `If-None-Match: *` (412 raises `CommitFailedException`), then updates `version-hint.text`. Each commit appends 1,000 rows.

### Committers = 1 (completed)

| Metric | Value |
|---|---:|
| Commits | 200 of 200 (0 failed, 0 retries) |
| Wall time | 34.4 s |
| Throughput | 5.8 commits/s |
| Commit latency p50 / p99 / max | 162 ms / 416 ms / 446 ms |
| Final version | v200 (equals commits) |
| Snapshots | 200 |
| Data files in final metadata, missing in S3 | 200, 0 |
| Rows: metadata, pyiceberg StaticTable scan | 200,000 and 200,000 (expected 200,000) |
| Final `metadata.json` size | 149,672 bytes |

No commit was lost.

### Committers = 4, 8, 16 (not completed)

- A first run was started for 1, 4, 8 and 16 committers. Level 1 finished. Level 4 was killed partway by a kernel restart (SIGINT to the child process group), so that run has no result. The restart was my mistake: the child was not started in its own session.
- The rerun for 4, 8 and 16 ran in its own session. After about 45 minutes, level 4 had produced no result. The log held about 1,000 pyiceberg "Commit failed due to a concurrent update, retrying" lines, with a maximum of 19 attempts on one commit. Progress was very slow, so I stopped the run (SIGTERM to the process group). Levels 8 and 16 were never started.
- Interpretation (not measured): with 4 or more committers, every commit conflicts with most others. Each attempt rewrites the full manifest list and metadata, which grows with the number of snapshots (200 snapshots after level 1). That makes retries expensive, and a 1-vCPU host adds CPU contention. The design's assumption that commits to one table are cheap under contention does not hold for this naive pyiceberg loop. A real design needs one of: per-writer commits batched into fewer, larger commits; a single fast-append per promotion cycle (section 2.7 already does this); or snapshot expiry to keep metadata small. Commit throughput at 4+ committers could not be measured here.

### DuckDB read

on `v200.metadata.json` of the level-1 table: **failed**. DuckDB 1.5.6 httpfs returned HTTP 404 on the Express object, the same failure earlier rounds saw with Polars. A DuckDB read of Express tables needs a different path (the earlier fix for Polars was the `aws_s3_express` option; the DuckDB equivalent was not tried).
