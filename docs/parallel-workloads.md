# Parallel loads and distributed reads

[Documentation](README.md) / Parallel workloads

Use this pattern when a dataset is already spread over machines or each machine generates part of the output.
For a source that fits on one worker, even if it exceeds memory, start with a
[streaming bulk write](guide-python.md#5-bulk-writes).

| Responsibility | Where it runs |
| --- | --- |
| Assign source paths or scenario ranges, track completion and retry tasks | Your application or job runner |
| Encode rows, partition them and upload Parquet files | Ticklake in each worker process |
| Validate coverage and submit one list of file descriptions | Your publishing process |
| Store files, manifests and Iceberg metadata | Your S3 bucket |

Workers need access to the same lake prefix and an existing destination table.
Use a store that honors [conditional writes](how-it-works.md#5-what-is-on-the-store).
Live Ticklake nodes are optional for these jobs.

## Restore a historical archive

Suppose each trading day lives under a different archive prefix. Assign one day to each task.
A worker can produce several files. The publisher receives descriptions of those files and never
has to ingest the raw ticks.

```mermaid
flowchart TB
    A["Worker A · Jan 5"] -->|Parquet| S["S3 data files"]
    B["Worker B · Jan 6"] -->|Parquet| S
    A -. File descriptions .-> P["Publisher"]
    B -. File descriptions .-> P
    P -->|One commit| I["Iceberg snapshot"]
    I -. References .-> S
```

These Python snippets assume a shared bucket, two disjoint source prefixes with compatible schemas,
and an existing Dask client named `client`. Replace the paths with your own. The same calls work
with another job runner.

### Stage each input

```python
import pyarrow.dataset as ds
import ticklake

store = "s3://bucket/lake"
table = "market.trades"


def stage_day(path):
    worker = ticklake.connect(store)
    rows = ds.dataset(path, format="parquet")
    return worker.stage(table, rows)
```

### Check completion and publish

```python
paths = ["s3://archive/2026-01-05/", "s3://archive/2026-01-06/"]
jobs = client.map(stage_day, paths, pure=False)
groups = client.gather(jobs)
if not all(groups):
    raise ValueError("Expected files for each trading day")

files = [description for group in groups for description in group]
lake = ticklake.connect(store)
lake.publish(table, files, id="trades-2026-01-05-06-v1")
```

A failed task stops the gather. The nonempty check catches missing output for an expected trading day.
It cannot catch a missing source path or a truncated source. Compare your input list and row counts with
the archive inventory before publishing. Pass only one successful result per task.

**Append or replace?** The example appends. For a correction, `publish(..., replace=True)` replaces
every partition touched by the input files. If a month is one partition, sending two days could remove
the other days of that month. Prepare the complete month first. See [replacement conflicts](how-it-works.md#7-commits).

### Recover from an interruption

| Situation | Action |
| --- | --- |
| A worker failed before returning a list | Retry that task. Exclude its abandoned files from publication. |
| The publisher lost the response | Retry the same logical load with the same commit ID. A new ID could append it twice. |
| The partition layout changed | Stage the input again against the new layout. |
| A job runs longer than a day | Plan smaller batches in advance. Publish within a day of the first file. Each batch becomes visible separately. |
| A different run has new data | Give it a new commit ID, even when reusing the same source paths. |

Parallel workers share the source bandwidth and bucket capacity. The publisher still processes file metadata.
Commits to one table serialize. [Bulk write behavior](how-it-works.md#8-bulk-writes) and the
[benchmark report](../benchmarks/rust-questdb/RESULTS.md#history) describe different aspects of this path.
The single-writer measurement does not establish a multi-worker speedup.

## Publish a risk run

A risk application might compute losses by instrument under several thousand scenarios.
Ticklake stores inputs and results. Your application defines the model and validates the run.

1. Record the model version, input snapshots and expected scenario IDs. If inputs span multiple tables,
   choose and record a consistent set of versions in your application.
2. Assign disjoint scenario ranges to workers. Give each worker the same portfolio and market inputs.
3. Stage result rows in one table. Include a run ID, scenario ID, instrument and valuation time.
   Choose a series key that distinguishes the results you need to keep.
4. Check for missing and overlapping scenario ranges. A successful file upload alone cannot prove coverage.
5. Publish once with a stable commit ID for the run. The run ID in your rows lets analysts filter the results.
   The commit ID lets the publisher retry safely.

One commit covers **one table**. If separate tables hold losses and sensitivities, each has its own visibility boundary.

## Split a read across machines

Pin the table once before distributing the work. Each worker receives a description of its part and
reads the files directly. The following example counts rows using the same `lake`, `store`, `table`
and `client` as the archive example.

```python
def count_part(part):
    worker = ticklake.connect(store)
    return worker.read_chunk(part).num_rows


view = lake.pin(table)
parts = view.split(rows=500_000)
counts = client.gather(client.map(count_part, parts))
print(sum(counts))
```

Row counts add across independent parts. A rolling signal may need observations from the preceding part.
Use [`scan_matrix`](guide-python.md#9-matrices) for a continuous calendar or pass
the required overlap to your workers. Complete reads before their [snapshots expire](how-it-works.md#21-maintenance).

**Next** · [Live cluster setup](guide-python.md#14-run-it-on-several-machines) · [Read consistency](how-it-works.md#13-reads) · [Python call index](guide-python.md#16-which-call-do-i-need)
