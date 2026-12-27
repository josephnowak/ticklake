# Bulk ingest: L0 Arrow IPC + compaction + one publish vs direct Parquet

Question: is "N workers write uncompressed Arrow IPC
L0 to S3, then compaction to Parquet, then one publish commit" efficient, compared with writing Parquet directly?

Run date: 2026-12-14, host clock 00:00-00:26 UTC. Coiled, region us-east-2, workers
`m8i.xlarge` (4 vCPU), scheduler `m8i.large`, S3 Express directory bucket (`use2-az1`). Driver: `bulk_host.py`
on the Jupyter host, analysis: `analyze.py`.

## Answer

* **The producer's critical path is about 2x shorter.** An L0 write takes 0.43-0.50x the time of a direct
  zstd Parquet write (0.49-0.58x against lz4) for the same data.
* **The whole path is not cheaper.** L0 plus compaction takes 1.65-1.83x the wall time of a direct zstd
  write (1.85-2.01x against lz4). Approximate cluster CPU is 1.28-1.36x the direct write. S3 traffic is about
  5x: about 144 GB transferred (57 GB L0 write, 58 GB read back by compaction, 29 GB Parquet write) against
  29 GB for the direct write.
* **The publish commit does not depend on the path.** Both paths produce the same 1520 files, so the commit
  costs the same: about 2.6 s for 1520 files, roughly linear in file count (about 1.7 ms per file).
* **Correctness holds.** Compacted output equals direct output on every checked cell and file, and the
  Iceberg read check matches the generator.

So the design is sound if the goal is to take Parquet encoding off the producer's critical path. It costs about
30% more CPU and about 1.7-2x the wall time in total, so it is not a throughput win. It pays off only if
compaction runs on capacity that would otherwise sit idle.

## Caveat: the three runs overlapped

The N=8, N=16 and N=32 runs were launched together, as the task allowed. Their stages overlapped on the same
S3 bucket (timeline below), so absolute times per N are affected by the other runs. The ratios (L0 vs direct,
compaction vs direct, L0+compaction vs direct) stay within about 0.2x of each other across N=8/16/32, so the
conclusion does not depend on the overlap. For clean absolute numbers, rerun the three N sequentially.

Stage timeline (host UTC; start-end of each stage from `run-n*.out`):

| run | workers ready | l0 | direct zstd | direct lz4 | compact zstd | compact lz4 | verify | publish |
|---|---|---|---|---|---|---|---|---|
| N=8 | 00:05:52 | 00:05:52-00:06:15 | 00:06:15-00:06:55 | 00:06:55-00:07:30 | 00:07:30-00:08:08 | 00:08:08-00:08:44 | 00:08:44-00:09:07 | 00:09:07-00:09:14 |
| N=16 | 00:05:53 | 00:05:53-00:06:04 | 00:06:04-00:06:24 | 00:06:24-00:06:42 | 00:06:42-00:07:04 | 00:07:04-00:07:24 | 00:07:24-00:07:46 | 00:07:46-00:07:53 |
| N=32 | 00:06:07 | 00:06:07-00:06:13 | 00:06:13-00:06:23 | 00:06:23-00:06:33 | 00:06:33-00:06:44 | 00:06:44-00:06:55 | 00:06:55-00:07:18 | 00:07:18-00:07:25 |

All three L0 and direct stages ran between about 00:05:52 and 00:07:30, so they shared the bucket.

## Per N (from `analyze.py` on the host)

Wall times are the slowest worker's timed section. Generation is untimed for L0 and direct writes. The
compaction stage times the read from L0, convert, encode and upload.

### N = 8 (stamp 20261214T001000Z)

| stage | wall s | objects | GB out | GB in | CPU util mean (min-max) |
|---|---|---|---|---|---|
| L0 (uncompressed Arrow IPC) | 14.9 | 1520 | 57.1 | - | 0.45 (0.43-0.51) |
| direct Parquet zstd | 32.0 | 1520 | 28.8 | - | 0.71 (0.68-0.80) |
| direct Parquet lz4 | 27.5 | 1520 | 30.3 | - | 0.68 (0.66-0.78) |
| compaction to zstd | 38.0 | 1520 | 28.9 | 57.8 | 0.59 (0.58-0.62) |
| compaction to lz4 | 35.9 | 1520 | 30.2 | 57.8 | 0.56 (0.54-0.59) |

* zstd: L0 + compaction = 52.9 s vs direct zstd 32.0 s (ratio 1.65); compaction alone 1.19x direct.
* lz4: L0 + compaction = 50.8 s vs direct lz4 27.5 s (ratio 1.85); compaction alone 1.31x direct.

### N = 16 (stamp 20261214T001001Z)

| stage | wall s | objects | GB out | GB in | CPU util mean (min-max) |
|---|---|---|---|---|---|
| L0 | 7.1 | 1520 | 57.7 | - | 0.48 (0.40-0.54) |
| direct Parquet zstd | 16.4 | 1520 | 28.9 | - | 0.75 (0.68-0.80) |
| direct Parquet lz4 | 14.5 | 1520 | 30.2 | - | 0.72 (0.65-0.78) |
| compaction to zstd | 21.2 | 1520 | 28.8 | 58.7 | 0.59 (0.56-0.63) |
| compaction to lz4 | 20.2 | 1520 | 30.3 | 58.6 | 0.57 (0.53-0.61) |

* zstd: L0 + compaction = 28.3 s vs direct zstd 16.4 s (ratio 1.73); compaction alone 1.29x direct.
* lz4: L0 + compaction = 27.3 s vs direct lz4 14.5 s (ratio 1.88); compaction alone 1.39x direct.

### N = 32 (stamp 20261214T001002Z)

| stage | wall s | objects | GB out | GB in | CPU util mean (min-max) |
|---|---|---|---|---|---|
| L0 | 4.2 | 1520 | 58.0 | - | 0.47 (0.40-0.54) |
| direct Parquet zstd | 8.4 | 1520 | 28.9 | - | 0.73 (0.66-0.80) |
| direct Parquet lz4 | 7.2 | 1520 | 30.2 | - | 0.70 (0.63-0.78) |
| compaction to zstd | 11.2 | 1520 | 28.8 | 60.0 | 0.57 (0.50-0.63) |
| compaction to lz4 | 10.3 | 1520 | 30.5 | 60.3 | 0.55 (0.50-0.60) |

* zstd: L0 + compaction = 15.4 s vs direct zstd 8.4 s (ratio 1.83); compaction alone 1.34x direct.
* lz4: L0 + compaction = 14.5 s vs direct lz4 7.2 s (ratio 2.01); compaction alone 1.42x direct.

### Summary across N (zstd unless noted)

| N | L0 write s | direct zstd s | direct lz4 s | compaction zstd s | L0+compaction vs direct zstd | (lz4) | compaction alone vs direct zstd |
|---|---|---|---|---|---|---|---|
| 8 | 14.9 | 32.0 | 27.5 | 38.0 | 1.65x | 1.85x | 1.19x |
| 16 | 7.1 | 16.4 | 14.5 | 21.2 | 1.73x | 1.88x | 1.29x |
| 32 | 4.2 | 8.4 | 7.2 | 11.2 | 1.83x | 2.01x | 1.34x |

Approximate cluster CPU (util mean x wall x N x 4 vCPU; approximate because it uses the slowest worker's wall
and the mean utilisation): L0 + compaction zstd vs direct zstd: N=8 932 vs 727 core-s (1.28x); N=16 1019 vs 787
(1.29x); N=32 1070 vs 785 (1.36x).

## Publish commit (pyiceberg 0.12.0 `add_files`, one table per curve point)

The commit runs on worker 0 with a SQLite catalog in `/tmp` and the warehouse on S3 Express. The file count is
set by the layout: 1520 files in every run, independent of N.

| files | N=8 add_files s | N=16 add_files s | N=32 add_files s |
|---|---|---|---|
| 190 | 0.5 | 0.5 | 0.5 |
| 380 | 0.8 | 0.8 | 0.9 |
| 760 | 1.4 | 1.4 | 1.5 |
| 1520 (main) | 2.7 | 2.6 | 2.6 |

Partition plan check (`part=7`): 80 files planned, 80 expected, match. Read check (field 3, part 7): 9,180,000
rows, 4,594,841 non-null both ways, sum 2313.291727 both ways, match. Read time 0.3 s.

Pyiceberg's `add_files` on S3 Express worked directly, so no conditional-PUT committer was needed. The smoke
test (`bulk_host.py smoke 20261214T000349Z`, 12 files) passed the same path first.

## Spot checks (verify stage, all runs)

* Cells matched: 40/40 for N=8, 16 and 32 (20 random cells per codec, zstd and lz4).
* Compacted equals direct on the checked cells: 40/40.
* Whole-file equality of compacted and direct output (quote, date, value, field, part): 6/6 identical per run.
* Object counts per run: L0 1520, L1 compacted 1520 per codec, L1 direct 1520 per codec.
* Data: 40 fields, 5000 dates in 19 partitions of 270 days, 34000 quotes in 2 halves, dense float64 with about
  50% NaN (live/dead pattern). 1520 objects per stage. The field-0 L0 objects also carry the quote and date columns.

## Notes

* Compaction takes its coordinates from the field-0 L0 object of each (partition, half) group. The data was
  already in (quote, date) order, so the resort count was 0 in every run.
* Stamps: 20261214T000349Z (smoke), 20261214T001000Z (N=8), 20261214T001001Z (N=16), 20261214T001002Z (N=32).
* `bulk_host.py run` catches exceptions and exits 0 after logging `FAILED`, so a run has to be checked for
  `FAILED` lines. None were present.
* The full analyzer output for this report is in `bulkingest/_analyze_out.txt`.
