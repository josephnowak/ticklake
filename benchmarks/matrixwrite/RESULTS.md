# Dense backtest matrices: write and read-back cost, Ticklake layout vs System B

Aligned field tables per 270-date partition, sorted by (quote, date) inside a partition; only the first field file
stores quote and date. Code:
`common.py` (synthetic data, timers), `variants.py` (writers and readers), `bench.py` (one measured process),
`vm_run.sh` (VM driver), `build_src.py` and `launch.sh` (upload and Coiled launch), `aggregate.py` (medians, tables).
Raw records: `results.json`. VM logs: `logs/full2-*.log` (the reported run). `logs/superseded-sparse-bug/` holds the
first full run, which had a sparse-index bug (see "Issues found"); it is not used here.

## Setup

- Coiled, region `us-east-2`, one `m8i.xlarge` VM per variant (4 vCPU, 16 GiB, kernel
  7.0.0-1018-aws), 150 GB local disk, no S3. Software environment `py314`
  (Python 3.14.5); the benchmark venv on the VM has numpy 2.5.5, pyarrow 26.0.1, zarr 3.4.2, icechunk 2.3.1.
- Data: 5,000 dates x 34,000 quotes, 10 dense float64 variables (`v0..v9`) and one sparse variable (`w`), C-order
  in memory, seeded (`SEED = 20261213`), generated one 270-date partition and one variable at a time, so the whole
  dataset (15.2 GB raw) never sits in RAM. Each quote lives over one contiguous interval of 10-90% of the dates at a
  random start, with 2% random NaNs inside its life. Non-NaN density: 83.17M of 170M cells (49.0%) for every dense variable.
  The sparse variable `w` has 500 non-NaN quotes per date (2.5M cells), and its index membership changes by 50 quotes
  per calendar month (a fixed 500-quote set otherwise).
- Partitions: 19 partitions of 270 dates (the last one has 80 dates).
- Variants: `A` System B through its own code (one transaction, one `upsert` per partition, publish);
  `B` Ticklake aligned from a C-order source (`ravel(order="F")` copy, NaN to Arrow null, zstd Parquet);
  `BF` the same from F-ordered blocks (`asfortranarray` before the timed window, reported separately);
  `C` semi-dense aligned (per partition, the dense group keeps the quotes with any non-NaN value in the partition,
  and the sparse group keeps its own quote set); `DLOOP` quote-by-quote long tables, Python loop over the columns;
  `DVEC` the same with `np.nonzero` over the transposed block. Variant `E` (Rust, arrow-rs) was not attempted.
- Threads: 1 thread = `taskset -c 0` plus `pyarrow.set_cpu_count(1)` and `set_io_thread_count(1)`, and System B's
  `IoConfig(threads=1, write_threads=1, load_threads=1, async_concurrency=1)`; 4 threads = all four CPUs with the same
  settings at 4. NumPy's own BLAS/threads are not involved (no BLAS calls in these paths).
- Protocol: each measured step is a fresh process. Each variant was run 3 times at each thread count (write, then read
  in the same VM). Medians are reported. Before every read the page cache was dropped (`drop_caches` succeeded in all
  read runs; the VM runs as root). `os.sync()` is inside the write time for every variant.
- Timing: "wall" is the sum of the timed windows. Data generation, digests and the expected-digest file are outside the
  windows. The transposition in `B` sits inside the write window and is also reported as its own component. The
  `asfortranarray` in `BF` is outside the windows (as the brief asks) and is reported alone.
- Peak RSS: `VmHWM` is reset (`/proc/self/clear_refs`) at the start of each window and the maximum over the windows is
  kept. The synthetic partition (about 0.8 GB) is alive during every write, and the output matrix (1.36 GB per variable) is
  alive during every read, so these are included. Base RSS at the start of the windows is in `results.json` (`base_rss_mb`).
- Exactness: during the write run each variable's full float64 matrix is hashed (SHA-256 of the bytes, NaN positions
  included) and stored. Every read rebuilds the full matrix of one variable and compares its hash. `B` also checks the
  quote and date columns of every partition against the axes (outside the timer). `A` is checked the same way and also
  compares the returned axes.

## Results (full2 run, median of 3 runs; `t1` = 1 thread, `t4` = 4 threads)

### Write

| variant | threads | wall s | components inside the wall (s) | peak RSS MB | bytes on disk |
|---|---:|---:|---|---:|---:|
| A System B | 1 | 32.3 | upsert 20.9, sync 11.3, publish 0.2 | 1805 | 7.45 GB |
| A System B | 4 | 30.7 | upsert 20.1, sync 10.4, publish 0.2 | 2803 | 7.45 GB |
| B aligned, C-order | 1 | 48.0 | write 43.0 (of which transpose 5.3), sync 4.9 | 1172 | 6.88 GB |
| B aligned, C-order | 4 | 50.7 | write 42.5 (transpose 5.2), sync 7.9 | 1173 | 6.88 GB |
| BF aligned, F-order | 1 | 44.6 | write 37.7, sync 7.0 (asfortranarray 5.4, outside the wall) | 1110 | 6.88 GB |
| BF aligned, F-order | 4 | 45.2 | write 37.6, sync 7.6 (asfortranarray 5.4, outside the wall) | 1112 | 6.88 GB |
| C semi-dense | 1 | 39.4 | write 29.5 (transpose 3.4), select 0.9, sync 9.0 | 1104 | 6.72 GB |
| C semi-dense | 4 | 37.8 | write 29.4 (transpose 3.3), select 0.9, sync 7.6 | 1104 | 6.72 GB |
| DLOOP quote loop | 1 | 72.4 | write 66.5 (loop 24.7, assemble 8.1), sync 5.6 | 1339 | 6.85 GB |
| DLOOP quote loop | 4 | 72.6 | write 66.0 (loop 24.6, assemble 8.0), sync 7.0 | 1335 | 6.85 GB |
| DVEC vectorised | 1 | 58.1 | write 49.7 (nonzero 7.1, gather 10.4, assemble 0.1), sync 8.5 | 1277 | 6.85 GB |
| DVEC vectorised | 4 | 57.4 | write 50.0 (nonzero 7.1, gather 10.5, assemble 0.1), sync 7.4 | 1278 | 6.85 GB |

Raw float64 size of the 11 matrices: 15.2 GB. Non-NaN values only, compressed: 6.7 to 7.5 GB.

### Read-back (full matrix of every variable, one variable per read)

| variant | threads | total s (11 variables) | of which pivot / scatter s | peak RSS MB | verified |
|---|---:|---:|---:|---:|:---:|
| A System B reader | 1 | 43.6 | none (reader returns the matrix) | 1554 | yes, 11/11 |
| A System B reader | 4 | 42.8 | none | 1818 | yes, 11/11 |
| B aligned: reshape(Q, n).T | 1 | 45.5 | 5.8 (reshape and transposing copy) | 2085 | yes, 11/11 |
| B aligned | 4 | 45.3 | 5.8 | 2207 | yes, 11/11 |
| C semi-dense: place columns | 1 | 41.9 | 2.5 (column placement) | 2340 | yes, 11/11 |
| C semi-dense | 4 | 41.8 | 2.5 | 2384 | yes, 11/11 |
| DLOOP: scatter (quote, date, value) | 1 | 107.0 | 71.1 (searchsorted and scatter) | 1979 | yes, 11/11 |
| DLOOP | 4 | 98.3 | 67.6 | 2038 | yes, 11/11 |
| DVEC: scatter | 1 | 84.3 | 48.8 | 1975 | yes, 11/11 |
| DVEC | 4 | 78.1 | 47.8 | 2040 | yes, 11/11 |

Read time without the pivot (Parquet or icechunk read): A 43.6, B 39.7, C 39.4, DLOOP 35.9, DVEC 35.5 (1 thread).
Per variable at 1 thread, first dense variable `v0` and sparse `w`: A 4.2 s and 1.6 s; B 4.7 s and 1.2 s; C 4.5 s and 0.2 s;
DLOOP 10.4 s and 0.3 s; DVEC 8.4 s and 0.3 s.

Byte-level notes: `B`, `BF` and the 2-D equivalent of `C` store the same non-null values; the bytes differ only through the
codec (icechunk uses blosc lz4 with bitshuffle; Parquet uses zstd at the pyarrow default level).

## Observations

1. **Writing the aligned layout is not faster than System B's writer here.** At one thread, System B writes in 32.3 s
   and Ticklake aligned in 48.0 s, for the same values. System B's files are 8% bigger (7.45 GB vs 6.88 GB), because it
   uses lz4 and Parquet uses zstd. The codec is not matched, so this is a difference of the whole stack, not of the layout.
   Inside the aligned writer, most of the cost is the Arrow conversion and zstd encoding of 1.36 GB per variable (write window minus transposition, about 38 s); this was not split further.
2. **Transposition is a small cost, and the F-order path does not save it.** The C-order to F-order copy costs about
   5.3 s for 11 variables (about 11% of the aligned write). `asfortranarray` on the same blocks costs 5.4 s. The F-order
   variant (`BF`) is 3.4 s faster than the C-order one at one thread, and the gap is the transposition moved outside the
   timed window. So a producer that can write F-order saves about 5 s per run, and nothing more.
3. **Semi-dense keeps the layout and cuts the work roughly by the axis reduction.** The dense group keeps 18,311 of 34,000
   quotes per partition on average (a quote's life of 10-90% of the dates leaves most quotes alive in a partition), and the
   sparse group keeps 1,100 (500 members plus 50 turnover a month over 13 months). Write is 29.5 s vs 43.0 s (write
   window, transposition included on both sides), read is 41.9 s vs 45.5 s, and the pivot falls from 5.8 s to 2.5 s. Bytes fall only 2%
   (6.72 GB vs 6.88 GB), because the all-null rows compress to almost nothing in Parquet. The sparse variable is read in
   0.2 s instead of 1.2 s.
4. **Quote-by-quote is the slowest option on both sides.** The Python loop costs 24.7 s and the assembly 8.1 s, so `DLOOP`
   writes in 72 s (1.5x the aligned writer). Reads take 107 s, of which 71 s is the scatter into the matrix (2.3x the
   aligned read). The vectorised `DVEC` removes the loop (the nonzero and gather together cost 17.6 s) and writes in 58 s; its
   read is still 84 s, because the scatter with `searchsorted` over 83M long rows dominates. The long tables are 0.4% smaller
   than the aligned files (6.85 GB vs 6.88 GB). Long files do not save much here: the same cells are stored, and the
   sorted quote and date columns are cheap to encode (not measured separately).
5. **Reads: the aligned layout is a reshape plus one copy.** `B` builds each matrix with one transposing copy (5.8 s for
   11 variables), and the storage reader (`A`) is the fastest read at one thread (43.6 s) with no pivot at all. The
   semi-dense layout gives the fastest aligned read.
6. **Four threads changed nothing.** Every write is within 6% of its one-thread time and the dense-scatter reads improve
   by 7-8%; `B` at four threads is slightly slower. The likely reason (not measured separately): the transposition, the NaN mask and the
   scatter are single-threaded NumPy, each Parquet file has one to three columns so pyarrow cannot encode in parallel,
   and System B writes one large chunk per batch array. The parallel path that would help is column-parallel encoding
   (one file per variable is already the case, so the next step would be several files written at once).
7. **Memory.** Every writer holds the 11 synthetic blocks of one partition (about 0.8 GB), which is why all write peaks are
   1.1 to 1.3 GB, except `A` (1.8 to 2.8 GB, the icechunk and zarr buffers). Every reader holds the 1.36 GB output matrix.
   Above that, `A` uses about 0.2 GB, `B` about 0.7 GB, `DLOOP` about 0.6 GB, and `C` about 1.0 GB. The extra in `C` is not
   explained (the allocation pattern and pyarrow's pool are candidates, not measured).
8. **Run-to-run spread** was small: write wall times vary by at most 3 s across the three runs, reads by at most 2 s.

## Issues found during the run

- A sparse-index bug in the generator (`datetime64` cast of int64 day numbers, so each date was its own month) made the
  sparse membership churn daily, and inflated the semi-dense sparse axis to about 11,000 quotes. The dense data were not
  affected. The first full run (`logs/superseded-sparse-bug/`) was discarded and rerun after the fix. The fixed sparse
  axis is 1,100 quotes per partition. The fix also makes both sides of each turnover draw from the same pre-turnover state.
- The first pilot VM stalled after the upload (before the authentication fix), and was stopped. A second pilot failed on
  CRLF line endings in `vm_run.sh` (fixed). The third pilot passed and was used for the aggregator check.
- The run scripts first pointed at the scratchpad directory, which is no longer available; the upload directory was moved
  to a clean folder outside the repository.

## Not done

- Variant `E` (Rust, arrow-rs) was optional and was not attempted.
- No S3, so the results are for local disk only (the page cache was dropped before reads).
- Only `pq.write_table` defaults were used (zstd default level, default row group size). Other codec settings or row group
  sizes would change the byte and timing results and were not tested.
- Synthetic data only, with the NaN pattern described above. Real backtests may have a different density and sparsity.
