# Matrices in Rust: results

`run.sh`, 2026-12-25. Each series lives over 10 to 90% of
the dates and 2% of its values are missing, so about half of the cells have a value. "Random" values are doubles
that nothing compresses. "Prices" are `decimal(18, 2)` that move by cents. Rates count all cells as float64, with
the empty ones. Zstd level 1, partitions by year, one write for each 270 dates, one file or more for each write
and year.

## 5,000 dates x 34,000 series x 10 fields (13.6 GB), Coiled m8i.xlarge (4 vCPU, 16 GiB), files in memory

| | Random, 4 cores | Prices, 4 cores | Random, 1 core |
|---|---:|---:|---:|
| Write | 13.6 s | 13.4 s | 24.9 s |
| Read, one whole field at a time | 7.8 s | 5.5 s | 19.6 s |
| `scan_window`, all fields, 4,751 windows of 250 dates | 11.1 s | 8.2 s | 23.5 s |
| Read 50 series, all fields | 1.1 s | 0.7 s | 3.2 s |
| Stored | 6.34 GB | 0.99 GB | 6.34 GB |

The columns for the series and the date take 7.3 MB of the 6.34 GB (0.1%).

**On the disk of that machine** the write took 61 s and the reads of whole fields 47 s, with 1 or 4 cores alike:
about 125 MB/s, which is the disk and not the code.

## 1,250 dates x 34,000 series x 10 fields (3.4 GB), Jupyter host m6i.2xlarge (8 vCPU)

| | Memory, random | S3 Express, random | S3 Express, prices |
|---|---:|---:|---:|
| Write, with the commit | 3.3 s | 6.8 s | 5.5 s |
| Read, one whole field at a time | 1.8 s | 3.0 s | 1.9 s |
| `scan_window`, all fields | 2.9 s | 3.6 s | 2.4 s |
| Read 50 series, all fields | 0.3 s | 1.1 s | 0.6 s |

The run with prices on S3 compared every value with what was written.

## What made the difference

| Change | Before | After |
|---|---:|---:|
| Encode row groups on all cores, and not files; no dictionary for values that are mostly different (and no MD5 of each file in the store of the measurement) | write 9.8 s | 3.4 s |
| Clear the grids on all cores | read 2.7 s, scan 4.1 s | 1.8 s, 2.9 s |
