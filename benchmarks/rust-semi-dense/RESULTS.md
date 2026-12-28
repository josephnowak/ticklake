# Large indexes, semi-dense files, and Vortex

2026-12-28, m6i.2xlarge (8 vCPU, 30 GB). The weights of an index: 3,780 weekdays (more than 14 years) x 34,000 securities. A security is
a member over one interval of 10 to 90% of the days, and has a weight on each of them: 64.1 M weights. Partitions by index and
year (15 for each index), one file in each. Every first read of a kind was compared with what was written.

```bash
cargo run --release -- indexes s3://bucket/testing/<run-id> 100
ROUNDED=1 ROUNDS=3 cargo run --release -- formats /directory
```

*Semi-dense* files have a row for every day of the year for each security that has any weight in it. `scan_matrix(...,
semi_dense=True)` then computes where a value goes, and does not decode the keys and days of all rows. *Ordinary* is the same
file, read without saying so.

## Many indexes in one table, on S3 Express

Seconds, middle of five. "First" opens the table as a new process does. "Again" has read its manifests before.

| Read of one index | 1 index in the table, first / again | 100 indexes, first / again | 100 indexes, semi-dense |
|---|---:|---:|---:|
| all of it (1 GB of matrix) | 0.69 / 0.74 | 0.92 / 0.69 | 0.76 / 0.69 |
| a year of all securities | 0.12 / 0.11 | 0.24 / 0.11 | 0.25 / 0.12 |
| a day of all securities | 0.14 / 0.12 | 0.26 / 0.12 | 0.28 / 0.15 |
| 500 securities, all days | 0.44 / 0.45 | 0.78 / 0.42 | 0.66 / 0.59 |
| 50 securities, all days | 0.30 / 0.28 | 0.41 / 0.28 | 0.31 / 0.19 |
| 1 security, all days | 0.07 / 0.04 | 0.19 / 0.05 | 0.26 / 0.13 |

| Write | |
|---|---:|
| the first index, 0.5 GB in one commit | 2.0 s |
| the 10th | 2.2 s |
| the 100th | 4.4 s |
| all 100, one after another: 1,500 files, 50 GB | 347 s |
| one more day of an index, a commit of its own | 0.09 s |

* **Other indexes in the table cost a read about 0.1 to 0.35 s once**, and then nothing that these numbers show.
* 8 indexes read at once took 4.9 s, 0.62 s each: one read uses the whole machine already.
* Writes became slower with the number of indexes. The probable reason is the list of series, which has 34,000 rows more for each
  index and is read again before each write. This was not measured by itself.
* On S3, semi-dense is hardly faster, and slower for few securities: it first asks for the days and the names in each file, which are
  two more round trips.

## Parquet and Vortex 0.99 on a disk

One index. Seconds from the disk (about 130 MB/s) / with the files in the memory of the system. Middle of three. Vortex has the same
rows in one file for each year, without snapshots or commits, and its reader does the same as that of Ticklake.

Weights that nothing compresses:

| | Parquet, ordinary | Parquet, semi-dense | Vortex | Vortex, blocks of 64 KB |
|---|---:|---:|---:|---:|
| stored | 0.50 GB | the same | 0.58 GB | 0.59 GB |
| all of it | 3.78 / 0.47 | 3.34 / 0.39 | 3.65 / 0.19 | 3.49 / 0.22 |
| a year of all securities | 0.069 / 0.046 | 0.055 / 0.034 | 0.041 / 0.024 | 0.051 / 0.029 |
| a day of all securities | 0.331 / 0.043 | 0.151 / 0.040 | 0.360 / 0.008 | 0.332 / 0.015 |
| 500 securities, all days | 3.51 / 0.254 | 3.53 / 0.190 | 3.81 / 0.050 | 2.04 / 0.060 |
| 50 securities, all days | 1.24 / 0.062 | 0.70 / 0.100 | 2.17 / 0.027 | 0.22 / 0.025 |
| 1 security, all days | 0.023 / 0.006 | 0.078 / 0.071 | 0.175 / 0.013 | 0.020 / 0.017 |
| 50 securities, a year | 0.077 / 0.009 | 0.014 / 0.006 | 0.101 / 0.003 | 0.009 / 0.003 |
| 20 securities, 20 days anywhere | 0.487 / 0.027 | 0.235 / 0.073 | 1.075 / 0.017 | 0.095 / 0.017 |

Weights with 10 digits after the point:

| | Parquet, ordinary | Parquet, semi-dense | Vortex | Vortex, blocks of 64 KB |
|---|---:|---:|---:|---:|
| stored | 0.50 GB | the same | 0.36 GB | 0.35 GB |
| all of it | 3.18 / 0.49 | 3.35 / 0.39 | 1.91 / 0.20 | 1.71 / 0.25 |
| 500 securities, all days | 3.51 / 0.245 | 3.44 / 0.180 | 2.15 / 0.044 | 1.09 / 0.055 |
| 50 securities, all days | 1.25 / 0.057 | 0.70 / 0.099 | 1.32 / 0.020 | 0.12 / 0.025 |
| 20 securities, 20 days anywhere | 0.484 / 0.028 | 0.242 / 0.073 | 0.689 / 0.014 | 0.025 / 0.019 |

* **In memory Vortex reads a whole index twice as fast as semi-dense Parquet, and 500 securities four times as fast.**
* **From a disk its default blocks are too large for few securities**: slower than Parquet in most of these. With blocks of 64 KB
  it is the fastest there.
* Vortex stores rounded weights in 30% less. Parquet with zstd level 1 does not get smaller.
* Semi-dense helps Parquet most when some securities are read from a disk. For one security it costs more than it saves, because the
  names of all securities of each file are read to find it.

Not measured: Vortex on S3, other pages and codecs of Parquet (only our defaults), and disks that are faster than the network.
