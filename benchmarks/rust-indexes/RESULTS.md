# Many large indexes in one table, and Parquet next to Vortex

2026-12-28, m6i.2xlarge (8 vCPU, 30 GB). The weights of an index: 3,780 weekdays (more than 14 years) x 34,000 securities. A security is
a member over one interval of 10 to 90% of the days, and has a weight on each of them: 64.1 M weights. Partitions by index and
year (15 for each index), one file in each. The first read of each kind was compared with what was written.

```bash
cargo run --release -- indexes s3://bucket/testing/<run-id> 100
ROUNDED=1 cargo run --release -- formats s3://bucket/testing/<run-id>     # or a directory
```

**Every read is from S3 or from the disk.** Before each one from the disk the system is told to forget the files.

## Many indexes in one table, on S3 Express

Seconds to read one index, each time with a table that was just opened. Middle of five.

| | 1 index in the table | 100 indexes | 100 indexes, before the change |
|---|---:|---:|---:|
| all of it (1 GB of matrix) | 0.64 | 0.64 | 0.83 |
| a year of all securities | 0.13 | 0.14 | 0.27 |
| a day of all securities | 0.13 | 0.13 | 0.27 |
| 500 securities, all days | 0.55 | 0.45 | 0.63 |
| 50 securities, all days | 0.29 | 0.35 | 0.42 |
| 1 security, all days | 0.05 | 0.05 | 0.19 |
| 50 securities, a year | 0.06 | 0.06 | 0.19 |
| 50 securities, a day | 0.05 | 0.06 | 0.19 |
| 20 securities, 20 days anywhere | 0.09 | 0.29 | 0.39 |

| Write | Now | Before |
|---|---:|---:|
| the first index, 0.5 GB in one commit | 2.2 s | 2.1 s |
| the last ten of 100, middle | 2.0 s | 4.4 s |
| all 100, one after another: 1,500 files, 50 GB | 203 s | 341 s |
| one more day of an index, a commit of its own | 0.10 s | 0.09 s |

**The change:** a write read the list of all series (3.4 M) to see which of its 34,000 are new. Now it reads only what the list has of
its index. And a scan read the manifests of all indexes. Now their partitions say which ones it needs
([how it works](../../docs/how-it-works.md#many-indexes-in-one-table)).

8 indexes read at once took 5.2 s, 0.65 s each: one read uses the whole machine already.

Single requests to S3 sometimes take 0.2 s longer, and the middle of five does not always hide that: the 0.29 s in the last line of the
first table is likely such a case, as the same read of a table with one index took 0.09 s in this run and 0.28 s in the run before the change.

## Parquet and Vortex 0.99

Would another file format read a matrix faster? One index, whose files are *semi-dense*: a row for every day of the year for each
security that has any weight in it. So the place of a value can be computed, without decoding the keys and days of all rows.

* **Parquet, ordinary**: `iter_matrix`, which decodes them.
* **Parquet, semi-dense**: a reader that computes the places.
* **Vortex**: the same rows and the same way to read them, in one Vortex file for each year. It has no snapshots, so its times lack
  what Ticklake needs to open a table and to find its files.

**Ticklake has neither semi-dense files nor Vortex.** Semi-dense Parquet gained too little, and Iceberg has no Vortex files yet. The code
of that reader is in [#16](https://github.com/josephnowak/ticklake/pull/16). `formats` here measures ordinary files of `write_matrix`, and Vortex.

Weights that nothing compresses. Parquet takes 0.50 GB, Vortex 0.58, and 0.59 with blocks of 64 KB.

| Seconds from S3, middle of five | Parquet, ordinary | Parquet, semi-dense | Vortex | Vortex, 64 KB |
|---|---:|---:|---:|---:|
| all of it | 0.67 | 0.64 | 0.63 | 0.54 |
| a year of all securities | 0.110 | 0.120 | 0.126 | 0.135 |
| a day of all securities | 0.127 | 0.154 | 0.126 | 0.142 |
| 500 securities, all days | 0.43 | 0.57 | 0.52 | 0.38 |
| 50 securities, all days | 0.28 | 0.20 | 0.26 | 0.28 |
| 1 security, all days | 0.050 | 0.132 | 0.035 | 0.036 |
| 50 securities, a year | 0.061 | 0.070 | 0.051 | 0.041 |
| 50 securities, a day | 0.055 | 0.092 | 0.062 | 0.035 |
| 20 securities, 20 days anywhere | 0.090 | 0.142 | 0.123 | 0.049 |

| Seconds from the disk (about 130 MB/s), middle of three | Parquet, ordinary | Parquet, semi-dense | Vortex | Vortex, 64 KB |
|---|---:|---:|---:|---:|
| all of it | 3.77 | 3.74 | 3.87 | 3.79 |
| a year of all securities | 0.064 | 0.092 | 0.158 | 0.135 |
| a day of all securities | 0.378 | 0.375 | 0.368 | 0.362 |
| 500 securities, all days | 3.75 | 3.65 | 3.87 | 2.08 |
| 50 securities, all days | 1.31 | 0.80 | 2.01 | 0.09 |
| 1 security, all days | 0.055 | 0.081 | 0.207 | 0.038 |
| 50 securities, a year | 0.087 | 0.031 | 0.104 | 0.010 |
| 50 securities, a day | 0.097 | 0.072 | 0.201 | 0.019 |
| 20 securities, 20 days anywhere | 0.51 | 0.31 | 1.08 | 0.11 |

Weights with 10 digits after the point. Parquet takes 0.50 GB, Vortex 0.36, and 0.35 with blocks of 64 KB.

| Seconds | S3: Parquet, ordinary | semi-dense | Vortex | 64 KB | Disk: Parquet, ordinary | semi-dense | Vortex | 64 KB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| all of it | 0.65 | 0.71 | 0.34 | 0.40 | 3.71 | 3.58 | 2.12 | 1.85 |
| a year of all securities | 0.112 | 0.123 | 0.129 | 0.125 | 0.107 | 0.059 | 0.131 | 0.107 |
| a day of all securities | 0.129 | 0.156 | 0.129 | 0.141 | 0.372 | 0.382 | 0.179 | 0.172 |
| 500 securities, all days | 0.52 | 0.52 | 0.25 | 0.24 | 3.77 | 3.48 | 2.00 | 1.14 |
| 50 securities, all days | 0.28 | 0.37 | 0.15 | 0.28 | 1.30 | 0.81 | 1.39 | 0.15 |
| 1 security, all days | 0.051 | 0.130 | 0.030 | 0.035 | 0.055 | 0.081 | 0.162 | 0.036 |
| 50 securities, a year | 0.061 | 0.069 | 0.050 | 0.041 | 0.062 | 0.031 | 0.093 | 0.009 |
| 50 securities, a day | 0.052 | 0.096 | 0.065 | 0.049 | 0.097 | 0.074 | 0.118 | 0.013 |
| 20 securities, 20 days anywhere | 0.28 | 0.14 | 0.09 | 0.07 | 0.51 | 0.32 | 0.70 | 0.07 |

* **Few securities from the disk are what Vortex with blocks of 64 KB is best at**: 3 to 10 times faster than semi-dense Parquet for 20
  or 50 securities. With its usual blocks it is slower than Parquet in most of these.
* **On S3 the difference is small**, because a request takes longer than what it saves. Vortex reads twice as fast there when the weights
  are rounded and much is read, because its files are smaller and it decodes faster.
* **Semi-dense Parquet** needs about 60% of the time of ordinary Parquet for 20 or 50 securities from the disk. On S3 it is mostly not faster,
  and slower for one security: each file is asked first for its days and the names of its securities.

Reads of the same kind differed by up to 0.2 s on S3 between runs. Not measured: a fast local disk (NVMe), and other pages and codecs of
Parquet than our defaults.
