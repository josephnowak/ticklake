# Bulk writes from a Dask cluster

`dask_load.py`, 2026-12-27. 1 to 16 workers of Dask on m8i.xlarge (4 vCPU, 16 GiB), and the table on S3 Express in the same zone.
**Every worker makes 100 million ticks** (key, time, price, size, exchange: 36 bytes each) and stages them, so 16 workers write 1.6
billion rows. Then one process publishes the files of all in one commit. The time is from the start of the first worker to the end
of the commit, and includes making the rows (3 s of one core for each 100 million). One run each. After each run a count found every
row once.

| Workers | Same day, own keys | Same day, same keys | A day each | Same day, 16 tasks per worker |
|---:|---:|---:|---:|---:|
| 1 | 7.7 | 8.1 | 7.8 | 11.1 |
| 2 | 15.5 | 15.9 | 15.7 | 21.5 |
| 4 | 27.9 | 29.8 | 30.4 | 37.2 |
| 8 | 56.2 | 60.7 | 59.2 | 72.6 |
| 16 | **112.9** | **119.4** | **117.4** | **133.1** |

Million rows per second. For 16 workers that is 12 to 14 s.

* **The speed grows with the machines**, also if all write the same partition. They share nothing until the commit, which takes 0.2 s,
  and 2 s for 256 tasks with 1.3 million new keys.
* **Several tasks at once use a worker better than one large one**: 4 at a time on 4 cores. With 2 GB for each, a worker used 2 GB in
  all, and with one task of 6 GB it used 6.
* **How the rows are divided matters for reads.** To read all rows of one key took 140 ms if one worker had the key (20,000 rows in one
  file), and 314 ms if all 16 had it (319,000 rows in 16 of the files), before any compaction.

## What this found

Each worker added its new keys to the list of series by itself. That was no problem for 16 tasks, but 256 of them came in each
other's way: 16 workers reached 81.7 million rows per second, and not 133.1, and left 6,900 objects behind and not 530. Now a worker
only writes its keys to a file, and `publish` adds all of them at once.

Not measured: more than 16 workers, S3 Standard, larger machines, tables with unique rows, and sources that must be read and decoded
first.
