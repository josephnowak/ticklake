# How a node keeps the rows that are not published yet

2026-12-30. `rust-memory` in this folder, all in Rust, on m8i.4xlarge (16 vCPU, Xeon 6975P-C) in us-east-2, one machine for each part.
This is about the memory of a node, so
nothing here reads from disk or S3. What it costs to write a segment to S3 has a section of its own, from another machine.

**Since this was measured a node keeps its rows like `keys/row/each`.** "Today" below is the list of batches that it had before. The node itself,
before and after, is in [rust-questdb](../rust-questdb/HISTORY.md).

## What comes out

* **A structure for each key, with whole rows in it (`keys/row`), costs the least in total and is by far the fastest to read.** With 5,000 keys and
  batches of 100, a row costs 22 ns to add and 14 ns to publish, and 3 and 65 ns in a list of batches, which is what a node has
  today. One key takes 5 µs instead of 5 ms.
* **The list of batches is only best at adding**, and needs 437 bytes per row with batches of 10, instead of 57. The real node counts 54
  of them and grows by 339, so its limit of memory does not hold with tiny batches.
* **Joining or sorting batches in the background is not worth it.** With batches of 100 or less it costs more than `keys/row`
  when rows are added. With larger ones joining costs less (11 instead of 19 ns), but publishing takes that back three times, and reads are slower.
* **One structure with a chain of rows for each key (`one`) needs the least memory** and adds fast, but reads and publishes slower than
  `keys/row`. With 100 keys its chains are long, and a key takes 1.4 ms.
* **More locks do not help before the lookup of keys is faster.** With 16 of them, 8 producers add 42 M rows/s of mixed keys instead of 28. But as soon as all look up
  their keys in one shared index, every layout ends at 8 to 17 M rows/s with 8 producers of mixed keys.
* **Until all is on S3, segments that overlap matter most, and rows by key come second.** One segment after the other, as a node does today, makes
  4.1 M rows/s durable. Four at once make 7.7, and 9.4 with rows by key.
* **New keys are expensive one at a time**: 53 to 71 ms for each batch with one, on the disk of this machine, because each is a commit to the
  list of series.

## The ways to do it

| Name | |
|---|---|
| `batches` | a list of the batches as they came, each with an index of its keys once somebody asks. A node does this today |
| `batches+join` | 64 batches become one, 64 of those become one again |
| `batches+sort` | the same, sorted by key |
| `one` | blocks of 65,536 rows, and for each key a chain through its rows |
| `keys/column`, `keys/row` | blocks for each key that grow, by column or with whole rows |
| `keys/row/16` | the same in 16 groups of keys, each with its own lock |

A row is a key, a time and four numbers of 64 bits. Some keys have many more rows than others. All ways must give the same rows,
or the program stops.

## One thread

2 M rows, fewer with batches of 1 and 10. Times are the mean of two runs on two machines, with the ways in opposite order. With 5,000 and more keys the two
runs differ by less than 1.5 times in 98 % of the times to add, publish and read a key, and by 2 times at most: small differences mean nothing. "End of it" is only its newest rows.

**5,000 keys, batches of 100**

| Layout | Append, ns/row | Publish, ns/row | One key, µs | Busiest key, µs | One key, end of it, µs | 100 keys, µs | Last of 100 keys, µs | Bytes/row | Peak at publish |
|---|---|---|---|---|---|---|---|---|---|
| `batches` | 3.3 | 64.8 | 5,160 | 5,972 | 5,101 | 6,995 | 2,887 | 95.0 | 229 |
| `batches+join` | 26.6 | 56.5 | 50.8 | 638 | 31.5 | 1,567 | 19.0 | 62.4 | 195 |
| `batches+sort` | 43.6 | 47.0 | 37.0 | 331 | 28.1 | 997 | 19.9 | 59.5 | 192 |
| `one` | 9.0 | 49.2 | 59.6 | 1,637 | 19.3 | 3,088 | 2.7 | 48.8 | 126 |
| `keys/column` | 40.6 | 13.7 | 5.1 | 151 | 1.6 | 401 | 3.7 | 57.3 | 122 |
| `keys/row` | 21.8 | 13.9 | 4.6 | 154 | 1.5 | 398 | 3.4 | 56.8 | 122 |
| `keys/row/16` | 42.0 | 19.1 | 4.6 | 149 | 1.6 | 401 | 3.3 | 56.8 | 122 |

**5,000 keys, batches of 10**

| Layout | Append, ns/row | Publish, ns/row | One key, µs | Busiest key, µs | One key, end of it, µs | 100 keys, µs | Last of 100 keys, µs | Bytes/row | Peak at publish |
|---|---|---|---|---|---|---|---|---|---|
| `batches` | 21.5 | 106 | 9,004 | 9,348 | 8,925 | 9,571 | 7,146 | 437 | 588 |
| `batches+join` | 98.1 | 42.3 | 21.5 | 154 | 13.3 | 420 | 12.7 | 64.9 | 196 |
| `batches+sort` | 131 | 34.6 | 15.3 | 73.7 | 9.6 | 317 | 13.3 | 63.1 | 194 |
| `one` | 30.7 | 31.3 | 11.0 | 400 | 4.6 | 564 | 2.6 | 50.6 | 128 |
| `keys/column` | 70.8 | 9.3 | 3.2 | 26.8 | 1.2 | 54.4 | 3.6 | 59.2 | 124 |
| `keys/row` | 45.6 | 10.0 | 3.1 | 34.9 | 1.1 | 57.9 | 3.3 | 57.4 | 122 |
| `keys/row/16` | 86.9 | 10.7 | 3.1 | 34.8 | 1.2 | 57.9 | 3.3 | 57.4 | 122 |

**5,000 keys, batches of 1,000**

| Layout | Append, ns/row | Publish, ns/row | One key, µs | Busiest key, µs | One key, end of it, µs | 100 keys, µs | Last of 100 keys, µs | Bytes/row | Peak at publish |
|---|---|---|---|---|---|---|---|---|---|
| `batches` | 1.2 | 53.8 | 1,071 | 2,088 | 1,022 | 2,913 | 284 | 60.6 | 191 |
| `batches+join` | 11.0 | 56.5 | 52.4 | 635 | 29.3 | 1,576 | 12.0 | 62.1 | 192 |
| `batches+sort` | 20.7 | 47.0 | 30.2 | 316 | 19.8 | 1,077 | 12.2 | 65.5 | 195 |
| `one` | 6.4 | 53.8 | 43.5 | 1,634 | 17.0 | 3,089 | 2.7 | 48.8 | 126 |
| `keys/column` | 37.7 | 18.6 | 4.2 | 149 | 1.5 | 390 | 3.5 | 57.5 | 122 |
| `keys/row` | 18.8 | 19.2 | 3.9 | 149 | 1.5 | 414 | 3.2 | 57.0 | 122 |
| `keys/row/16` | 27.9 | 18.7 | 4.1 | 150 | 1.6 | 421 | 3.3 | 57.0 | 122 |

**100,000 keys, batches of 100**

| Layout | Append, ns/row | Publish, ns/row | One key, µs | Busiest key, µs | One key, end of it, µs | 100 keys, µs | Last of 100 keys, µs | Bytes/row | Peak at publish |
|---|---|---|---|---|---|---|---|---|---|
| `batches` | 4.2 | 76.6 | 5,086 | 5,319 | 5,078 | 5,577 | 2,899 | 96.1 | 231 |
| `batches+join` | 45.0 | 70.8 | 35.3 | 189 | 29.9 | 489 | 19.9 | 66.4 | 200 |
| `batches+sort` | 72.4 | 60.6 | 32.0 | 80.0 | 26.7 | 440 | 23.2 | 63.5 | 197 |
| `one` | 12.2 | 62.6 | 5.3 | 455 | 2.5 | 68.1 | 2.9 | 50.2 | 128 |
| `keys/column` | 86.4 | 25.4 | 2.1 | 25.8 | 1.0 | 15.1 | 3.9 | 67.1 | 132 |
| `keys/row` | 40.9 | 26.3 | 2.1 | 30.8 | 1.0 | 15.6 | 3.5 | 58.6 | 123 |
| `keys/row/16` | 69.3 | 32.3 | 2.1 | 32.0 | 1.0 | 15.6 | 3.5 | 58.6 | 123 |

## Several producers

Millions of rows per second, 5,000 keys, batches of 100, median of three. The columns are the number of producers.

**Rows of many keys in each batch**

| Layout | 1 | 2 | 4 | 8 |
|---|---|---|---|---|
| `batches` | 172 | 83.3 | 69.9 | 74.0 |
| `batches+sort` | 16.9 | 13.5 | 14.2 | 13.1 |
| `one` | 90.1 | 28.5 | 32.0 | 40.5 |
| `keys/row` | 28.6 | 17.0 | 21.9 | 27.5 |
| `keys/row/16` | 17.4 | 20.2 | 38.9 | 41.9 |

**The same, while somebody reads one key each millisecond (p50 / p99 of the read in µs)**

| Layout | 1 | 2 | 4 | 8 | read p50/p99, 1 | 8 |
|---|---|---|---|---|---|---|
| `batches` | 134 | 70.4 | 56.9 | 59.5 | 1,309 / 3,281 | 5,729 / 31,976 |
| `batches+sort` | 13.9 | 12.8 | 14.2 | 13.4 | 195 / 22,739 | 501 / 22,405 |
| `one` | 86.8 | 20.6 | 32.5 | 30.5 | 20.2 / 338 | 159 / 1,050 |
| `keys/row` | 28.8 | 17.3 | 21.5 | 24.4 | 11.7 / 80.9 | 35.3 / 302 |
| `keys/row/16` | 16.6 | 19.8 | 38.6 | 38.5 | 3.7 / 15.7 | 11.1 / 53.9 |

**The same without a reader, but each producer first looks up the numbers of its keys in one shared index, as a node does**

| Layout | 1 | 2 | 4 | 8 |
|---|---|---|---|---|
| `batches` | 32.4 | 22.0 | 15.8 | 17.4 |
| `batches+sort` | 9.8 | 7.9 | 7.5 | 7.6 |
| `one` | 28.9 | 15.5 | 11.6 | 14.3 |
| `keys/row` | 14.5 | 13.4 | 11.5 | 11.6 |
| `keys/row/16` | 11.2 | 14.4 | 10.4 | 10.4 |

**Each batch has the rows of one key**

| Layout | 1 | 2 | 4 | 8 |
|---|---|---|---|---|
| `batches` | 192 | 112 | 92.0 | 72.5 |
| `batches+sort` | 22.6 | 18.6 | 14.8 | 13.3 |
| `one` | 100 | 62.5 | 58.6 | 59.0 |
| `keys/row` | 61.9 | 45.8 | 41.7 | 41.6 |
| `keys/row/16` | 63.5 | 103 | 153 | 195 |

**One key in each batch, with the reader**

| Layout | 1 | 2 | 4 | 8 | read p50/p99, 1 | 8 |
|---|---|---|---|---|---|---|
| `batches` | 129 | 82.5 | 71.5 | 62.3 | 1,234 / 3,009 | 5,022 / 27,088 |
| `batches+sort` | 17.2 | 17.6 | 14.8 | 14.2 | 92.9 / 24,795 | 490 / 18,681 |
| `one` | 93.9 | 59.7 | 58.6 | 51.8 | 15.1 / 142 | 40.3 / 159 |
| `keys/row` | 57.9 | 44.5 | 41.5 | 36.9 | 4.9 / 44.0 | 16.1 / 125 |
| `keys/row/16` | 58.0 | 94.3 | 142 | 189 | 4.0 / 14.9 | 16.9 / 42.9 |

**One key in each batch, with the lookup**

| Layout | 1 | 2 | 4 | 8 |
|---|---|---|---|---|
| `batches` | 67.8 | 39.8 | 39.5 | 39.5 |
| `batches+sort` | 15.1 | 12.6 | 11.3 | 10.7 |
| `one` | 49.6 | 52.1 | 30.2 | 29.9 |
| `keys/row` | 39.7 | 53.8 | 28.1 | 27.0 |
| `keys/row/16` | 40.6 | 61.6 | 29.5 | 30.9 |

## Until it is durable on S3

`rust-memory durable`, 2026-12-30, on another machine: 8 vCPU (Xeon 8375C), with S3 Express in the same region. 5,000 keys, batches of 1,000, about 34 bytes
per row in Parquet with LZ4. A time is from the rows in memory until the files and a small manifest are stored. "At once" is into how many files the keys
are divided, each gathered, encoded and uploaded by itself. "Gather" is the longest of them.

Median of seven, in ms:

| | 1.2 M rows: gather | until durable | 5 M rows: gather | until durable |
|---|---|---|---|---|
| batches, one file (a node today) | 27 | 288 | 113 | 911 |
| rows by key, 1 file | 50 | 274 | 222 | 851 |
| rows by key, 2 at once | 24 | 244 | 123 | 613 |
| rows by key, 4 at once | 14 | 221 | 69 | 525 |
| rows by key, 8 at once | 11 | 189 | 39 | 509 |

With a store in memory the first line took 240 ms for 1.2 M rows, so most of it is computing and not the upload.

12 segments of 1.2 M rows, median of three, in millions of rows per second until all are durable:

| Segments at once | 1 | 2 | 4 |
|---|---|---|---|
| batches, one file each (a node today: 1) | 4.1 | 6.2 | 7.7 |
| rows by key, one file each | 4.3 | | 9.3 |
| rows by key, 8 files each | 6.1 | 8.1 | 9.4 |

* The rows were in memory before. A node takes in rows at the same time, on the same cores, so it will reach less.
* The files still look up and sort their keys again, although rows by key need neither: 10 ms of a segment of 1.2 M rows for the lookup.
* More files are more requests, and more to join later. With several segments at once they gain little, so one file for each segment is enough.
* The numbers are random and compress badly. Real prices make smaller files.

## The node of today

One node and a client over TCP, 5,000 keys, 500,000 rows, none of them published. Times in ms unless they say µs. `resident_per_row` is how much the process grew:
with larger batches it takes memory that was free before, so only the first line says something.

| batch | batches | write_us | new_key_ms_first | new_key_ms_last | node_bytes_per_row | resident_per_row | recent_ms | recent_last_ms | read_ms | last_ms | flush_ms |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 10.0 | 50,000 | 110 | 53.5 | 70.6 | 54.0 | 339 | 12.3 | 9.0 | 12.5 | 12.2 | 238 |
| 100 | 5,000 | 129 | 53.5 | 70.3 | 53.7 | 42.7 | 2.6 | 1.3 | 4.2 | 3.7 | 156 |
| 1,000 | 500 | 359 | 53.2 | 71.0 | 53.6 | 29.1 | 1.5 | 0.5 | 2.5 | 2.3 | 155 |
| 10,000 | 50.0 | 1,337 | 53.3 | 70.5 | 53.6 | 0.0 | 1.1 | 0.4 | 2.1 | 2.0 | 105 |


Reads get slower with the number of batches here, too, but less than above: part of each time is the call itself, and there are fewer rows.

## What was not measured

* S3 Standard, and reads of segments in several files.
* Text and other values without a fixed width. They make every way that copies rows slower to add to, and not `batches`.
* Subscribers, the log and bars, which work on batches as they came.
* With 16 groups a reader can see half of a batch. A node must not allow that, and what it costs is not known.
* Joins run on the thread of the producer. In the background they would delay it less, and cost the same.

## All of memory to S3 while rows come

2026-12-30, `saves`, m8i.4xlarge (16 vCPU, 65 GB), S3 Express in the same region. Four producers decode batches, number their keys
and append them. Every some seconds, or at 4 GiB of rows, everything in memory is set aside and written to S3 as LZ4 Parquet, while
more rows come. A producer waits if there are twice 4 GiB. A reader asks for one key every 10 ms. 5,000 keys; each row has its own
prices in cents and sizes, 12.5 bytes on S3. In every case the rows and bytes on S3 were compared with what was accepted.
It is a model of the memory of a node: there is no network, log or subscriber in it.

The rows by key are in the order of the file already, so `prepare_in_order` writes them without a lookup, a sort or another copy.
The others are put together and sorted by `prepare`, much of it on one core; that could be divided, but not left out.

Every 30 s or 4 GiB, as fast as it goes, mean of 2 runs. Million rows per second; "pause" is the longest that a batch took.

| Batches of 1,000 | Accepted | During a save | Between | A save | Pause, ms | One key, ms | Memory, GB |
|---|---:|---:|---:|---:|---:|---:|---:|
| `keys/row/16` | **19.4** | **15.6** | **23.0** | 39 | **27** | **0.06** | 10.9 |
| `keys/row` | 18.0 | 15.1 | 20.6 | 38 | 28 | 0.47 | 10.9 |
| `keys/column` | 13.5 | 10.4 | 15.1 | **40** | 35 | 1.2 | **10.2** |
| `batches+sort` | 9.5 | 9.5 | 9.4 | 10.4 | 270 | 0.34 | 17.8 |
| `batches` | 9.2 | 9.1 | 10.4 | 8.7 | 5,650 | 36 | 14.3 |
| `batches+join` | 8.8 | 8.6 | 10.6 | 8.5 | 3,420 | 1.0 | 17.9 |
| `one` | 8.4 | 7.9 | 20.9 | 7.5 | 7,360 | 3.5 | 14.3 |

With batches of 100: `keys/row/16` 9.0, `keys/row` 7.6, `one` 6.5, `keys/column` 6.3, `batches+join` 4.9, `batches` 4.7,
`batches+sort` 3.8. At one million rows per second none of them is slower during a save.

Other cases, batches of 1,000, every 10 s or 4 GiB, mean of 2 runs. They ran inside Dask workers, where all layouts were slower than
above, so compare only within this table. Accepted / a save, million rows per second:

| | 5,000 keys | 1% of the rows late | 100,000 keys, 500 clusters |
|---|---:|---:|---:|
| `keys/row/16` | **16.6 / 30.8** | **16.4 / 29.0** | **9.6 / 26.1** |
| `keys/row` | 13.7 / 32.1 | 13.5 / 30.1 | 9.4 / 26.1 |
| `keys/column` | 11.2 / 31.8 | 11.0 / 29.0 | 6.9 / 26.6 |
| `batches` | 9.3 / 7.7 | 7.0 / 5.4 | 6.2 / 5.4 |
| `one` | 9.3 / 7.0 | 7.0 / 5.1 | 5.9 / 4.7 |
| `batches+join` | 8.4 / 7.8 | 7.0 / 5.6 | 5.5 / 5.6 |
| `batches+sort` | 5.5 / 9.2 | 5.4 / 9.1 | 3.0 / 7.1 |

* A late row makes only its own key be sorted at the save.
* To keep the keys in their order, instead of sorting their names for each part of a file, changed nothing that can be told from
  noise with 5,000 keys: 16.6 against 16.5, and saves of 30.8 against 30.1. It was not compared with more keys.
* `prepare_in_order` takes the rows of one partition. Around midnight, a table by day needs the rows of each key cut there.
* Not measured: columns of text, new keys while rows come, and a node with all that it does.

A first run was thrown away. Its producers sent the same 1.6 million rows again and again, so files had 3 bytes per row, and
saves looked twice as fast.

## How many locks

2026-12-30, `saves` with `keys/row`, the same machines inside Dask workers, every 10 s or 4 GiB. A key belongs to one of these locks.
If there are more locks than rows in a batch, each row takes its own; else the rows of each lock go together. Accepted million rows
per second, mean of 2 runs:

| Keys | Producers | Batch | 1 | 16 | 64 | 256 | One for each key |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 5,000 | 4 | 100 | 6.1 | 7.5 | 8.2 | 8.6 | **9.1** |
| 5,000 | 4 | 1,000 | 13.3 | 16.5 | 16.7 | 16.8 | **18.2** |
| 5,000 | 12 | 100 | 7.1 | 8.3 | 8.8 | 9.2 | **9.6** |
| 5,000 | 12 | 1,000 | 14.2 | 17.0 | 17.2 | 17.2 | **19.4** |
| 100,000 | 4 | 1,000 | 9.3 | 9.7 | 9.8 | **10.0** | 9.7 |
| 100,000 | 12 | 100 | 4.8 | 4.9 | 5.1 | **5.2** | 5.0 |
| 100,000 | 12 | 1,000 | 9.2 | 9.3 | 9.5 | **9.6** | 8.9 |

* Twelve producers are hardly faster than four with any number of locks, so something else limits them. All of them number their
  keys under one lock before that, which is the first suspect; it was not measured by itself.
* The slowest percent of the reads of a key takes 0.7 to 160 ms with one lock, and mostly less than 10 ms with 16 or more.

## How much more memory a save takes

2026-12-30, `once`, 8 vCPU (Xeon 8375C), S3 Express in the same region. One save of 80 million rows, 5,000 keys, with nothing else going
on: 3.5 GB of rows in memory, 1.0 GB on S3. "More" is what the allocator counted beyond those rows, at most.

| | More, MB | Seconds | CPU, s |
|---|---:|---:|---:|
| `batches`, put together and sorted, as a node does (1 run) | 6,056 | 13.3 | 36 |
| `keys/row/each`, whole row groups in Arrow, whole files in memory (3 runs) | 1,061 to 1,101 | 3.6 to 4.0 | 19 to 20 |
| **`keys/row/each`, 64K rows at a time, row groups sent as they are ready** (2 runs) | **216 to 230** | 3.9 to 4.5 | 15 to 17 |

* A row group is encoded from pieces of 64K rows, each made when the one before is encoded. When a group is ready it is a part of a
  multipart upload, and its memory is free once S3 has it. Two files are written at a time. The last part has the footer.
* It is about a tenth slower than before. Whether more than two files at a time would change that was not measured.
* The sections above were measured before this change.
