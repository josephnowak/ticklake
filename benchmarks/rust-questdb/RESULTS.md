# Live rows and history into Ticklake and into QuestDB

The latest measurement of each case. Those of versions before are in [HISTORY.md](https://github.com/josephnowak/ticklake/blob/main/benchmarks/rust-questdb/HISTORY.md).
A node keeps its rows in another way since 2026-12-30. What has an earlier date and reads from the memory of a node was not measured again.

## Four producers for 40 seconds, and bursts

2026-12-30, `network.py`, m6idn.4xlarge (16 vCPU, 64 GB) in us-east-2a, `ticks`, 5,000 keys, no TLS. Two pairs of machines, one run on
each, and the cases in another order on the second. Ticklake writes to S3 Express. QuestDB 10.4.0 is on the
NVMe disk of the machine. **Each batch has new random prices.** The same values again and again would
make the files of Ticklake too small; QuestDB does not compress its tables.

**"Readable" is not "saved".** A query can see a readable row, but it may still be only in the memory of the node and its producer. "On S3"
is saved.

Four producers as fast as they can, million rows per second, both runs. No log in Ticklake, `nosync` in QuestDB, segments of 256 MB as
is the default, and 8 GB of memory for the node:

| | Accepted | All readable | All on S3 | CPU of the server, s per million rows |
|---|---:|---:|---:|---:|
| **4 s, batches of 50,000** | | | | |
| Ticklake | 19.5, 20.6 | **19.5, 20.6** | 10.3, 10.7 | 0.47 |
| QuestDB | **47.2, 45.4** | 12.3, 12.1 | - | 0.41 |
| **40 s, batches of 50,000** | | | | |
| Ticklake | **18.5, 16.9** | **18.5, 16.9** | 13.0, 13.2 | 0.41 |
| QuestDB | 12.8, 12.6 | 9.1, 9.0 | - | 0.29 |
| **40 s, batches of 1,000** | | | | |
| Ticklake | **18.0, 17.8** | **18.0, 17.8** | 13.7, 14.1 | 0.39 |
| QuestDB | 12.2, 11.6 | 8.9, 9.0 | - | 0.25 |
| **30 s, 12 producers, batches of 1,000** | | | | |
| Ticklake | **18.5, 19.0** | **18.5, 19.0** | 13.9, 14.0 | 0.40 |
| QuestDB | 16.4, 16.6 | 8.3, 7.8 | - | 0.37 |

What is accepted is on a disk: the log of Ticklake, `adaptive` in QuestDB. 4 producers, batches of 1,000, 40 s:

| | Accepted | All readable | On S3, or on the disk of QuestDB |
|---|---:|---:|---:|
| **Ticklake** | **10.8, 11.5** | **10.8, 11.5** | **10.3, 10.6** |
| QuestDB | 5.3, 5.6 | 4.9, 5.6 | 5.3, 5.6 |

One producer, a million rows per second in batches of 10 ms, for 15 s, without a log:

| | Seen, p50 | Seen, p99 | CPU of the server, s per million rows |
|---|---:|---:|---:|
| Ticklake | 3.0, 2.9 ms | 216, 230 ms | **0.43** |
| QuestDB | 2.8, 2.7 ms | 183, 152 ms | 8.7 |

* **QuestDB takes a burst twice as fast, but not for long.** It adds columns to a log in the memory of the operating system, and sorts
  them into the table later. After 4 s of 46 M rows/s the last row could be read after 18 s. For 40 s it takes 12.7.
* Ticklake puts each row in its place before it accepts it, so it is readable at once, and nothing is left to do after a burst.
* **"Accepted" over 40 s follows from "on S3"** once the 8 GB of the node are full. Producers wait then.
* "All readable" and "all on S3" count until the last row is there, so they include the wait after the producers have stopped.
* The two do not promise the same. `nosync` leaves the disk to the operating system. Without its log a node has accepted rows in
  memory only, and the producer keeps its copy until they are on S3. That copy was at most 3 GB here (`BUFFER_MB`). With 1 GB
  producers waited for S3, and all numbers of Ticklake were about 8.5.

## Reads

2026-12-26, server and client on one m6i.2xlarge (8 vCPU), QuestDB 10.4.0, without TLS.
10 M rows of 5,000 keys in one hour, about 2,000 per key, on the local disk and all in the memory of the system. All rows
come to the client. p50 / p99 in ms, of 50 to 100 questions (5 for everything). "Live": a million rows per second come
in meanwhile. In QuestDB the key is an indexed symbol, in Ticklake it is asked for by itself, without its underlying.

| | Ticklake | live | QuestDB | live |
|---|---:|---:|---:|---:|
| Last row of a key, from the memory of the node | **0.16 / 1.2** | **0.23 / 9.7** | 1.2 / 7.4 | 0.70 / 6.2 |
| Last row of all 5,000 keys, same | **0.31 / 0.71** | **0.33 / 1.3** | 4.5 / 32.6 | 5.1 / 10.6 |
| A key, last minute, same | **0.39 / 0.57** | **0.80 / 1.7** | 1.3 / 22.4 | 1.5 / 5.9 |
| A key, the whole hour, same | **0.42 / 3.5** | **0.90 / 1.6** | 2.5 / 5.6 | 2.4 / 4.8 |
| A key, last minute, from the table | 5.4 / 9.8 | 10.5 / 12.9 | **1.3 / 22.4** | **1.5 / 5.9** |
| A key, the whole hour, from the table | 5.5 / 5.7 | 15.1 / 32.2 | **2.5 / 5.6** | **2.4 / 4.8** |
| Everything | **236 / 326** | - | 309 / 713 | - |

"From the memory" is `recent`, which has only what the node still holds: here all, else the last seconds or minutes. "From the
table" is `read`: files, and what is not published. It opens the metadata of the table first. After a compaction it took
7.6 and 12.4 ms: one large file in place of many small ones, so more is read for a key. Not measured on S3 here.

## A mirror

2026-12-26, the same machine. The 100 newest rows of each of the 5,000 keys in the memory of the client. QuestDB has nothing like it.

| | p50 / p99 |
|---|---:|
| One row, from the producer until the mirror has it | 0.12 / 0.19 ms |
| Age of the newest rows, with a million rows per second in batches of 10 ms | 3.1 / 13.4 ms |
| Rows of a key, out of the mirror | 0.014 / 0.033 ms |
| Last row of every key, out of the mirror | 0.09 / 1.9 ms |

## Many receivers

2026-12-26. One machine, a million rows per second in batches of 10 ms, every receiver gets all rows over a connection of its own:

| Receivers | Seen, p50 | CPU of the node per million rows | the same if rows are encoded for each |
|---|---:|---:|---:|
| 1 | 1.3 ms | 0.33 s | 0.34 s |
| 10 | 1.6 ms | 0.45 s | 0.59 s |
| 30 | 2.3 ms | 0.70 s | 1.22 s |

## History

`rust-questdb bulk`, 2026-12-26, two m6idn.2xlarge, S3 Express. 300 million ticks of 30 days and 5,000 keys, five columns, prices that move by
cents. Ticklake loads them in one commit, from the machine that also makes the rows (which takes 5 s alone). QuestDB gets them over
the network, and the time is until all can be read. One run each.

| | Order | Seconds | M rows/s | Stored | Files |
|---|---|---:|---:|---:|---:|
| Ticklake, S3, 8 GB of memory | by time | **23.4** | **12.8** | **1.64 GB** | 30 |
| Ticklake, local disk, 8 GB | by time | 23.6 | 12.7 | 1.64 GB | 30 |
| Ticklake, S3, 2 GB | by time | 40.9 | 7.3 | 1.64 GB | 30 |
| Ticklake, S3, 8 GB | none | 32.6 | **9.2** | 2.04 GB | 83 |
| QuestDB, 1 connection | by time | 49.0 | 6.1 | 5.1 GB | |
| QuestDB, 4 connections | by time | 67.5 | 4.4 | 6.8 GB | |
| QuestDB, 4 connections, 100 M rows | none | 137.3 | 0.73 | 5.5 GB | |

* The memory that Ticklake really used was at most 3.0, 1.7 and 4.4 GB.
* Two things made it fast: rows are divided by partition with a hash and not with a sort (4.4 to 11.3 M rows/s on the Jupyter
  host for rows in no order), and the series of a file are looked up once.
* QuestDB must sort rows that come in no order into its table. Its stored size includes what is left of its log.
* Not measured: many processes at once, S3 Standard, and imports of files by QuestDB itself (`COPY`).

## A cluster whose nodes die

2026-12-27, `cluster.py`. Three nodes on three m6idn.2xlarge and the clients on a fourth, tables on S3 Express. Four producers
with 4,000 keys, bars of a second, a live, a durable and a bars subscriber, and a reader. `kill` is SIGKILL, and the dead node had no
log on disk. The longest time in milliseconds that anybody waited, in the 16 s after each event:

| | Rows/s | A write was accepted | A row was seen | A bar was seen | Two reads of a key |
|---|---:|---:|---:|---:|---:|
| Kill a node | 200,000 | 5,777 | 5,777 | 5,616 | 2,091 |
| Kill a node | 1,000,000 | 6,003 | 6,723 | 6,567 | 1,738 |
| Kill the node that leads | 200,000 | 14,091 | 14,091 | 13,934 | 11,341 |
| Kill the node that leads | 1,000,000 | 15,093 | 15,094 | 15,216 | 14,526 |
| Stop a node well, start it 20 s later | 200,000 | 6,493 | 6,493 | 6,182 | 780 |
| Start a node again | both | 1,228 | 1,528 | 1,029 | 1,068 |

* **Nothing was lost and nothing counted twice**: 29.9 million rows in the first run and 89.5 million in the second, each once in
  Iceberg and once at the durable subscriber. All 601,000 and 360,000 bars had all of their rows, through the nodes, in Iceberg
  alone and at the follower. No read failed.
* The benchmark sends all producers' rows to all keys, so everybody waits for the keys of the dead node.
* The leader takes longer, because first its lease has to end, and only then somebody else can give its keys away.
* Each event was measured once at each rate. S3 Standard was not measured.

## Ticklake over TCP, TLS, ZeroMQ and QUIC

2026-12-26. The same node, client and messages, carried by something else (`src/wires.rs`). QUIC is UDP with order, repetition and
encryption: bare UDP has none of them, and no message of more than 64 kB. Bursts on two m6in.2xlarge, delays on two
m6idn.2xlarge, medians of 3 runs:

| | TCP | TCP with TLS | ZeroMQ | QUIC |
|---|---:|---:|---:|---:|
| 1 producer, batches of 100, M rows/s | 3.9 | 4.0 | **4.7** | 3.5 |
| 1 producer, batches of 10,000 | 7.8 | 8.2 | 8.1 | 4.4 |
| 1 producer, batches of 50,000 | **10.1** | 8.6 | 10.0 | 3.7 |
| 4 producers, batches of 50,000 | **15.9** | 15.8 | 15.4 | 8.8 |
| Seen, 1 M rows/s every 10 ms, p50 | **3.0 ms** | 3.2 ms | 3.2 ms | 4.7 ms |
| Seen, 100,000 rows/s every ms, p50 | **0.30 ms** | 0.33 ms | 0.37 ms | 0.37 ms |
| CPU of the node, 100,000 rows/s every ms, s per million | **1.4** | 1.6 | 2.2 | 2.3 |

ZeroMQ, TCP and TLS are the same within what two runs differ, because the node and not the network is the limit. QUIC costs about
half of the speed: it encrypts and counts each packet in the program and not in the system.
