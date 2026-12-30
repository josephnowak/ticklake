# Live rows and history into Ticklake and into QuestDB

The first part is the one to go by. The second is of 2026-12-26, before a node kept the rows of each key by themselves. Both use two
machines and do not wait for answers. What follows them was measured before that, on one machine, when a producer of Ticklake still waited for
each batch.

## Four producers for 40 seconds, and bursts

2026-12-30, `network.py`, m6idn.4xlarge (16 vCPU, 64 GB) in us-east-2a, `ticks`, 5,000 keys, no TLS. Two pairs of machines, one run on
each, and the versions in another order on the second. Ticklake writes to S3 Express, and its node may use 8 GB. QuestDB 10.4.0 is on the
NVMe disk of the machine. **Each batch has new random prices.** Before this date the programs sent the same values again and again, which
makes the files of Ticklake too small; QuestDB does not compress its tables. The tables further down were measured that way.

Three versions of the node: "batches" keeps the batches that came, and sorts them for a segment. "By key" keeps the rows of each key by
themselves. "Now" is by key, too, with a segment in about four files, all cores for it, and segments of 256 MB in place of 64.

Four producers as fast as they can, million rows per second, both runs. No log in Ticklake, `nosync` in QuestDB, the defaults of a node otherwise:

| | Accepted | All readable | All on S3 | CPU of the server, s per million rows |
|---|---:|---:|---:|---:|
| **4 s, batches of 50,000** | | | | |
| Batches, 64 MB | 30.8, 29.7 | 30.8, 29.7 | 6.7, 6.7 | 0.43 |
| By key, 64 MB | 23.7, 24.5 | 23.7, 24.5 | 4.6, 4.5 | 0.38 |
| Now | 19.5, 20.6 | **19.5, 20.6** | 10.3, 10.7 | 0.47 |
| QuestDB | **47.2, 45.4** | 12.3, 12.1 | - | 0.41 |
| **40 s, batches of 50,000** | | | | |
| Now | **18.5, 16.9** | **18.5, 16.9** | 13.0, 13.2 | 0.41 |
| QuestDB | 12.8, 12.6 | 9.1, 9.0 | - | 0.29 |
| **40 s, batches of 1,000** | | | | |
| Batches, 64 MB | 10.2, 10.8 | 10.2, 10.8 | 6.5, 6.8 | 0.44 |
| Batches, 256 MB | 10.8, 10.7 | 10.8, 10.7 | 6.9, 7.0 | 0.48 |
| By key, 64 MB | 10.7, 9.9 | 10.7, 9.9 | 4.9, 5.0 | 0.31 |
| By key, 256 MB | 18.0, 18.5 | 18.0, 18.5 | 13.3, 13.6 | 0.40 |
| Now | **18.0, 17.8** | **18.0, 17.8** | 13.7, 14.1 | 0.39 |
| QuestDB | 12.2, 11.6 | 8.9, 9.0 | - | 0.25 |
| **30 s, 12 producers, batches of 1,000** | | | | |
| Batches, 64 MB | 9.2, 11.8 | 9.2, 11.8 | 6.5, 6.6 | 0.42 |
| Now | **18.5, 19.0** | **18.5, 19.0** | 13.9, 14.0 | 0.40 |
| QuestDB | 16.4, 16.6 | 8.3, 7.8 | - | 0.37 |

What is accepted is on a disk: the log of Ticklake, `adaptive` in QuestDB. 4 producers, batches of 1,000, 40 s:

| | Accepted | All readable | On S3, or on the disk of QuestDB |
|---|---:|---:|---:|
| Batches, 64 MB | 10.3, 11.4 | 10.3, 11.4 | 6.5, 6.5 |
| **Now** | **10.8, 11.5** | **10.8, 11.5** | **10.3, 10.6** |
| QuestDB | 5.3, 5.6 | 4.9, 5.6 | 5.3, 5.6 |

One producer, a million rows per second in batches of 10 ms, for 15 s, without a log:

| | Seen, p50 | Seen, p99 | CPU of the server, s per million rows |
|---|---:|---:|---:|
| Batches, 64 MB | **2.0, 1.8 ms** | 214, 213 ms | 0.48 |
| Now | 3.0, 2.9 ms | 216, 230 ms | **0.43** |
| QuestDB | 2.8, 2.7 ms | 183, 152 ms | 8.7 |

* **QuestDB takes a burst twice as fast, but not for long.** It adds columns to a log in the memory of the operating system, and sorts
  them into the table later. After 4 s of 46 M rows/s the last row could be read after 18 s. For 40 s it takes 12.7.
* **By key is slower than batches in a burst**, 20 in place of 30 M rows/s, and rows are seen 1 ms later. Each row is put in its place before
  it is accepted. It pays when more comes than fits in memory: then what counts is how fast rows get to S3.
* **"Accepted" over 40 s follows from "on S3"** once the 8 GB of the node are full. Producers wait then.
* "All readable" and "all on S3" count until the last row is there, so they include the wait after the producers have stopped.
* The two do not promise the same. `nosync` leaves the disk to the operating system. Without its log a node has accepted rows in
  memory only, and the producer keeps its copy until they are on S3. That copy was at most 3 GB here (`BUFFER_MB`). With 1 GB, as in an earlier
  run of this day, producers waited for S3, and all numbers of Ticklake were about 8.5.

**What made the difference** (4 producers, batches of 1,000, 40 s, 256 MB; both runs):

| | Accepted | On S3 |
|---|---:|---:|
| A file of up to 128 MB in one request, two files at once | 12.9, 13.0 | 8.0, 8.0 |
| The same in parts, 8 at once | 16.6, 18.2 | 13.8, 14.1 |
| **Files for 64 MB of rows, each in one request, 8 at once** | 16.8, 18.2 | 12.9, 13.1 |
| Files for 32 MB of rows | 16.7, 17.0 | 13.0, 13.4 |
| Files for 128 MB of rows | 15.2, 14.3 | 11.0, 11.4 |
| Segments of 64 MB, files for 64 MB of rows | 10.1, 11.7 | 6.6, 6.8 |
| Segments of 64 MB, files for 16 MB of rows | 13.0, 14.0 | 9.1, 9.4 |

* One request is one connection, and that is slower than what the machine encodes. So a segment is about four files.
* Without room for the rows of a series from the start, 11.0 and 11.3 were accepted in place of 12.9 and 13.0 (with files of up to 128 MB).
* Sorting the rows of a batch by key in the node made no difference. When the producers sent them sorted, a burst was 12% faster
  (26.9 and 27.8 in place of 24.0 and 24.7); what the sorting costs them is not in that.

## Between two machines, before 2026-12-30

2026-12-26, `network.py`. Two m6idn.2xlarge (8 vCPU) in us-east-2a: one has the server, the other the producers and receivers.
Ticklake has its tables on S3 Express, QuestDB 10.4.0 on the local NVMe disk (360 MB/s). QuestDB runs as it does by default,
`nosync`, so it does not wait for its disk. No TLS. Neither client waits for answers: `ahead` is set in Ticklake, and
QuestDB sends from a buffer. Million rows per second, bursts of 4 s, the median of 3 runs. "Before" is the same day, before
small writes were made cheap, and with `ahead` at 128 batches. Now it is not limited by a number, but by 32 MB, as QuestDB is by
bytes. How much of the difference with batches of 100 comes from that was not measured.

**"Readable" is not "saved".** A readable row can be queried, but may still be only in the memory of the node and its producer.
With four producers, in million rows per second:

| | Ticklake |
|---|---:|
| Queryable from memory, not yet saved to S3 (4 s burst) | 25.0 |
| Queryable, some rows still only in memory (30 s) | 8.1 |
| Saved to S3 (30 s) | 5.9 |

In a burst, rows arrive faster than files are written, and the rest waits in memory. When that is full, producers slow down. The node
had 6 GB of memory (the default is 1 GB), no log on disk (now on by default) and published every second (the default is 30 s or
256 MB). The defaults were not measured in this part.

| Producers, rows per batch | Ticklake accepted and readable | Before | QuestDB accepted | QuestDB readable |
|---|---:|---:|---:|---:|
| 1, 100 | 9.1 | 4.6 | **11.8** | **11.8** |
| 1, 1,000 | **10.2** | 7.4 | 10.1 | 10.0 |
| 1, 10,000 | 9.0 | 8.9 | **9.8** | **9.8** |
| 1, 50,000 | **10.1** | 9.4 | 9.3 | 9.3 |
| 4, 100 | **24.3** | 10.9 | 9.0 | 4.9 |
| 4, 10,000 | **24.4** | 14.7 | 16.2 | 7.3 |
| 4, 50,000 | **25.0** | 17.0 | 13.3 | 5.8 |

The last row of Ticklake is of 3 fresh nodes (25.0, 27.9 and 13.8). On a node whose memory the rows of the cases before had filled
it was 13.0: then a producer waits for files.

For 30 s, batches of 50,000 (2 runs of Ticklake, one of QuestDB):

| | Ticklake accepted and readable | Ticklake on S3 | QuestDB accepted | QuestDB readable |
|---|---:|---:|---:|---:|
| 1 producer | **6.6** | 5.9 | 6.3 | 6.3 |
| 4 producers | **8.1** | 5.9 | 6.4 | 4.6 |

* One producer is as fast as one of QuestDB, whatever the size of its batches. Several are faster.
* Ticklake published 5.9 million rows/s to S3 Express with either producer count during these 30-second runs.
  With four producers, rows became readable at 8.1 million rows/s, so publication lagged behind ingestion.
  On an ordinary network disk (110 MB/s) QuestDB took 4.3 and 3.6 million rows/s instead.
* CPU of the client per million rows, batches of 100: 0.09 s for Ticklake (0.32 before) and 0.06 s for QuestDB. Of the server:
  0.37 to 0.43 s, and 0.39 to 0.60 s.

A batch at the end of each window, one producer. Milliseconds, p50, the median of 2 runs of 10 s (of 3 for QuestDB, before):

| | Ticklake accepted | Ticklake seen | QuestDB accepted | QuestDB seen |
|---|---:|---:|---:|---:|
| 1 M rows/s, every 10 ms | 1.5 | **2.2** | **1.3** | 3.3 |
| the same with 10 receivers | 1.6 | 2.9 | - | - |
| 100,000 rows/s, every ms | 0.29 | **0.33** | 0.29 | 1.6 |

The p99 is 160 to 340 ms for both, and it is that of the network: a packet every ms, without any server, was held back for up to
236 ms several times in 30 s, on two pairs of machines. None was lost.

### Many receivers

One machine, a million rows per second in batches of 10 ms, every receiver gets all rows over a connection of its own:

| Receivers | Seen, p50 | CPU of the node per million rows | the same if rows are encoded for each |
|---|---:|---:|---:|
| 1 | 1.3 ms | 0.33 s | 0.34 s |
| 10 | 1.6 ms | 0.45 s | 0.59 s |
| 30 | 2.3 ms | 0.70 s | 1.22 s |

## With bars

2026-12-27, `ticks+bars`: the node also keeps bars of a second (open, high, low, close, volume, count) of 5,000 keys, on the same two
kinds of machines as above. At the end every row was in a bar. Million rows per second, accepted and readable, the median of 3
bursts of 4 s; for 30 s one run each.

| Producers, rows per batch | Without bars | With bars |
|---|---:|---:|
| 1, 100 | 9.8 | 9.8 |
| 1, 10,000 | 8.7 | 9.0 |
| 4, 100 | **23.8** | 13.3 |
| 4, 50,000, for 30 s | 7.9 | 7.4 |

* Bars are folded by one core. A burst of several producers is faster than that, and waits when 256 MB of rows are behind. What
  lasts is limited by writing files, with and without bars.
* CPU of the node per million rows: 0.39 to 0.41 s without bars, 0.45 to 0.51 s with them.
* At a million rows per second a row is seen after 2.5 ms (p50, 2 runs) in both cases.
* The numbers without bars are also the first since producers can choose never to wait and keys can become free: that cost no speed.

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

## History

`rust-questdb bulk`, 2026-12-26, the same two machines. 300 million ticks of 30 days and 5,000 keys, five columns, prices that move by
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

## Transports

### Ticklake over TCP, TLS, ZeroMQ and QUIC

The same node, client and messages, carried by something else (`src/wires.rs`). QUIC is UDP with order, repetition and
encryption: bare UDP has none of them, and no message of more than 64 kB. Bursts on two m6in.2xlarge, delays on the
machines above, medians of 3 runs:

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

### What this found

* Producers waited for each answer. One producer took 1.1 M rows/s in batches of 100 on one machine, then 4.6, and 12.7 since a
  small write only queues its rows.
* Half of the CPU of a producer, and a third of that of a node, went into looking up the keys of rows.
* A subscriber asked the store every two seconds who is there, and rows waited for that: about 200 ms on S3.
* A subscriber that lost its place, and could not get another at once, never asked again.
* The wait of 12 s below is mended: a producer waits for one segment.

Not measured: several nodes, producers on many machines, other sizes of machines, S3 Standard.

# On one machine, before

2026-12-26, on the Jupyter host (m6i.2xlarge, 8 vCPU, a disk that writes 143 MB/s). QuestDB 10.4.0 with its own Java and
jemalloc, and `questdb-rs` 7.3 with its column sender (QWP over WebSocket). `run.sh` starts one server at a time as its own
process; the producers are on the same machine. Both get the same rows from the same program, without TLS. A row has a key,
an underlying, a time that goes on, and values.

* **Accepted**: Ticklake, a node has the rows in memory, and the producer keeps them until they are in the store. QuestDB, they
  are in its log, but nobody has told the disk (`nosync`, its default).
* **Durable**: Ticklake, in the store (synced files, or S3). QuestDB, on the disk (`adaptive`, `request_durable_ack=local`).
* **Readable**: Ticklake, at once when accepted. QuestDB, when the log was applied to the table.

The two "durable" are not the same work: a file in Parquet against a log. For the same promise see the next section.

Million rows per second. Bursts of 3 s; the median of 3 runs of Ticklake, of 2 of QuestDB `nosync`, and one of `adaptive`.
QuestDB varied much between runs, up to twice.

## As fast as it goes: 5,000 keys in no order, 2 values

| Producers, rows per batch | Ticklake accepted and readable | Ticklake durable | QuestDB accepted | QuestDB readable | QuestDB durable |
|---|---:|---:|---:|---:|---:|
| 1, 100 | 1.08 | 0.97 | **10.3** | **10.3** | - |
| 1, 1,000 | 3.33 | **2.58** | **11.7** | **11.7** | 1.72 |
| 1, 10,000 | 4.86 | **3.71** | **6.4** | **6.4** | 1.60 |
| 1, 50,000 | 5.78 | **4.42** | **13.1** | **13.0** | 1.59 |
| 4, 100 | 2.03 | **1.63** | **11.1** | **3.1** | 0.93 |
| 4, 1,000 | 6.49 | **4.84** | **18.0** | 4.7 | 1.03 |
| 4, 10,000 | **11.4** | **6.78** | 9.2 | 3.7 | 0.90 |
| 4, 50,000 | 12.7 | **5.78** | **13.3** | 8.1 | 1.16 |

Longer (25 s for Ticklake; 6 and 9 s for QuestDB, whose disk was too small for more), batches of 50,000:

| | Ticklake accepted | Ticklake durable | QuestDB accepted | QuestDB readable |
|---|---:|---:|---:|---:|
| 1 producer | 5.77 | 5.55 | 6.58 | 6.57 |
| 4 producers | 6.82 | 6.50 | 6.92 | 2.87 |

* One producer is where QuestDB wins, by far with small batches: it sends without waiting for answers. Ours has one batch on its
  way at a time.
* Several producers write the same times, which QuestDB must merge. So its rows are readable late.
* What Ticklake takes for longer than its memory lasts is what it can publish: about 6 to 7 M rows/s, and not the 12 of a burst.
* The durable mode of QuestDB is limited by this disk: it writes the rows twice and not compressed. A faster disk helps it.
  Groups of 10 and 200 ms (`cairo.adaptive.commit.group.window`) changed nothing.
* CPU of the server: 0.4 s per million rows for Ticklake from 1,000 rows per batch on, and 0.5 to 1.5 s for QuestDB.

## The same promise: synced to the disk before the answer

A node with its log (`Serve::log`, off by default then, and on since 2026-12-27) against QuestDB `adaptive` with `request_durable_ack=local` (off by default
too). Both sync groups of batches. 4 s, the median of 2 runs, million rows per second:

| Producers, rows per batch | Ticklake with its log | QuestDB `adaptive` |
|---|---:|---:|
| 1, 1,000 | 0.28 | **1.50** |
| 1, 50,000 | **3.29** | 1.46 |
| 4, 10,000 | **3.31** | 1.05 |
| 4, 50,000 | **3.20** | 1.05 |

3.2 M rows/s of 44 bytes is all that this disk can write. With small batches a single producer waits for a sync each time.
Without those settings neither syncs. Then QuestDB can lose what it accepted if the machine goes down. A node that dies loses what it had
not published, but the producer still has those rows and sends them again, as long as it lives.

## Reads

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

The 100 newest rows of each of the 5,000 keys in the memory of the client. QuestDB has nothing like it.

| | p50 / p99 |
|---|---:|
| One row, from the producer until the mirror has it | 0.12 / 0.19 ms |
| Age of the newest rows, with a million rows per second in batches of 10 ms | 3.1 / 13.4 ms |
| Rows of a key, out of the mirror | 0.014 / 0.033 ms |
| Last row of every key, out of the mirror | 0.09 / 1.9 ms |

Before this run a mirror cut each batch into pieces, one per key, and was 2.7 **seconds** behind under that load.

## A batch every 1, 10, 100 or 1,000 ms

One producer that gives away at the end of each window what came in it. Milliseconds from the end of the window, p50 / p99. The
oldest row has waited for the window as well. "Seen": a subscriber of Ticklake has the rows, or a client that asks QuestDB for
its newest time every millisecond finds them. Ticklake: the median of 3 runs; QuestDB: one.

| Rows per second | Window | Ticklake accepted | Ticklake seen | QuestDB accepted | QuestDB seen |
|---|---|---:|---:|---:|---:|
| 100,000 | 1 ms | 0.22 / 0.29 | **0.26 / 0.34** | 0.32 / 9.97 | 2.13 / 17.3 |
| | 10 ms | 0.57 / 0.93 | **0.67 / 1.04** | 0.40 / 3.06 | 1.91 / 12.3 |
| | 100 ms | 2.81 / 4.09 | **3.18 / 4.46** | 1.48 / 4.85 | 3.39 / 10.8 |
| | 1 s | 17.1 / 17.6 | 20.4 / 22.6 | 9.54 / 10.7 | **12.8 / 13.7** |
| 1,000,000 | 1 ms | 0.44 / 5.98 | **0.51 / 6.21** | 0.32 / 28.7 | 1.60 / 32.7 |
| | 10 ms | 2.00 / 5.18 | **2.32 / 5.90** | 1.08 / 3.14 | 2.32 / 5.80 |
| | 100 ms | 16.2 / 30.4 | 20.3 / 36.9 | 9.03 / 12.1 | **11.6 / 14.6** |
| | 1 s | 174 / 185 | 244 / 250 | 89 / 98 | **103 / 112** |

* Up to a million rows per second a window of 1 ms is enough, and a longer one only makes rows older. What it saves is CPU
  of the node: at 100,000 rows per second 1.6 s per million rows with 1 ms, 0.73 with 10 ms, 0.48 with 100 ms.
* For the greatest speed batches of 10,000 to 50,000 rows are best. Of 200,000 they are no faster.
* QuestDB uses about 6 of the 8 cores as soon as rows come, also without anybody who asks, and half a core when nothing happens.
  A node uses 0.07 cores for 100,000 rows per second in windows of 10 ms, and none when nothing happens.
* In its durable mode QuestDB does not keep up with 100,000 rows per second in windows of 10 ms here. With 100 ms it answers
  in 68 ms.

## Publishing to S3, and how often

S3 Express in the same zone, against the disk. 20 s with 4 producers and batches of 50,000; one run each. "Seen" is with one
producer of a million rows per second and windows of 10 ms.

| Publish after | | Accepted | Durable | Seen, p50 / p99 |
|---|---|---:|---:|---:|
| 250 ms or 64 MB | disk | 6.69 | 6.59 | 2.4 / 5.8 |
| | S3 | 6.26 | 6.17 | 2.4 / 6.0 |
| 1 s or 64 MB (the default) | disk | 6.61 | 6.30 | 2.4 / 15.5 |
| | S3 | 6.34 | 6.07 | 2.4 / 11.8 |
| 5 s or 512 MB | disk | 6.44 | 5.28 | 2.5 / 12.0 |
| | S3 | 6.18 | 5.14 | 2.5 / 70.4 |
| 15 s or 2 GB | disk | 4.24 | 2.69 | - |

* S3 costs 3 to 6% of the speed, and nothing of the usual latency.
* To publish less often is worse: there is more to do at once, and live rows wait for a core meanwhile. 250 ms is as fast as 1 s,
  but makes four times as many files and requests.
* 15 s on S3 was not measured: the time of the run was over.

## What this found

* **Memory was not shared between tables.** A node could only drop published rows of the table that was being written. Once
  other tables had filled its memory, that table published each batch by itself: 0.5 M rows/s in place of 12 with few keys,
  and 0.02 in place of 1.1 with wide rows. Now the oldest published rows of any table leave.
* **Too many rows make a producer wait for long at once.** When the memory is full of rows that are not published, the next batch
  waits until all of them are. In the run of 10 keys a write waited for about 12 s. Mended since.
* **A producer has one batch on its way.** This is what remains between 1 and 10 M rows/s with batches of 100.

Not measured: producers and servers on machines of their own, several nodes, S3 Standard, a faster disk for QuestDB, and
QuestDB with its table on object storage, which is in its Enterprise version only.
