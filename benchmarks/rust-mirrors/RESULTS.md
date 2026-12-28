# How many mirrors a node can serve

2026-12-28, one m6i.2xlarge (4 cores, 8 vCPU). One node with its usual settings (TLS, a log on the disk, tables on S3 Express) on 2 cores,
one producer on half of a core, the receivers on the rest. A table of 5,000 keys, rows of about 41 bytes. Runs of 20 s.

```bash
cargo run --release -- case s3://bucket/testing/ticklake-<run-id> count=1000 want=own
```

A receiver is a subscription with a connection of its own, as if each were another program. A mirror is a subscription with a memory in the
client, so the node cannot tell them apart. At the end every receiver must have had exactly the rows written for it: so it was in all runs
but those below in which something goes wrong.

* *Late*: from when a row should have been sent until a receiver had it.
* *Producer*: how long it took to write 20 s of rows. More than 20 s means that the node could not keep up, and that everybody was late.

## Each receiver wants 10 keys of its own

100,000 rows/s, in batches of 10 ms. Three runs with 300, 500 and 1,000 receivers, of which the
middle one is shown, two with 200 and 400, and one with the others.

| Receivers | Late, p50 | Producer | CPU of the node, cores |
|---:|---:|---:|---:|
| 10 (10 s) | 0.7 ms | keeps up | 0.10 |
| 100 | 1.7 ms | keeps up | 0.58 |
| 200 | 2.9 ms | keeps up | 1.1 |
| 300 | 4.3 ms | keeps up | 1.6 |
| 400 | 5.6 ms | keeps up | 2.1 |
| 500 | **0.25 s** | 20.5 s | 2.6 |
| 1,000 | **13 s** | **46 s** | 2.5 |
| 2,000 | **38 s** | **93 s** | 2.5 |

**The limit is about 400 on this machine, and beyond it the node takes fewer rows from the producer.** With 1,000 it accepts 43,000 rows/s, and
with 2,000 it is 21,000. The node had 4 vCPU and used 2.5.

It depends on batches and rows as well:

| | Receivers | Late, p50 | Producer |
|---|---:|---:|---:|
| 100,000 rows/s, batches of 100 ms | 1,000 | 30 ms | keeps up |
| | 3,000 | 1.9 s | 23.6 s |
| 1 M rows/s, batches of 10 ms | 100 | 3.9 ms | keeps up |
| | 200 | 7 ms | keeps up |
| | 300 | 1.4 s | 22.8 s |

## What it comes from

100,000 rows/s, batches of 10 ms:

| | Receivers | Late, p50 | Producer | CPU of the node |
|---|---:|---:|---:|---:|
| each its own 10 keys | 1,000 | 13 s | 46 s | 2.5 |
| all the **same** 10 keys | 1,000 | 22 ms | keeps up | 2.0 |
| keys that have no rows | 1,000 | - | keeps up | 0.65 |
| keys that have no rows | 5,000 | - | at its limit: 0.6 s to accept a batch | 1.2 |
| each its own 10 keys, 500 connections | 500 | 0.25 s | 20.5 s | 2.6 |
| each its own 10 keys, **1 connection** | 500 | 8 ms | keeps up | 2.2 |

* **What stops the producer is looking for the rows of each different selection**, one after another, while the table is locked. Each selection
  costs about 23 µs for a batch of 1,000 rows. 1,000 of them take 23 ms, and a batch comes every 10 ms. Receivers that want the
  same share that work, and 1,000 of them do not delay the producer.
* **Connections cost something, and are not the limit**: with 500 receivers one shared connection saved 15% of the CPU of the node.
* **Receivers without new rows cost too**, because each batch wakes all of them.

## Receivers that want all rows

| Rows/s | Receivers | Sent | Late, p50 | CPU of the node |
|---:|---:|---:|---:|---:|
| 100,000 | 1 | 4 MB/s | 0.6 ms | 0.08 |
| 100,000 | 30 | 123 MB/s | 1.0 ms | 0.24 |
| 100,000 | 100 | 410 MB/s | 2.0 ms | 0.61 |
| 100,000 | 200 | 820 MB/s | 3.5 ms | 1.1 |
| 1 M | 1 | 41 MB/s | 1.7 ms | 0.42 |
| 1 M | 10 | 410 MB/s | 2.4 ms | 0.66 |
| 1 M | 30 | 1,230 MB/s | 3.5 ms | 1.1 |

They have the same selection, so the CPU is no problem. Here everything is on one machine. **Between machines the network would be the limit**:
1,230 MB/s is a full connection of 10 Gbit/s.

## Memory, connections and S3 when nothing is written

| Receivers | Memory of the node | Until all were there | CPU of the node | Requests to S3 |
|---:|---:|---:|---:|---:|
| 0 | 36 MB | | | |
| 1,000 | 85 MB | 2.7 s | 0.01 | 700 a second |
| 5,000 | 306 MB | 8.9 s | 0.05 | 3,600 a second |

* **A connection takes about 50 kB** in the node.
* **Each receiver asks S3 about 0.9 times a second** when rows come, and 0.7 times when not: every 2 s it reads which nodes there are and
  who owns the keys. 1,000 receivers make about 78 million requests a day.

## When something goes wrong

**The node is killed** and started again at once, 100,000 rows/s in batches of 100 ms:

| Receivers | First with new rows | Middle | Last | |
|---:|---:|---:|---:|---|
| 300 | 12.1 s | 12.1 s | 12.1 s | one run |
| 1,000 | 16 s | 23 s | 25 s | two runs |
| 2,000 | 11 to 20 s | 15 to 35 s | 27 to 41 s | three runs |

About 10 s of it is the time until the node may take its keys again. The rest is that all come back at once and read what they missed from
S3. The memory of the node went to 1.1 to 1.8 GB with 1,000 and more. Nobody missed a row, but then most receivers, or all,
had some rows twice, which can happen by design after a node dies. The receivers used most of their cores then, so with more machines this may be faster.

**Files run out.** Many systems let a process open 1,024. With 1,500 receivers about 1,010 got in. The other 490 waited for as long as the test ran, without an
error. **And the node was slow for all**, because it could not open files and connections of its own: 20 s of rows took 23 to 52 s to write (three runs).

**Receivers that stop asking.** 50 of them, each with another half of the keys, at 1 M rows/s: the node went from 1.2 to 3.8 GB. Each may have
64 MB waiting, and `memory_bytes` does not count that. The producer kept up, but waited 0.8 s for a batch.

## What was not measured

* Receivers on other machines, and more than one node. Then each receiver has a connection to every node, and each node does
  only its part of the rows.
* 1,000 receivers with equal keys used all cores of the receivers, so the node may serve more of them.
* From 100 receivers on, the slowest 1% of the batches often took 200 to 250 ms, for the producer too. Not with one receiver. Why is not known.
* The machine had another job, which was idle: 5 to 6% of the CPU was in use before each run.
