# How many mirrors a node can serve

2026-12-28, one m6i.2xlarge (4 cores, 8 vCPU). One node with its usual settings (TLS, a log on the disk, tables on S3 Express) on 2 cores,
one producer on half of a core, the receivers on the rest. A table of 5,000 keys, rows of about 41 bytes. Runs of 20 s.

```bash
cargo run --release -- case s3://bucket/testing/ticklake-<run-id> count=1000 want=own
```

A receiver is a subscription with a connection of its own, as if each were another program. A mirror is a subscription with a memory in the
client, so the node cannot tell them apart. At the end every receiver must have had exactly the rows written for it: so it was in all runs
but those below in which something goes wrong.

* *Late*: from when a row should have been sent until a receiver had it, p50.
* *Producer*: how long it took to write 20 s of rows. More than 20 s means that the node could not keep up, and that everybody was late.
* *Before*: the same day, before the node was changed as told below.

## Each receiver wants 10 keys of its own

100,000 rows/s, in batches of 10 ms. The middle of three runs from 500 to 3,000 receivers, two with 200, one with 100 and 5,000.
Before: three with 500 and 1,000, else one or two.

| Receivers | Late | Producer | CPU of the node, cores | Late, before | Producer, before |
|---:|---:|---:|---:|---:|---:|
| 100 | 1.3 ms | keeps up | 0.60 | 1.7 ms | keeps up |
| 200 | 2.1 ms | keeps up | 1.1 | 2.9 ms | keeps up |
| 500 | 13 ms | keeps up | 1.8 | 250 ms | 20.5 s |
| 1,000 | 33 ms | keeps up | 2.1 | 13 s | 46 s |
| 2,000 | **69 ms** | keeps up | 2.6 | 38 s | 93 s |
| 3,000 | 1.6 s | 22.4 s | 2.7 | - | - |
| 5,000 | 11 s | 42 s | 2.7 | - | - |

**A node on 2 cores serves about 2,000 of them. It was 400 before.** With more, it takes fewer rows from the producer. Several nodes divide
the keys of a table, and so this work.

It depends on batches and rows as well:

| | Receivers | Late | Producer | Late, before | Producer, before |
|---|---:|---:|---:|---:|---:|
| 100,000 rows/s, batches of 100 ms | 3,000 | 66 ms | keeps up | 1.9 s | 23.6 s |
| | 5,000 | 138 ms | keeps up | - | - |
| 1 M rows/s, batches of 10 ms | 200 | 3.5 ms | keeps up | 6.7 ms | keeps up |
| | 300 | 9.4 ms | keeps up | 1.4 s | 22.8 s |
| | 1,000 | 63 to 108 ms | keeps up | - | - |

**What was changed:**

* The node looked for the rows of each different selection, one after another, while the table was locked: 23 µs for each and a batch of 1,000 rows.
  Now it looks at each row once, and knows who wants it. The rows are copied later, without the lock.
* Every batch woke all receivers, also those without rows. Now it wakes only those that get some.
* An answer costs the node about 70 µs, however few rows it has. So when many receivers are active, each gets the rows of several
  batches at once. That is why 1,000 receivers have their rows after 33 ms and not after 2, and why the producer can go on.

## What it depends on

100,000 rows/s, batches of 10 ms:

| | Receivers | Late | CPU of the node | CPU, before |
|---|---:|---:|---:|---:|
| all the same 10 keys | 1,000 | 22 ms | 1.3 | 2.0 |
| each its own 10 keys, one connection for all | 500 | 13 ms | 1.6 | 2.2 |
| keys that have no rows | 5,000 | - | 0.21 | 1.2 |

Connections are not the limit: 500 receivers cost 1.8 cores with a connection each, and 1.6 with one for all.

## Receivers that want all rows

| Rows/s | Receivers | Sent | Late | CPU of the node |
|---:|---:|---:|---:|---:|
| 100,000 | 1 | 4 MB/s | 0.6 ms | 0.07 |
| 100,000 | 100 | 410 MB/s | 1.9 ms | 0.58 |
| 100,000 | 200 | 820 MB/s | 3.2 ms | 1.1 |
| 1 M | 30 | 1,230 MB/s | 3.7 ms | 1.1 |

They have the same selection, so the CPU is no problem. Here everything is on one machine. **Between machines the network would be the limit**:
1,230 MB/s is a full connection of 10 Gbit/s.

## Memory and S3 when nothing is written

| Receivers | Memory of the node | Until all were there | CPU of the node | Requests to S3 a second | Requests, before |
|---:|---:|---:|---:|---:|---:|
| 5,000 | 427 MB | 7.6 s | 0.14 | 0 | 3,600 |

A connection takes about 80 kB in the node, because each receiver now asks its scheduler who is there, too, once every 2 s. Before it read
that from S3. With one node, the scheduler is that node.

## When something goes wrong

**Files run out.** For the system each connection is an open file, and many let a process open 1,024. A node now raises this to 128 K if the system lets
it. With such a soft limit of 1,024, all of 1,500 receivers got in, and the producer kept up. Where 1,024 is all that the system gives, 766 got in, and the
others are told that the node is full. Rows were 11 ms late, and the producer kept up. Before, 1,010 got in, the others heard nothing, and the node
was slow for everybody, because it could not reach S3 any more: 20 s of rows took 23 to 52 s.

**Receivers that stop asking.** 50 of them, each with another half of the keys, at 1 M rows/s: the node had 0.9 GB. Before it went to 3.8 GB. What waits for all
receivers of a table together is now at most half of `memory_bytes`. The one with the most loses its place first, and reads the files when it is back.

**The node is killed** and started again at once, 100,000 rows/s in batches of 100 ms:

| Receivers | First with new rows | Middle | Last |
|---:|---:|---:|---:|
| 300 | 12 s | 15 s | 15 s |
| 1,000 | 16 s | 23 s | 25 s |
| 2,000 | 22 s | 35 s | 40 s |

This has not become faster. About 10 s of it is the time until the node may take its keys again. The rest is that all come back at once and read what
they missed from S3. Nobody missed a row, but most receivers, or all, had some rows twice, which can happen by design after a node dies. The
receivers used most of their cores then, so with more machines this may be faster.

## What was not measured

* Receivers on other machines, and more than one node. Then each receiver has a connection to every node, and each node does
  only its part of the rows.
* In many runs the slowest 1% of the batches took 100 to 800 ms, for the producer too, and more often with many receivers. Why is not known.
* The machine had another job, which was idle: 5 to 6% of the CPU was in use before each run.
