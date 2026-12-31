# How Ticklake works

[Documentation](README.md) / Architecture reference

Read the guarantees, design choices and limitations before deploying. For runnable examples, use the
[Python guide](guide-python.md). For a specific incident, start with the [failure table](#22-what-happens-when).

| Topic | Sections |
| --- | --- |
| Evaluate | [What it promises](#1-what-it-promises) &middot; [The main choices](#2-the-main-choices) &middot; [What is missing](#3-what-is-missing) |
| Components and storage | [The parts](#4-the-parts) &middot; [What is on the store](#5-what-is-on-the-store) &middot; [Tables](#6-tables) |
| Write history | [Commits](#7-commits) &middot; [Bulk writes](#8-bulk-writes) |
| Live cluster | [Nodes](#9-nodes) &middot; [Producers](#10-producers) &middot; [From memory to Iceberg](#11-from-memory-to-iceberg) &middot; [The scheduler: who owns what](#12-the-scheduler-who-owns-what) |
| Query and follow | [Reads](#13-reads) &middot; [Subscriptions, mirrors and replays](#14-subscriptions-mirrors-and-replays) &middot; [Matrices and windows](#15-matrices-and-windows) |
| Market data | [Bars](#16-bars) &middot; [Order books](#17-order-books) &middot; [Finance functions](#18-finance-functions) |
| Operations | [SQL, gateway, metrics and commands](#19-sql-gateway-metrics-and-commands) &middot; [Access and encryption](#20-access-and-encryption) &middot; [Maintenance](#21-maintenance) |
| Troubleshoot | [What happens when…](#22-what-happens-when) &middot; [Limits and settings](#23-limits-and-settings) |
| Evidence | [How it is tested, and how fast it is](#24-how-it-is-tested-and-how-fast-it-is) |

## 1. What it promises

1. **A confirmed row is not lost, as far as it was confirmed.** There are three levels:

   | Level | How you know | What it survives |
   |---|---|---|
   | Queued | `write` returned, with `ahead` set | nothing: the process has the rows |
   | Received | `write` without `ahead`, or `receive` | the loss of the node, as long as the producer lives, because it sends the rows again. With a log on the node's disk, also the loss of the producer, if that disk comes back |
   | Durable | `flush` | the loss of every machine. The rows are on the store |

2. **No live row is stored twice**, whatever is repeated, moved or restarted, as long as its producer process lives. A new
   process that sends the same rows again stores them again, unless the table has unique rows.
3. **A read has every row that was received before it began, each once.** If it cannot be sure, it fails with `Unavailable`. It
   never gives an incomplete answer that looks complete.
4. **A commit is atomic for one table.** Readers see all of a bulk load or nothing. A batch of live rows whose keys
   are on several nodes becomes visible node by node.
5. **A key has one producer** for live rows.
6. **The store is the only shared state.** Without any node, all durable data can be read, and bulk writes work.

It chooses correctness over availability: while it is not clear who owns a key, writes of that key wait.

## 2. The main choices

| | How | Why |
|---|---|---|
| Recent data | nodes write files that Iceberg takes as they are | fewer uploads, and no second format |
| A row's identity | none. Batches have numbers, and each commit says how far it has each node's | tables hold only your columns |
| Key | any columns, integers or text | each table has its own idea of a series |
| Finding a key | a list of all series next to each table | a lookup by key alone is as fast as with its cluster |
| Moving keys | publish what is in memory, then switch | simple to get right. **The new node's memory starts empty**, so its first reads of these keys use files. `recent` asks all nodes, so it still finds the rows in the old one, unless that has left or died |
| When keys move | bytes that came in and that went to subscribers: 1.5 times the least busy node, for 30 s | published rows leave memory when room is needed, so memory needs no moves. |
| A dead node | seal its files on the store, and take over | 6 s, and 14 to 15 s if it was the node that leads ([measured](../benchmarks/rust-questdb/RESULTS.md)). Still safe if the node was only slow |
| Producer's buffer is full | wait, or with `overflow="drop"` never wait and drop the oldest | the safe way is the default, and each producer chooses |
| Incomplete reads | an error | nothing incomplete can pass for complete |
| Bars | computed and kept by the node that owns the key. Bars with a function of yours, and bars of tables with unique rows, are computed by the scheduler and by readers | `ticklake node` has no functions, and a new row can take the place of one that a bar has already |
| Transport | own frames over TCP with TLS | as fast as ZeroMQ between machines, and it never drops silently ([measured](../benchmarks/rust-questdb/RESULTS.md)) |
| Bulk writes by many processes | `stage` gives file descriptions, `publish` adds them all | no state to clean up |
| Matrices | ordinary tables | the columns for the series and the date are 0.1% of the files |

## 3. What is missing

### Roadmap

| Area | Direction |
|---|---|
| Node-to-node replication | Deferred to keep v1 simple. Today the producer keeps a copy of each batch until the owning node publishes it to S3. We plan to keep an additional copy on another node so it can recover unpublished batches if both the producer and the owner fail. S3 publication would still mark the batch as durable. |
| Vortex data files | We plan to wait for native Apache Iceberg support for Vortex so we can use a standard table layout and avoid a Ticklake-specific format. |
| Direct S3 reads on your CPU or GPU | The goal is to let you choose which hardware on your own machine handles a read, whether you run SQL locally or use the Ticklake package. Ticklake would fetch only the data you need directly from S3, then decompress and decode it on your chosen device. For AI training or numerical calculations, you could read compressed data into GPU memory and use it there without copying expanded batches from the CPU. We’ll evaluate Vortex for this once Apache Iceberg supports it natively. |
| Key numbers for producers | An idea for later. A node would give each key a number, and producers would send that number with the rows grouped by key, so the node need not look up the key of each row. In a prototype on 2026-12-30 a burst of 4 s took 29.1 in place of 21.4 M rows/s, the node used a fifth less CPU and messages were 38% smaller. What is sustained hardly changed, because S3 limits it. |
| Semi-dense files | Evaluated for financial matrices and deferred. The prototype accelerated sparse reads, but the benefits across a full backtest dataset did not justify maintaining a custom layout. |
| PostgreSQL wire protocol | Planned. The goal is to let PostgreSQL clients query Ticklake through familiar drivers. Today, use [DataFusion or Arrow Flight SQL](sql.md). |

### Why semi-dense files help financial workloads

A backtest can span decades while individual instruments trade for only part of that period. Stocks list and
delist, options expire, and index constituents change. A full matrix reserves a column for every instrument
across the entire calendar, even when a column is empty for years.

The semi-dense prototype divided the calendar into 270-date partitions. Within each partition, each group of
fields kept only instruments with at least one observation. Prices and index weights could therefore use
different sets of columns. A reader placed the retained columns back into the full matrix, preserving missing
values and the original instrument order.

For example, an index with 500 constituents on each date used about 1,100 distinct instruments per partition
as membership changed. Its weights could skip most of the 34,000 instruments in the dataset.
This reduces work when loading weights for portfolio risk calculations. Keeping the dates aligned also lets
a backtest compare weights with returns without pivoting individual observations into a matrix.

### Why Ticklake still writes standard Parquet

The [matrix layout benchmark](../benchmarks/matrixwrite/RESULTS.md) compared Python prototypes on synthetic
data covering 5,000 dates, 34,000 instruments and 11 fields. Each variant ran on an AWS m8i.xlarge with local
disk. The results are medians of three runs. Lower is better for every measure.

| Measure | Aligned Parquet (C-order input) | Semi-dense Parquet |
|---|---:|---:|
| Write all fields including disk sync, 4 threads | 50.7 s | 37.8 s |
| Read all fields with a cold cache, 4 threads | 45.3 s | 41.8 s |
| Read the sparse field alone, 1 thread | 1.2 s | 0.2 s |
| Stored size | 6.88 GB | 6.72 GB |
| Peak memory during reads, 4 threads | 2,207 MB | 2,384 MB |

The prototype used Parquet files, but reconstructing each matrix required custom rules for sharing axes
across files and mapping each field group back to the full list of instruments. Other readers would need those rules too.
Writes and sparse reads improved, but reading all 11 fields saved only 3.5 seconds and used more memory.
Empty columns already compress well in Parquet, so storage fell by just 0.16 GB. For now we prefer the
interoperability of ordinary Iceberg tables. The study did not measure the current Rust engine or S3 performance.

### Follow-up on S3 Express

A separate [experimental index study](../benchmarks/rust-indexes/RESULTS.md) tested 3,780 weekdays and 34,000 securities on an AWS m6i.2xlarge. With weights rounded to ten decimal places, median full-index reads took 0.65 s for ordinary Parquet, 0.71 s for semi-dense Parquet and 0.34 s for Vortex. Lower is better. The Vortex reader skipped Iceberg snapshot and file discovery. Semi-dense and Vortex readers were experimental. Ticklake uses ordinary Parquet.

### Other limitations

| Area | Current status |
|---|---|
| Forgetting series | a key becomes free (section 10), but the list of series only grows, and a node remembers each key that it saw until it starts again |
| Distributed compaction | The node holding the scheduler lease compacts tables one at a time during [scheduled maintenance](#21-maintenance). |
| Query workers | `split` divides a read, and you run the parts on your own worker pool |
| Detecting gaps in a feed | none, except in order books (`unknown`) |
| Thousands of mirrors or subscribers with different keys | about 2,000 on a node with 2 cores, at 100,000 rows/s in batches of 10 ms. With more it takes fewer rows from producers ([measured](../benchmarks/rust-mirrors/RESULTS.md)). Those that want the same keys share the work, and more nodes divide it |
| Row ids of Iceberg v3 in compactions | not kept. Nothing here uses them |
| GPU acceleration | Ticklake currently decompresses data on the CPU. Applications handle transfers to GPU memory. |
| Measured on S3 Standard, with more than three nodes | not yet |
| Bars on more than one core | a node folds bars with one core, about 13 M rows/s. Bursts of several producers wait for it |

## 4. The parts

```text
        ticklake-py (Python)   ticklake (program, TCP)   ticklake-sql   ticklake-gateway
                    └───────────────┬──────┴──────────────────┴───────────────┘
                              ticklake-node      nodes, producers, reads, subscriptions, scheduler
                    ┌───────────────┼───────────────┐
              ticklake-table   ticklake-control   ticklake-finance
              rows to files    leases, documents  joins, sessions, books
                    │               │
              ticklake-iceberg      │              catalog and commits, on iceberg-rust
                    └───────┬───────┘
                      ticklake-store ── ticklake-s3          one interface: S3, a directory, memory
                      ticklake-core                          keys, intervals, clocks, errors
```

`ticklake-sim` runs whole clusters in simulated time, and `ticklake-conformance` runs scenarios that do not
depend on a language.

Queries run in the process that asks. SQL is a crate of its own because DataFusion is larger than everything else together.

## 5. What is on the store

A lake is one prefix. Everything a cluster knows is here:

| Object | What it is | Who writes it |
|---|---|---|
| `catalog.json` | names of tables and where they are | whoever creates or drops a table |
| `<namespace>/<table>/metadata/vN.metadata.json` | the versions of an Iceberg table | commits |
| `<namespace>/<table>/data/…parquet` | data files | nodes, bulk writes, compaction |
| `<namespace>/<table>__series/…` | the list of a table's series, itself an Iceberg table | whoever writes a new series |
| `nodes/manifests/<table>/<life>.json` | the files that one life of a node has published | that node, and at the end whoever seals it |
| `nodes/ended/<table>/<node>.json` | the newest life of a node whose manifest was deleted, and for 30 days how far each life and its producers got. The file stays | the scheduler |
| `nodes/<node>/lease.json` | a node's sign of life | that node, every 4 s |
| `scheduler/lease.json` | who leads, its address and term | nodes |
| `scheduler/cluster.json` | the nodes and their addresses | the scheduler |
| `scheduler/placement/v1/tables/<table>.json` | which node owns which keys | the scheduler |
| `scheduler/orphans/<table>.json` | files that nothing names, and since when | the scheduler |
| `access/rights.json` | names and rights, if there are any | `ticklake grant` |

Names of tables and nodes in paths are hashed. **Every change is a conditional write**: create only if absent, or replace only
if unchanged. When a lake is opened, Ticklake tests that the store really refuses such writes, and refuses to work if not.

Leases compare clocks. The scheduler's lasts 12 s, and its holder stops 3 s before it ends. So clocks may differ by up to 3 s.

## 6. Tables

**Identity.** `cluster_by` and `key` together name a series. Both come with every row. If one key comes with two clusters, that
is two series, and nothing warns of it. Keys are 32 or 64-bit integers or text, and never null.

**Placement.** The identity is hashed to a position of 64 bits. The upper half comes from the cluster, and the lower one from
the whole identity, so a cluster is one range. Nodes own ranges.

**The list of series.** `<table>__series` has a row for each series and its producer. A series is listed before its first row
can be seen, so a reader that knows only the key finds its cluster there. The list is never shortened. A bulk write reads only the part
of the list that can have its series, such as that of one index, so other keys do not slow it down. A node knows the whole list, and reads
only the files that are new. The small files of the list are
joined when there are 32. **Each live batch with a new key waits for a commit to the list**, so a thousand new keys in one batch cost
as much as one, and a thousand batches with one new key each cost a thousand times that.

**Partitions** are Iceberg's: `partition_by` takes any columns as they are (`identity`), or their `bucket`, `truncate`, `year`,
`month`, `day` or `hour`. By default the day of `time`. Partitions have no manifests of their own: each commit writes one manifest
with all the files that it adds, and once there are 100 small ones, a commit joins them. A read opens only the manifests whose
partitions can have what it asks for.

**Goals.** With `auto(bytes=…)` or `auto(keys=…)`, Ticklake chooses: the longest of year, month and day that fits, and then
buckets of the key column with the most values (up to 4,096). It measures before the 1st, 2nd, 3rd, 5th, 9th … bulk write, and every
64th. It changes only if half and twice the data would need something else too, and it becomes coarser only after 7 days of data.
Existing files keep their partitions until a compaction. Live rows alone do not trigger a measurement: only bulk writes do.

**Files.** Sorted by cluster, key and time, or by time first. By default they grow to 256 MB, and end between two series.
Parquet with zstd level 1. Times and decimals are stored as differences, and columns of doubles that mostly differ get no
dictionary. Row groups have about a million rows at most, so a read of one key needs few of them. Iceberg's own `write.parquet.*`
properties of the table are respected.

**Kinds of columns.** Integers, floats, decimals, text, dates, and timestamps in micro- or nanoseconds are tested. Tables are Iceberg format 2, and 3 if a column needs nanoseconds.

| Option | Behaviour |
|---|---|
| `unique` | one row for each series and time. The newer one wins, also if a key has moved to another node in between. Such live rows go to Iceberg in one commit for each second, and not all together, because files of one commit have no order. Old copies stay in files until a compaction, and reads leave them out. Iceberg does not enforce uniqueness, so other engines can see the old copies until then |
| `known_at` | a timestamp that says when each row became known. Rows without it get the time of writing, once, so a repeated batch keeps it |
| `keep_days` | files whose rows are all older are removed. Single rows are not |
| `keep_bytes` | while the files of the newest snapshot have more bytes, those of the oldest day are removed. Never those of the newest day, or of today if some rows have a later time |
| `keep_commits_days`, `keep_commits_bytes` | when old snapshots are forgotten. The bytes are those of files that no newer snapshot than the forgotten ones has |
| `units` | an integer column counts parts of 1. Matrices show the real value, and other engines see the count |

**Dropping a table.** The scheduler takes the name away and waits until every node has let go of the table, with the rows that are not in
Iceberg yet. The files stay, and block the name for another table. With `delete_files` the client then deletes the manifests of the nodes,
the files, and the versions of the metadata last. As long as one of those is there, no table can be made in its place, so a deletion that stopped half way
cannot damage a new table. If no scheduler runs, the client does it alone. The log of a node belongs to one table and not
to its name, so a new table never gets rows of the old one. All nodes must be newer than 0.1.0 for this. If another engine drops a table, the nodes notice it within 30 s.

There is no command to add or rename columns yet. If another engine does it, reads handle it, but nodes and producers that have
the table open go on with the old columns until they start again.

### Many indexes in one table

Take weights with `cluster_by="index_id"`, `key="security_id"` and `partition_by=["index_id", year("date")]`. A partition is only a value
in a manifest and a folder of files. What a call costs depends on what else it must look at:

| | What it reads of the table | Grows with the number of indexes? |
|---|---|---|
| Write an index | the version of the table, and the part of the list of series with this index, to see which of its securities are new | no: files of the list that cannot have this index are left out |
| Commit it | the list of manifests | hardly: a manifest for each commit, until 100 small ones are joined |
| Read an index | the version, the list of manifests, the manifests that can have this index and these years, and then its files | hardly: a joined manifest names files of many indexes, but these are only names |
| Read by `security_id` alone | the list of series, to find its indexes | yes |
| Read without saying which index | everything | yes |

**Why there is a list of series**: it finds the indexes of a security that is given alone, it says which producer writes a series live, and
it gives a matrix its columns if you name none. A read that names index and security does not need it.

* **The list is looked up by the column in which the new series have the fewest values**, here the index. If that is more than 64 values,
  as in one write of 1,000 indexes, the whole list is read once.
* **Files of the list with 100,000 rows or more are never joined again**, so joining does not become slower as the table grows.
* **Manifests are chosen by what they say of their partitions**: the lowest and the highest index and time. With `bucket` it is the
  lowest and highest number of a bucket.
* **Commits to one table are serial**, whatever the partition, because each makes the next version of the table. Many writers should
  `stage` and `publish` once.

With 100 indexes of 34,000 securities and 15 years, the last index is written as fast as the first, and one index is read as
fast as if it were alone ([measured](../benchmarks/rust-indexes/RESULTS.md)).

## 7. Commits

A commit builds a snapshot on the newest version N, and creates `v(N+1).metadata.json` **if it does not exist**. If another
commit was faster, it starts again on that one: up to 100 times, waiting 5 to 250 ms.

* **Once.** Each change has an id in its snapshot. If the answer to a commit is lost, the retry finds its id and does nothing.
* **Watermarks.** Each snapshot says how far it has the rows of every life of every node. They never go back. Those of a life go
  a day after its manifest (section 21), or each start of a node would make every snapshot larger. Other engines do not write
  them, so those of the last commit of ours count. The property `ticklake.live` says which one that is, and it does not expire
  before the next one. If another engine removes that snapshot, reads and commits fail with an error: nobody could say which live
  rows the table has.
* **Terms.** Commits of the scheduler carry its term. One that was replaced and wakes up is refused.
* **Replace** removes the partitions that the new files are in. If somebody writes to them meanwhile, the replace fails and
  changes nothing, so a new file is never dropped: call it again. It is refused while files of an older kind of partition may
  have the same rows.

One table takes about 13 commits a second from one process. More
processes that commit to the same table at once make it slower, and not faster. That is why nodes never commit: the scheduler does it for all of them.

## 8. Bulk writes

See [parallel workloads](parallel-workloads.md) for staged archive imports, risk runs and worker retries.
The publication call below commits bulk files directly to Iceberg. Live nodes use a separate two-step path.

`write` (Rust: `Table::load`) takes a stream of any size:

1. A thread reads the source, a few batches ahead. Batches are checked, and small ones are joined to about 16 MB.
2. Each is divided by partition, on several cores.
3. Rows wait in memory by partition. About a third of `memory_bytes` (4 GB by default) is for waiting rows, and the rest for
   writing them.
4. A partition is written when it got no rows for a while, or when the memory is full: then one that got none lately, or else the
   largest. It is sorted, cut into files, encoded on all cores and uploaded, while the next rows are read.
5. At the end the new series are listed, and **one commit** adds all files.

| Case | What happens |
|---|---|
| Rows in the order of time | each partition is written once, in well-filled files |
| Rows in any other order | some partitions get several files, whose keys overlap. More memory makes fewer. Compaction joins them if there are many |
| The source fails, a value does not fit, the store fails | nothing is visible. Files that were written are deleted |
| The process dies | nothing is visible. Its files are deleted after a day |
| The same `id` again | the files are written again, but the commit does nothing |
| No rows | no commit |
| `replace` | the partitions of the new rows are emptied in the same commit. A partition without new rows stays |
| `unique`, and a partition does not fit in memory | the rows must come in the order of time. If not, it is refused, because nobody could say which copy is the newer one |
| Another load, or live rows, at the same time | both are kept. Commits wait for each other |
| Keys that a live producer owns | allowed. Bulk writes neither need nor change owners |

`stage` does steps 1 to 4 and returns descriptions of the files. `publish` adds those of all workers in one commit. A load must
be published within a day of its first file. If the partitions of the table changed meanwhile, `publish` refuses, and the files
must be staged again.

**Many workers can write the same partition at once.** They share nothing: the new keys of each worker
come back with its files, and `publish` adds them to the list of series. See the [multi-worker measurements](../benchmarks/rust-dask/RESULTS.md).

`write_matrix` is for dense data: section 15.

## 9. Nodes

A node keeps live rows in memory, answers for its keys, and writes files. Run it inside your program or as `ticklake node`.

**Lives.** Each start is a new life with a higher number and a manifest of its own. A life can be *sealed* by a conditional
write on the store. From then on that process can publish nothing, however late it wakes up. This, and not a clock, is what makes
a takeover safe.

**A batch of rows**, in this order: the node checks the schema, gives each series a number, checks that it owns the series and that
the producer does, waits for room, waits up to a second for the batches before it, and then takes the whole batch or nothing. It
also gives the rows to subscribers. With its log, it answers once the rows are on its disk, with one sync for all
batches that wait.

**Rows by series.** The rows of each series are by themselves in memory, one after another as they come, so mostly in the order of time.
A read of a series copies only its rows, and a segment is written series by series, without a sort. Several batches are copied at
once: each waits for the table only to get its number. A series has a lock of its own, and one producer, so only a reader or a
segment can be in the way. A row says in which batch it came. A batch can be read once all its rows are there, and all batches before it.
[What was measured](../benchmarks/rust-memory/RESULTS.md).

**While one part is written, the next one fills.** At 256 MB the rows of a table are closed, and new ones go to another part. Writers
wait for the store only if the memory of the node is full before that.

**Memory.** One limit for all tables of a node (1 GB by default). Published rows stay, because they make reads fast, and leave
when room is needed: the oldest of any table first. If only unpublished rows are left, whoever writes waits until one file is
published. **Accepted rows are never dropped.** The limit counts rows. Parsing, encoding and answers need more on top, so leave
the machine some room. A segment is encoded in pieces of 64,000 rows, so there is no second copy of its
rows, only the compressed files. There are about four, sent at the same time: one of up to 32 MB in one request, a larger one in parts while
it is made. The exceptions are tables with `unique` rows, those sorted by time first, and those divided by another column than the key and
the time: their segments are put together in memory before they are written.

**The log** is on by default, on the disk of the node, in a directory for each lake and name of a node. A node that restarts
publishes what its log has. If somebody took over meanwhile (after about 6 s), the log is thrown away, because the producers have
sent those rows elsewhere. That also holds for a disk that comes back months later, when the manifest of that life is long
deleted. It limits what a node can take to what its disk can write: 3.2 M rows/s
[on one disk](../benchmarks/rust-questdb/HISTORY.md). What follows a damaged record is not used: a
producer is told how far the node got, and would never send what is missing in between. An incomplete last write is normal after a
crash, because nobody was told of it. If more can be damaged, the log is kept as `damaged-…`, and the node says so.

**If the disk of the log fails or is full**, nothing is confirmed that is not safe. The node publishes what it has at once, confirms
those rows because they are on the store, and then tries the disk again. Until it works, writes take as long as an upload.

| Setting | Default |
|---|---|
| publish after | 30 s, or 256 MB |
| memory for rows | 1 GB |
| a subscriber may lag | 64 MB |

## 10. Producers

A producer belongs to one table and has a name. It sends each row to the node that owns its series, and numbers its batches for
each node.

* **It keeps every row until it is on the store.** If a node dies, it asks the store what that node had published, and sends the
  rest to the new owners.
* **`write` without `ahead`** returns when the nodes have the rows. With `ahead` it only checks the rows and queues them. A task
  joins what waits to about 1 MB, sends up to 8 batches to each node at once, and repeats what gets lost.
* **An error in the rows** (a missing column, a null key) shows at once, and those rows are not taken in. **Any other error** means
  that they are kept, and the next call goes on with them. So never write them again.
* **In doubt, it takes back.** If keys move while batches are on their way, it asks the node to void every batch that did not
  count, in one step. Only then do the rows go elsewhere.

**`flush`** asks the nodes to publish now, at most once a second, and waits for it. A producer also asks when the copies of what
the nodes have fill half of its buffer. So a small buffer costs more requests, but never waits for the 30 s.

**One producer for a key.** The first live row of a series claims it for that name, on the store. Another name gets `Claimed`: its
rows of that key are gone, and all its others are stored. For 5 seconds it does not even ask a node again. With `take_over` the
key changes hands, and the old producer is refused from then on.

**A key becomes free** in two ways. `retire` frees keys at once, for options that have expired. And if a producer sends nothing for
a key for `claim_idle` (8 hours, set for each table), the next one that writes it gets it. Nobody has to clean up: an idle key
changes hands only when somebody wants it. The node that owns the key counts the time, and starts again when it restarts or keys
move. The rows of a key stay in any case. If the old producer comes back while nobody has taken its key, it notices nothing.

**The same name twice.** The newer process wins, and the older one is refused.

**The buffer** (256 MB) is for rows that are not on the store yet. If it is full, `write` waits.

**With `overflow="drop"`, `write` never waits**, whatever the nodes do. When the buffer is full the oldest rows go, the safest first:

1. Copies of rows that a node has. They are lost only if that node dies before it publishes them.
2. Rows that nobody has. These are lost.

`lost` counts the rows that are really lost, also those of the first kind if their node did die. `ahead` means nothing here. Errors
come with a later call.

**When the producer dies**, rows that were only queued are lost. Rows that a node received are published by the node.

## 11. From memory to Iceberg

```mermaid
sequenceDiagram
    participant P as Producer
    participant N as Series owner
    participant S as Object store
    participant L as Scheduler
    P->>N: Send batch
    N-->>P: Received
    Note over P,N: A standard write can return here
    N->>S: Upload Parquet and publish manifest
    S-->>N: Manifest accepted
    N-->>P: Durable through this batch
    Note over P,S: Flush waits for durability
    L->>S: Commit file references to Iceberg
    Note over S,L: Other Iceberg readers see the files
```

A Ticklake reader can see a received row before it is durable. [Producer acknowledgements](#10-producers)
and the [failure table](#22-what-happens-when) describe what happens if a machine stops at each step.

1. **Publish**, every 30 s or 256 MB of a table, by each node: its new rows become sorted Parquet files (lz4, because they will be joined
   soon), and its manifest names them. **Now they are durable**, and every Ticklake reader sees them as files.
2. **Promote**, every 10 minutes, by the scheduler: one commit adds the files of all nodes to the Iceberg table. Nothing is copied. **Now
   any engine sees them.**
3. **Compact**, every hour, if there is enough to join (section 21).

A node also publishes when somebody calls `flush` or `promote`, when keys move, when it stops, and when the unpublished rows of all
its tables fill half of its memory: then the table that has most of them.

**What it costs.** Each time, a table needs one upload for each partition that got rows, one for each partition of its bars, and one
for the manifest. For a table with one partition a day and rows at all hours that is about 170,000 uploads a month for each node.
Every second it would be 5 million.

If publishing fails, the node keeps the rows and tries again. If promotion stops, nothing is lost and Ticklake readers notice
nothing. Other engines see older data, and the manifests grow.

## 12. The scheduler: who owns what

```mermaid
flowchart TD
    P["Producer"] -->|Series A| A["Node 1 and scheduler"]
    P -->|Series B| B["Node 2"]
    P -->|Series C| C["Node 3"]
    A -->|Files and manifest| S["Shared S3 bucket"]
    B -->|Files and manifest| S
    C -->|Files and manifest| S
    A -. Lease and placement .-> S
```

In this example, Node 1 owns series A and coordinates placement. The producer sends B and C directly
to their owners. Each node publishes its own files. See [multi-machine setup](guide-python.md#14-run-it-on-several-machines).

It is a role of the node that holds a lease. If that node dies, another one leads after about 12 s. **Writing, publishing and
reading go on meanwhile.** What waits: new nodes, failover, moves, new live tables and promotion.

**Who is there.** The list of nodes and the map of each table are on the store, so that the next scheduler finds them. A client looks there once, to
find the scheduler, and from then on asks the scheduler, which answers from its memory. It never says anything older than the store: while it changes
the list or a map it says nothing, because with an old map a reader could miss rows. A client that gets no answer reads the store
until it finds a scheduler again.

The hash space of each table starts as 64 intervals, shared equally.

| Event | What happens |
|---|---|
| A node joins | it takes its share from those with the most intervals. They publish what they have of it, and then it owns them |
| A node leaves (`leave`) | the same towards the others, and then it is off the list |
| A node stops (`stop`) and comes back | it keeps its keys. Writes of them wait. If it stays away for more than about 5 s, the others take over |
| A node dies | it misses three questions over at least 5 s. Its manifests are sealed, and its keys go to the others. Nothing waits for it meanwhile: a move from or to a node that does not answer is left for later |
| A node cannot reach the store for 10 s | it cannot publish, so it counts as dead |
| Nobody answers the scheduler | maybe the scheduler itself is cut off. Then a node is dead only if it also stopped renewing its sign on the store |
| One node has 1.5 times the traffic of the least busy one, for 30 s, and more than 10 MB in 10 s. What its subscribers get counts, once for each of them | one interval moves. If one interval alone is the load, it is split first |
| One key alone is too much for a node | nothing helps: a key is on one node |

A move takes about as long as publishing. Writes of the moving keys wait for it, and others do not notice.

## 13. Reads

```mermaid
sequenceDiagram
    participant Q as Query process
    participant N as Owners
    participant S as Store
    Q->>S: Resolve series and placement
    Q->>N: Ask for recent data
    N-->>Q: Unpublished rows and file references
    Q->>S: Read other manifests and the Iceberg snapshot
    S-->>Q: Metadata and watermarks
    Q->>Q: Exclude files already in the snapshot
    Q->>S: Fetch selected Parquet data
    S-->>Q: File contents
```

This sequence shows a live lake. A history-only lake skips the calls to owners.
For several readers that need the same view, [pin once and split the work](parallel-workloads.md#split-a-read-across-machines).

`read` does this, in the caller's process:

1. If only the key is given, find its cluster in the list of series. The answer is kept until the list changes.
2. Ask the nodes that own those series for what is not in Iceberg yet: rows for unpublished data, and names of files for the rest.
3. Read the manifests of all other lives.
4. Load the table. Leave out what its watermarks say it already has.
5. Read the files, straight from the store, and add the rows.

The order matters: nodes first, table last. So a row that is published or promoted meanwhile is seen in one place or the other,
and only once.

| Call | What it reads |
|---|---|
| `read` | by key, cluster and time |
| `last` | the newest row of each series. Without a `start` it reads the whole history of those series, so prefer a mirror or `recent` for live prices |
| `recent` | only the memory of the nodes. No store |
| `scan` | a Polars `LazyFrame`. Conditions on identity and time choose files, and Polars does the rest |
| `sql`, `sql_reader` | the same for DataFusion. Read-only |
| `pin` | one moment, for several reads. With `as_of`, the Iceberg table at that time, without live rows |
| `read_known` | what was known at a time, by the `known_at` column |
| `split`, `read_chunk` | a read in parts, for many machines |

**`scan` and `sql` do not load tables into memory.** Nodes give only their unpublished rows, at most 30 s of them. The files
stream from the store. In a table with `unique` rows, files that may hold copies of the same row are merged first, and each such
group is in memory. After a compaction few are left. In SQL each table of a statement is taken at its own moment, a fraction of a
second apart.

**If a node does not answer**, a read waits for up to 40 s, longer than a failover takes, and then fails.

## 14. Subscriptions, mirrors and replays

**A subscription** has a queue on every node, so keys can move without it noticing. It always has one question waiting at each
node. The node answers as soon as there are rows, and the next question confirms them. This behaves like a push, and loses
nothing if a message is lost. Subscribers that want the same rows share them on the node.

**There can be thousands.** The node knows for each series who wants it, so it looks at each row once, however many follow the table, and wakes
only those that get something. An answer costs it about 70 µs, however few rows it has. So with many active subscribers each gets the rows of several
batches at once, and answers take no more than about half of the CPU: more subscribers make rows later, and not the producers slower
([measured](../benchmarks/rust-mirrors/RESULTS.md)). A subscriber asks the scheduler every 2 s which nodes there are, and all of one client share the answer.

| Mode | Delay | Each row |
|---|---|---|
| default | a fraction of a millisecond | at least once. Copies are possible only after a node dies |
| `durable` | up to 30 s | exactly once |

| Event | What happens |
|---|---|
| The subscriber is slow, by more than 64 MB, or it has the most waiting when that of all together is half of the node's memory | the node drops its queue and says so. The subscriber reads what it missed from the published files and goes on |
| A node restarts, dies or joins | it takes a new place everywhere and catches up from the store |
| It does not ask for more than 2 minutes | its place is given up. When it asks again it catches up from the files of the last 10 minutes |
| It does not ask for longer than those | an error says that rows were missed: subscribe again with a `start` |
| The program restarts | the position is not stored. Start again with `start=` |

**A mirror** is a subscription with a memory: the newest rows of each series, by number or by age. With `start` it has the rows
since then when the call returns. Without it, only what comes from now on.

**A replay** gives stored rows in the order of time. It has one time partition in memory.

## 15. Matrices

`write_matrix` stores a row for each cell that has a value in some field. Any table with a time will do. Values are exact or
refused: a price that a decimal or a count of units cannot hold is an error.

`iter_matrix` reads dense grids over a calendar, in batches of consecutive rows, and `read_matrix` all in one. Values are decoded straight into the grids, on all cores,
and the caller gets these grids and no copies, in Python too. If a cell has several rows, the newest wins. On a calendar of days, a
table with finer times gives the last value of each day.

A task reads the next batches while you work: one by default, and never more than `prefetch`. A size in bytes (`batch_size`) counts
all fields and the rows that come again. Such batches end where a
file does if one ends near, because a file with rows in two batches is decoded twice. Each batch has memory of its own, so whoever
keeps an array keeps that batch and no more. Rows that come again (`overlap`) are copied from the batch before, on all cores, instead of
clearing them. The whole scan sees one moment of the table. Without a list of series it has a column for every series of the
table: for options, give the list.

A table with rows that another engine deleted one by one must be compacted before it can be read as a matrix.

## 16. Bars

A bar is one row for each series and time bucket. Buckets start at multiples of their length since 1970, in UTC. For buckets
that start at the open of a session, see section 18.

* **`aggregate`** computes bars now, from any rows.
* **`create_bars`** makes a table of bars. The node that owns a key keeps its bars.
* **`follow_bars`** computes any bars in the subscriber, without a table.

All three take the same definition, `Bars`. It is data: fields with an aggregation of a column or of arithmetic with columns
(`(ask - bid).mean()`), and arithmetic with aggregations (`max - min`). It is checked when it is made, and becomes a program in
which each column, expression and aggregation is there once, however many fields use it. `mean`, `var` and `std` need no
earlier rows, so nodes keep them too. `std` is that of a sample, and null for a single row.

**How a node keeps them.** A task folds each batch into the bars right after it was accepted, next to the write. A write does not
wait for it, unless 256 MB of rows are waiting to be folded. A bar leaves the node only if somebody reads, follows or mirrors the
table of bars: `subscribe` and `mirror` work on it as on any table, and give the newest state of each bar that changed, at most
every 20 ms. Folding uses one core.

**How they reach the store.** When the node publishes a file of ticks, it also writes the state of every bar that those ticks
changed, and one manifest names both. So the ticks and their bars become durable in the same moment, and a crash leaves nothing
to repair. The scheduler adds the bars to Iceberg after their ticks. A bar that was not finished is in several files, and only
its last state goes into the table.

**When a node lacks earlier rows of a bar**, because the key was somewhere else or the row is very late, it reads the rows of that
bar once from the store and goes on from there. One such look serves everything that waits.

**When the scheduler still computes bars**, from all their rows as before: after a bulk write or a write by another engine, which
no node has seen; for rows that a node brought back from its log; and when bars of an older owner arrive after those of the
newer one. A read that comes earlier computes them itself, so a read is always up to date.

**Rows with the same time.** `Bars.order` names an integer column that orders them. Without it, which of them is the first or the
last depends on who computed the bar: a node takes them as they came, and a computation from files as it finds them. So the open
or the close of such a bar can change when it is computed again. All other measures are the same.

If the source rows are removed (by a replace, `keep_days` or `keep_bytes`), their bars stay. A follower hears of rows of a bulk write only
when the bar changes again. A subscription to bars cannot be `durable`, because it gives states and not rows. A measure can be a
function of yours. Each process that computes the bars must have registered it, so `ticklake node` cannot keep such a table up to
date, but a node that you start from Python can.

## 17. Order books

`create_book` makes two tables: `<name>_deltas` for the changes, an ordinary live table, and `<name>_snapshots` for whole books.
Level 2 has the size at each price, and level 3 every order.

A book at a time is the last snapshot before it, and the changes since. The scheduler makes snapshots every hour, 5 minutes behind
the present. **A change that is later than those 5 minutes is missing from later books until `rebuild_book`.** Changes with the
same time and number are one event, such as a message with several levels: a `clear` among them comes first, and equal rows count
once. An event has at most one row for each price or order, because nothing says which of two comes first. The numbers may start again, such as every day, as long as time goes on.

A change that cannot be applied is counted in `unknown`, and the book goes on without it: an order that the book does not have,
or a row without its price. It means a gap in the feed. Snapshots keep the count, and a `clear` sets it back to 0. **A gap
in a book of level 2 cannot be seen**, because every level stands for itself. Snapshot tables of 0.1.0 have no column for the count,
so there it starts again with each snapshot. A key without any changes is `NotFound`, and not an empty book.

## 18. Finance functions

Functions on Arrow data, with or without a lake:

* **As-of join**: backward, forward or nearest, with a tolerance, and by what was known.
* **Window join**: measures of the right rows around each left row.
* **Sessions**: from your data or from rules in a time zone, with holidays, early closes and sessions over midnight. Labels, filters
  and bars that start at the open.
* **Splits and dividends**: factors that multiply prices when you read. Stored prices never change. `as_of` keeps a backtest from
  knowing its future.

## 19. SQL, gateway, metrics and commands

* **SQL** is DataFusion. In your process (`lake.sql`), or as a server for ADBC and JDBC (Arrow Flight SQL). Statements can only read.
  With a memory limit, sorts, groups and joins use temporary files.
* **The gateway** takes InfluxDB's line protocol over HTTP. It checks all lines before it writes any, and says which line is
  wrong. A client that repeats a request does not store points twice, for 10 minutes and as long as the gateway lives. A body with
  several tables is not atomic. Two gateways need two names, and cannot share keys.
* **Metrics** in the text format of Prometheus, for each node: whether it answers, whether it leads, its memory and limit, and how
  long it has not reached the store. For each table: unpublished bytes and their age, batches, subscribers, and files that
  Iceberg does not have yet.
* **What fails**: a node does much that nobody waits for: `publish`, `promote`, `derive` (bars), `maintain`, `join`, `log` and others. It
  counts the failures of each. `ticklake_node_failing_seconds` is above 0 while something does not work, so alert on it. `ticklake status`
  and `nodes()` in Python show the same with the error.
* **Lines on the standard error**: `TICKLAKE_LOG` is `off`, `error`, `warn`, `info` or `debug`. The programs begin with `info`, Python with
  `warn`. Errors that a change of the cluster explains are told after 30 seconds, and all others at once.
* **Commands**: `ticklake node`, `status`, `promote`, `maintain`, `gateway`, `grant`, and `ticklake-sql`.

## 20. Access and encryption

Each node makes a certificate and a secret when it starts, and puts them in its address on the store. So **whoever can read the
store can talk to the nodes, and nobody else**. Traffic is TLS. `encrypt=False` turns both off: anybody who reaches the port can
then read and write.

`ticklake grant` gives a name a key, and patterns of tables that it may read or write. The first grant turns the check on for
everybody, and somebody must be admin: the nodes are. Nodes learn changes within 5 s. They cannot check what is read from the
store itself: use the policies of the bucket for that.

The gateway and the SQL server need a token as soon as they listen beyond this machine.

**Versions.** A client begins with the version of the messages that it speaks, and with the oldest one that it still can. A node
that cannot work with it says so, instead of failing on a message that it does not understand. 0.1.0 says nothing, and is let
in. Manifests of nodes may have fields that a later version adds. Other documents on the store are strict still: a new field there needs
all nodes to be updated first.

## 21. Maintenance

The scheduler assigns live series to nodes. Each owner publishes its own files. The node holding the scheduler
lease also runs table maintenance directly. By default it starts a pass every hour and processes one table at
a time, checking its lease before each table. Promotion does not wait for it. A manual `maintain` request goes to that same node for the named table.

| Task | What it does |
|---|---|
| Retention | removes files that are older than `keep_days`, and after the compaction the oldest days beyond `keep_bytes`. In a table with `unique`, a file stays while an older one stays that may have older copies of its rows |
| Compaction | joins the small files of a partition when there are 8 or more and they are worth it, up to 256 MB at once. Small is less than half of the target size. Worth it: together they make a file of the target size, or there are 240 of them, or their partition has got nothing for 2 hours. Otherwise nothing is done until the next time, so that the same rows are not written every hour. `maintain` does not wait for that. Files of an old kind of partition are written again under the new one |
| Snapshots | forgets those older than `keep_commits_days` (7 days), and the oldest beyond `keep_commits_bytes`. Never the newest, nor by their size those of the last hour |
| Orphans | deletes files that nothing has named for a day (`delete_after`). A node that could not publish a segment for half of that writes its files again |
| Old lives | deletes manifests of ended lives a day after Iceberg has all of them, and first notes that they have ended. Another day later their watermarks go, too |

Each step can stop anywhere and be done again. A compaction never loses a row that is written meanwhile: if its inputs change, it
gives up and starts again later. Readers keep working, because old files stay as long as a snapshot names them. **A read that takes
longer than its snapshot is kept, and the day after, can fail.**

Another cache of files (`cache_bytes`, `cache_dir`) is safe, because data files never change. Blocks on disk have checksums. They are in a
directory `ticklake-cache-1` of their own, and nothing else is ever deleted. Several lakes can share it.

## 22. What happens when…

| Event | Received rows | Durable rows | What you notice |
|---|---|---|---|
| A node crashes | the producers send them again | safe | writes of its keys wait for about 6 s, or 15 s if it led, reads too. Others go on |
| A node crashes, and its producer too | safe if the node comes back within about 5 s and has its log. Otherwise up to 30 s of rows are lost | safe | |
| A producer crashes | the node publishes them | safe | queued rows are lost |
| Every machine is lost | lost | safe | start nodes again. Nothing to restore |
| The scheduler crashes | safe | safe | promotion and changes of the cluster wait for about 12 s, and a failover of that node's keys follows |
| A node hangs, is replaced, and wakes up | sent again elsewhere | safe | the old one can publish nothing, notices it, and joins as a new life |
| The network splits | wait in the producers | safe | a node that others and the store cannot reach is replaced. Never two owners |
| The store does not answer | stay in memory. New rows are accepted until it is full, and then writes wait | safe | `flush` waits, reads fail. When the store is back, everything goes on |
| A message or an answer is lost | repeated, counted once | safe | a short delay |
| An answer to a commit is lost | — | the retry finds that it worked | nothing |
| Two bulk loads at once | — | both are there | the second waits |
| A row comes late, by days | stored like any other, in its own partition | | bars are corrected. Order books are not, after 5 minutes |
| Clocks differ by more than 3 s | safe | safe | two nodes may think that they lead. Terms and conditional writes still let only one of them change anything |
| A disk of a node's log is damaged | what was before the damage is used | safe | an error in the log of the process, and the file is kept |
| A disk of a node's log is full or fails | confirmed only once they are on the store | safe | writes are slow, and `log` is failing (section 19) |
| Another engine writes to the table | — | both are kept | a compaction is refused while there are deletes of single rows from other engines |

The simulator provokes crashes, pauses, cuts, clock errors and store faults of this list with the real code, and checks that no row
is missing or doubled. Damaged disks, several bulk loads and other engines have tests of their own.

## 23. Limits and settings

| What | Value | Can be changed |
|---|---|---|
| Publish a segment | 30 s or 256 MB | `flush_every`, `--publish-every`; the size only in Rust |
| Memory of a node | 1 GB | `memory_bytes` |
| Promote, maintain | 10 min, 1 hour | `promote_every`, `maintain_every`, `--promote-every`, `--maintain-every`. `promote` and `maintain` do it now |
| The log of a node | on | `log`, `--log`, `--no-log` |
| A compaction waits for more | less than 256 MB, fewer than 240 files, and new rows in the last 2 hours | in Rust |
| Keep snapshots, and orphans | 7 days, 1 day | `keep_commits_days` of a table, `delete_after`, `--delete-after` |
| Producer: buffer, patience | 256 MB, 60 s | yes |
| A key without rows is free after | 8 hours | `claim_idle` |
| Producer: on their way with `ahead` | 8 batches of about 1 MB to each node, 32 MB in the queue | no |
| Subscriber: lag, absence | 64 MB, 2 min | the lag in Rust |
| Scheduler lease | 12 s, with 3 s to spare | no |
| A node is dead after | 3 missed questions and 5 s | no |
| Intervals of a new table | 64, so 64 nodes at first. They are split under load | no |
| A bulk write's memory | 4 GB | `memory_bytes` |
| Files and connections of a node | 128 K, or what the system allows. A quarter of them, at most 4,096, is kept for the store and the other nodes. When the rest is taken, new clients are told so | `open_files`, `--open-files` |
| File size | 256 MB | `file_bytes` |
| A message | 16 GB | no |

## 24. How it is tested, and how fast it is

**Tests.** The simulator (`ticklake-sim cluster`) runs four nodes, three producers, a reader and a subscriber with the production
code in simulated time, while nodes crash, stop for a while, leave, die while they leave, are replaced by others and lose the network,
clocks are wrong, and the store fails. At
the end each row must be there exactly once, also after a last maintenance, which must work. A seed gives the same history on every
machine, up to each request and the content of
each data file. CI runs the same 100 for each change, the workflow `nightly` 1000 new ones, and `replay` any others. Mistakes that were made on purpose, to see whether it
notices, were all found. Joins, matrices and loads are compared with simple definitions on random data. DuckDB and pyiceberg read
the files. The code of the Python guide runs as a test.

**Speed.** With synthetic ticks of five columns. History was measured on 2026-12-26 on machines with 8 vCPU.
Details, and what was not measured:
[rust-questdb](../benchmarks/rust-questdb/RESULTS.md), [rust-matrix](../benchmarks/rust-matrix/RESULTS.md).

| | Ticklake | QuestDB 10.4 |
|---|---:|---:|
| Load 300 M rows in the order of time, S3 | 12.8 M rows/s | 6.1 (local disk) |
| Load in no order | 9.2 M rows/s | 0.7 (100 M rows) |

Live rows were measured on 2026-12-30 on machines with 16 vCPU, with new values in each
batch, segments of 256 MB as is the default, 8 GB for the node, and four producers:

| | Ticklake | QuestDB 10.4 |
|---|---:|---:|
| For 40 s, accepted | **17.9 M rows/s** | 11.9 |
| For 40 s, readable | **17.9 M rows/s** | 8.9 |
| For 40 s, on S3 | 13.9 M rows/s | - |
| For 40 s, accepted once it is on a disk | **11.2 M rows/s** | 5.4 |
| A burst of 4 s, accepted | 20 M rows/s | **46** |
| A burst of 4 s, readable | **20 M rows/s** | 12 |
| From a producer to a reader, 1 M rows/s, p50 | 3.0 ms | 2.7 ms |

Reads were measured on 2026-12-31 between two of the same machines, with 10 M rows. Milliseconds, p50:

| | Ticklake | QuestDB 10.4 |
|---|---:|---:|
| Last row of a key, from memory | **0.28** | 0.70 |
| Last row of all 5,000 keys, from memory | **1.7** | 2.9 |
| A key over an hour, from memory | **0.46** | 1.1 |
| A key over an hour, from files | 80 (S3) | **1.1** (local disk) |
| All 10 M rows, from files | 350 (S3) | **318** (local disk) |

A read from files opens the table anew each time, so a small one is slow on S3. `recent` does not need the files.

