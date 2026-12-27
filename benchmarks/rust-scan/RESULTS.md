# What a query costs, and whom

`scan.py` on the build server (8 cores, 30 GB, a **local directory** and not S3), 2026-12-26. Trades of 20 days and 5,000
keys, and a node with 50,000 to 350,000 live rows. Each query ran once in a process of its own. A process that only imports
Ticklake needs 97 MB.

| Query | 10 M rows | | 40 M rows | | CPU of the node, 40 M |
|---|---|---|---|---|---|
| read into memory (`lake.read`) | 0.76 s | 521 MB | 2.45 s | 1,699 MB | 0.09 s |
| group all, SQL | 0.27 s | 193 MB | 0.50 s | 239 MB | 0.12 s |
| group all, Polars streaming | 0.28 s | 373 MB | 0.53 s | 925 MB | 0.00 s |
| replay all | 1.65 s | 244 MB | 6.71 s | 568 MB | 0.06 s |
| one key, SQL | 0.22 s | 168 MB | 0.20 s | 165 MB | 0.02 s |
| one key, Polars | 0.22 s | 180 MB | 0.22 s | 220 MB | 0.01 s |

* The node does next to nothing, whatever the query reads: it only gives the rows that it has not published. The numbers of
  its CPU have a grain of about 0.01 s and include the producer, which runs in the same process.
* SQL needs about the same memory for four times the data. A replay needs that of one day.
* Polars takes more for more data, but not because of Ticklake: its own `scan_parquet` of 5 and 20 files of 2 M rows took 310
  and 600 MB for the same query, and through Ticklake's kind of source 333 and 592 MB.

Not measured: S3, where the time is mostly that of requests.
