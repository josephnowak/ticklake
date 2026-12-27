# ZeroMQ and the transport of the nodes

`cargo run --release` here, 2026-12-26, on the Jupyter host (8 vCPU), over loopback between threads of one process. The mean
of two runs. libzmq as the crate `zmq` 0.10 builds it, which has no CURVE: so there is no encrypted ZeroMQ here. "There and
back" is one message and an answer of 2 bytes, p50. "TCP, 8 kB" collects as many bytes for one call of the system as
ZeroMQ does; "TCP" collects 256 kB, as a node does.

| Message | | ZeroMQ | TCP, 8 kB | TCP | TCP with TLS |
|---|---|---:|---:|---:|---:|
| 200 B | messages/s | 1.4 M | 8.8 M | 14.3 M | 7.8 M |
| | there and back | 48 µs | 28 µs | 31 µs | 34 µs |
| 5 kB | GB/s | 1.05 | 1.53 | 6.17 | 2.54 |
| | there and back | 49 µs | 29 µs | 29 µs | 35 µs |
| 450 kB | GB/s | 3.73 | 6.63 | 7.64 | 2.27 |
| | there and back | 144 µs | 82 µs | 87 µs | 191 µs |

One sender and four receivers of everything, all receivers together:

| Message | ZeroMQ PUB/SUB | Dropped | TCP, a connection for each |
|---|---:|---:|---:|
| 200 B | 0.45 GB/s | 92% | 5.5 GB/s |
| 5 kB | 0.77 GB/s | 99% | 16.3 GB/s |
| 450 kB | 4.8 GB/s | 96% | 15.6 GB/s |

ZeroMQ is TCP with more steps, and this measures the steps:

* Each message goes through a queue to a thread of ZeroMQ, and through another one on the other side. That wakes a thread
  twice more on each way, which is what a small message waits for.
* Each message has its own memory and its own place in the queue. With 200 bytes that costs more than sending them.
* It collects 8 kB for a call of the system. For 5 kB this is most of the difference; ours collects more.
* All connections share one thread of ZeroMQ, unless one asks for more.

A PUB socket also drops what a receiver cannot take, and nobody is told: a mirror would have gaps. A node tells the
subscriber, who then reads the table again.

## Between two machines

`rust-transport serve IP` and `rust-transport to IP`, blocking sockets, two m6idn.2xlarge in one zone. GB/s of one connection, and
there and back, p50. UDP is bare: lost packets stay lost.

| Message | TCP | ZeroMQ | UDP | UDP lost |
|---|---:|---:|---:|---:|
| 200 B | 1.08, 101 µs | 0.31, 98 µs | 0.13, 52 µs | 4.2% |
| 5 kB | 1.05, 99 µs | 1.19, 100 µs | 0.99, 55 µs | 0% |
| 450 kB | 1.07, 379 µs | 1.01, 384 µs | 0.99, 375 µs | 0.2% |
| 2.2 MB | 1.17, 1.85 ms | 1.02, 2.13 ms | 0.94, 2.21 ms | 0.1% |

Here the network is the limit, about 10 Gbit/s for one connection, and from 5 kB on all are about equal. What ZeroMQ does more
only shows with tiny messages. Ticklake over each of them: [rust-questdb](../rust-questdb/RESULTS.md).

Not measured: more threads for ZeroMQ, and `ipc://`.
