# Build times of the Rust workspace

## With Iceberg, Arrow and Parquet (2026-12-25)

Same machine and versions as below, with 8 crates and 388 locked packages. `benchmarks/rust-build/run.sh 5`.

| Settings | Clean (s) | Change in core (s) | Change in sim (s) | Check, change in core (s) | 40 simulated hours of leases (s) |
|---|---:|---:|---:|---:|---:|
| stock (LLVM, lld) | 51.7 | 2.06 | 0.92 | 0.67 | 8.8 |
| LLVM, wild | 51.3 | 1.98 | 0.77 | 0.68 | 8.7 |
| **LLVM, wild, 12 hot dependencies with -O2** | 55.2 | 2.06 | 0.73 | 0.69 | 2.6 |
| Cranelift, wild, hot dependencies | 50.5 | 2.61 | 0.94 | 0.72 | 3.0 |
| Cranelift, mold, threads, hot dependencies | 50.6 | 2.71 | 1.10 | 0.73 | 3.1 |

* **Linking is most of the loop.** At first nine test binaries held Arrow and Parquet, and a change in core
  took 3.0 s with LLVM and lld, and 4.3 s with Cranelift, mold and threads. Merging them into five made it
  2.4 s with lld. So a crate that uses `iceberg` has one binary for its integration tests (`tests/all`).
* **Cranelift makes the loop slower now**, by a quarter with the same linker. Its objects are larger. It wins
  about 5 s of a clean build. The default is LLVM since this measurement.
* `-Zthreads=8` and stripping debug information changed nothing beyond the noise.
* `iceberg` as a dynamic library: 2.0 s instead of 2.4 s for a change in core. Not worth its complexity yet.
  Try it again if DataFusion comes in.
* `tools/rust/x test -p CRATE` builds one crate: 0.4 s for core, 1.1 s for `ticklake-iceberg` or
  `ticklake-table`.
* The simulation of commits spent most of its time in a regular expression that Avro runs on the name of
  every field. With `regex-lite` and `apache-avro` optimized it takes 4.1 s instead of 7.2 s, and a clean
  build 1.7 s more. Optimizing `iceberg` too would halve it again, for 14 s more in a clean build.

The figures of the bullets come from separate runs of 3 to 5 changes each on the same machine.

## Before Iceberg (2026-12-25)

Measured 2026-12-25 on the remote Jupyter host: Intel Xeon Platinum 8375C at 2.90 GHz, 8 processors, 30 GB,
gp disk, no other load. Nightly rustc 1.103.0 (2026-12-23), cargo-nextest 0.9.154, mold 3.1.0, wild 0.11.0,
gcc 16.2.0 as the linker driver. The workspace had 6 crates and 205 locked packages. Run
`benchmarks/rust-build/run.sh 5` there.

A change edits the body of a function, and the time is until every test binary of the workspace is linked.
Changes and checks are medians of 5, simulations medians of 3, and a clean build ran once with the
packages already downloaded.

| Settings | Clean (s) | Change in core (s) | Change in sim (s) | Check, change in core (s) | 40 simulated hours (s) |
|---|---:|---:|---:|---:|---:|
| stock (LLVM, lld) | 24.6 | 0.80 | 0.38 | 0.37 | 8.3 |
| LLVM, mold, `-Zthreads=8` | 22.9 | 0.87 | 0.39 | 0.38 | 8.4 |
| Cranelift, lld | 23.4 | 0.85 | 0.37 | 0.37 | 11.7 |
| Cranelift, mold, threads | 21.3 | 0.86 | 0.39 | 0.41 | 11.7 |
| Cranelift, wild, threads | 21.1 | 0.80 | 0.38 | 0.41 | 11.2 |
| **Cranelift, mold, threads, 10 hot dependencies with LLVM -O2** | 22.6 | 0.82 | 0.39 | 0.40 | 2.7 |
| Cranelift, mold, threads, all dependencies with LLVM -O1 | 54.0 | 0.81 | 0.39 | 0.37 | 2.7 |

What follows from it:

* `tools/rust/fast.toml` used the row in bold until the measurement above: the build of the fastest settings within about 1.5 s, and
  simulations three times as fast as stock.
* At this size the loop takes under a second with every setting. Neither Cranelift nor the linker makes it
  measurably faster yet: the differences are within the noise. Measure again when the workspace has Arrow
  and Parquet, which is where they should count.
* Cranelift's code is slower to run (11.7 s against 8.3 s), so the hot dependencies stay with LLVM.
* `cargo --config FILE nextest run` ignores the file without a word: `cargo nextest run --config FILE` is the
  one that works. The script checks that each setting reaches the compiler.

Not measured: sccache, a shared target directory between machines, and larger machines.
