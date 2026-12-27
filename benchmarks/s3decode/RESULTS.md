# S3 Express read + decode benchmark (m8i.xlarge and m8i.4xlarge)

Question: at NIC speed, does decompression and decoding make the CPU the bottleneck on 4 and on 16 vCPUs, and how much CPU would a TLS or kernel offload free?

Short answer: **yes, decode is the CPU bottleneck on 4 vCPUs** for every compressed format. Fetch alone already costs about 2.7 CPU-s per GB with the bytes-to-memory baseline, so 4 vCPUs cannot reach 12.5 Gbps even for fetch alone. On 16 vCPUs the paper budget would reach NIC speed for the zstd formats, but the measured decode did not scale with cores (about 2.4 to 8 vCPUs busy), so the 16-vCPU rate is set by the harness and decode parallelism, not by the NIC. **TLS is almost free to offload**: AES-GCM is about 0.06 CPU-s per GB, about 2% of the fetch cost. **The copy into memory is the expensive part**: about 1.3 CPU-s per GB, half of the fetch cost. Removing it would raise the 4-vCPU decoded rate by 30 to 45 percent in the model.

## 1. Setup

| item | value |
|---|---|
| Store | S3 Express One Zone, us-east-2, zone use2-az1 |
| Prefix | `testing/s3decode-20261213T191623Z/` (5 formats x 2 tables x 30 or 8 parts, 190 objects, 4.14 GB stored) |
| Data | synthetic random walks, deterministic seeds. **long**: 30 parts x 1,000 quotes x 3,000 dates = 90 M rows (quote int64, date, value float64; sorted by quote, date). **wide**: 8 parts x 1,000 quote columns x 10,000 dates = 80,000 rows x 8,000 columns. Decoded (Arrow) size: long 1.80 to 1.83 GB, wide 0.64 GB. |
| Formats | Parquet zstd (pyarrow defaults, `compression="zstd"`); Parquet ticks + DELTA_BINARY_PACKED + zstd (value as int64 ticks = price x 1e4, `use_dictionary=False`); Parquet uncompressed (`compression="none"`); Vortex default (`vortex.io.write_to`); Vortex compact (`VortexWriteOptions.compact()`). vortex-data 0.96.0, pyarrow 26.0.1, obstore 0.12.1, Python 3.14.5. |
| VMs | m8i.xlarge (4 vCPU, 16.5 GB, Xeon 6975P-C, 12.5 Gbps nominal = 1.56 GB/s); m8i.4xlarge (16 vCPU, up to 25 Gbps = 3.1 GB/s). Coiled, region us-east-2, software env `s3decode-py314b` (conda Python 3.14.5 + pip pins). |
| Runs | 3 VMs per type x 3 internal repetitions per measurement (9 samples per cell), VMs launched in parallel 60 s apart. Medians and min-max ranges in the tables. |
| Dask | `coiled.Cluster` (1 scheduler + 3 workers per VM type, shut down after use). Each measurement is a Dask task that runs `s3dec_worker.py` in a subprocess on its worker, so the CPU accounting is per process. |
| Fetch | obstore `get_range_async` on ranges of 4 or 16 MB with 16 or 64 requests in flight, objects assembled into a `bytearray` (bytes to memory). Up to 8 objects in progress. |
| Pipeline (b) | fetch and decode overlap: each object is decoded in a thread as soon as it is complete. Parquet: `pq.read_table` from an in-memory buffer, `use_threads=True`, pyarrow CPU count = vCPUs. Vortex: `vortex.open_readable` on a read-only in-memory buffer, `to_arrow().read_all()`. |
| Decode-only (c) | the same decode on a RAM copy of the objects (loaded outside the timed section), single loop, no network. |
| CPU accounting | process CPU time (user + sys, includes the obstore/tokio threads and pyarrow/vortex threads) divided by GB; system-wide utilisation from `/proc/stat` deltas (total and per core). |
| Units | GB = 1e9 bytes. comp = bytes as stored, dec = Arrow `nbytes` of the decoded table. |

### Problems found and fixed during the run (affecting how to read the tables)

1. **pyarrow was single-threaded in the first run.** Coiled images set `OMP_NUM_THREADS=1`, which pyarrow uses as its default CPU count, so every Parquet decode ran on one core. The first full run is kept under `results/v1-omp1-threads1/` and is **superseded**. The tables below are from the corrected run, where the worker calls `pa.set_cpu_count(vCPUs)` and every record carries `pa_cpu_count` (16 on the 4xlarge VMs, 4 on the xlarge VMs).
2. **S3 Express needs the zonal endpoint with virtual-hosted style.** `S3Store(..., s3_express=True, virtual_hosted_style_request=True)`.
3. **Plain HTTP is not available for this bucket.** `http://s3express-use2-az1...` failed with a transport error after 10 retries, so the TLS-off fetch could not be measured directly. TLS is estimated from AES-GCM throughput instead (section 4).
4. **perf is not installed on the Coiled images** (`perf` not found), so no perf split was possible. The estimate uses `openssl speed` instead.
5. **The pipeline does not overlap well in this harness.** Pipelined throughput (b) is close to the sum of the separate fetch (a) and decode (c) times, so (b) is a lower bound on what overlapping would give. The model (section 4) uses the separate measurements.

## 2. Findings

### 2.1 Fetch only (bytes to memory, baseline a)

| VM | config (in-flight, range) | comp GB/s (median) | CPU-s per comp GB | vCPUs busy |
|---|---|---|---|---|
| m8i.xlarge | 16, 4 MB (best) | 0.81 | 2.69 | 2.15 of 4 |
| m8i.xlarge | 64, 16 MB | 0.70 | 2.72 | 1.90 |
| m8i.4xlarge | 16, 4 MB (best) | 0.92 | 2.43 | 2.21 of 16 |
| m8i.4xlarge | 64, 16 MB | 0.71 | 2.31 | 1.66 |

Fetch-only uses about 2.2 vCPUs (not the NIC limit) on both VM types. An earlier run reached 1.54 GB/s on the same VM type, so this harness is not NIC-bound, and its copy path is the limit (next section).

### 2.2 Copy versus no copy (diagnostic, `results/diag-*.out`, 2 reps)

| variant | xlarge GB/s | xlarge CPU-s/GB | 4xlarge GB/s | 4xlarge CPU-s/GB |
|---|---|---|---|---|
| copy into bytearray, 16 x 4 MB (baseline) | 0.85 to 0.87 | 2.38 to 2.40 | 0.96 to 0.98 | 2.34 to 2.42 |
| no copy (drop the bytes), 16 x 4 MB | 1.00 to 1.50 | 1.33 to 1.50 | 1.04 to 1.82 | 1.58 to 1.77 |
| no copy, 64 x 16 MB | 1.04 to 1.51 | 1.34 to 1.36 | 1.79 to 1.83 | 1.58 to 1.75 |
| whole object (get + bytes), 16 in flight | 1.48 to 1.49 | 1.50 to 1.62 | 1.52 to 1.73 | 1.46 to 1.50 |

The copy into the `bytearray` costs about 1.0 to 1.3 CPU-s per GB, about half of the fetch CPU. Without it the fetch reaches 1.5 to 1.8 GB/s on these VMs. The no-copy path still includes obstore's own buffer handling, so the copy-free floor is not measured exactly.

### 2.3 Decode with fetch (pipelined, b) and decode only from RAM (c)

Medians over 9 samples. comp GB/s is compressed input per second, dec GB/s is decoded Arrow per second. CPU-s per comp GB includes the fetch in (b).

| VM | format | table | (b) comp GB/s | (b) dec GB/s | (b) CPU-s/comp GB | (c) comp GB/s | (c) dec GB/s | (c) CPU-s/comp GB | (c) vCPUs busy |
|---|---|---|---|---|---|---|---|---|---|
| xlarge | Parquet zstd | long | 0.40 | 1.51 | 6.12 | 0.69 | 2.57 | 3.31 | 2.29 |
| xlarge | Parquet zstd | wide | 0.51 | 0.60 | 5.63 | 1.17 | 1.38 | 2.85 | 3.33 |
| xlarge | Parquet ticks+DELTA+zstd | long | 0.39 | 3.54 | 6.72 | 0.71 | 6.43 | 3.97 | 2.87 |
| xlarge | Parquet ticks+DELTA+zstd | wide | 0.39 | 1.42 | 6.37 | 0.76 | 2.75 | 3.60 | 2.72 |
| xlarge | Parquet uncompressed | long | 0.69 | 1.44 | 3.61 | 3.61 | 7.46 | 0.86 | 3.11 |
| xlarge | Parquet uncompressed | wide | 0.70 | 0.58 | 3.59 | 3.18 | 2.65 | 0.85 | 2.70 |
| xlarge | Vortex default | long | 0.56 | 2.44 | 4.48 | 2.65 | 11.49 | 1.06 | 2.87 |
| xlarge | Vortex default | wide | 0.37 | 0.96 | 4.42 | 0.65 | 1.68 | 1.62 | 1.05 |
| xlarge | Vortex compact | long | 0.27 | 2.40 | 10.85 | 0.49 | 4.27 | 6.86 | 3.34 |
| xlarge | Vortex compact | wide | 0.20 | 0.67 | 6.85 | 0.24 | 0.82 | 4.34 | 1.03 |
| 4xlarge | Parquet zstd | long | 0.47 | 1.75 | 5.44 | 0.82 | 3.05 | 2.94 | 2.37 |
| 4xlarge | Parquet zstd | wide | 0.77 | 0.91 | 5.68 | 2.64 | 3.11 | 3.07 | 8.12 |
| 4xlarge | Parquet ticks+DELTA+zstd | long | 0.47 | 4.21 | 6.38 | 0.88 | 7.95 | 3.63 | 3.21 |
| 4xlarge | Parquet ticks+DELTA+zstd | wide | 0.49 | 1.78 | 7.53 | 1.03 | 3.71 | 4.98 | 5.09 |
| 4xlarge | Parquet uncompressed | long | 0.84 | 1.73 | 3.29 | 4.44 | 9.19 | 0.78 | 3.42 |
| 4xlarge | Parquet uncompressed | wide | 0.87 | 0.72 | 3.58 | 4.44 | 3.70 | 1.15 | 5.14 |
| 4xlarge | Vortex default | long | 0.61 | 2.65 | 5.30 | 3.21 | 13.91 | 1.69 | 5.42 |
| 4xlarge | Vortex default | wide | 0.39 | 1.00 | 4.21 | 0.56 | 1.46 | 1.90 | 1.06 |
| 4xlarge | Vortex compact | long | 0.40 | 3.50 | 12.12 | 1.02 | 8.97 | 8.03 | 8.33 |
| 4xlarge | Vortex compact | wide | 0.20 | 0.67 | 6.74 | 0.23 | 0.77 | 4.55 | 1.03 |

Decode alone (c) keeps only about 2.3 to 2.4 vCPUs busy on the zstd Parquet long tables, on both VM types (wide zstd: 3.3 on xlarge, 8.1 on 4xlarge). Going from 4 to 16 vCPUs raised Parquet zstd long decode only from 2.57 to 3.05 dec GB/s. Vortex default long decode scaled from 11.5 to 13.9 GB/s. The decode does not scale with cores in this harness; the cause was not isolated (pyarrow column and row-group parallelism is the first suspect).

### 2.4 CPU per GB, fetch versus decode

| format | table | fetch CPU-s/comp GB (4 vCPU) | decode CPU-s/comp GB (4 vCPU) | decode CPU-s/dec GB (4 vCPU) | decode share of CPU per comp GB |
|---|---|---|---|---|---|
| Parquet zstd | long | 2.71 | 3.31 | 0.88 | 55 % |
| Parquet zstd | wide | 2.74 | 2.85 | 2.41 | 51 % |
| Parquet ticks+DELTA+zstd | long | 2.65 | 3.97 | 0.44 | 60 % |
| Parquet ticks+DELTA+zstd | wide | 2.71 | 3.60 | 1.00 | 57 % |
| Parquet uncompressed | long | 2.69 | 0.86 | 0.42 | 24 % |
| Parquet uncompressed | wide | 2.69 | 0.85 | 1.02 | 24 % |
| Vortex default | long | 2.67 | 1.06 | 0.24 | 28 % |
| Vortex default | wide | 2.67 | 1.62 | 0.63 | 38 % |
| Vortex compact | long | 2.73 | 6.86 | 0.78 | 72 % |
| Vortex compact | wide | 2.68 | 4.34 | 1.27 | 62 % |

Fetch CPU per GB is nearly the same on both VM types (2.4 to 2.7) and does not depend on the format.

## 3. Throughput at NIC speed (model)

Model (`model.py`): CPU-bound comp GB/s = vCPUs / (fetch CPU + decode CPU) per comp GB, capped by the NIC (1.56 GB/s on 4 vCPU, 3.1 GB/s on 16 vCPU). "nocopy" uses the no-copy fetch CPU from section 2.2 (1.35 CPU-s/GB on xlarge, 1.66 on 4xlarge). "minus TLS" also subtracts the AES-GCM estimate (0.059 CPU-s/GB). The 16-vCPU rows assume decode CPU per GB holds at 16 cores, which the decode measurement above contradicts, so they are upper bounds.

| VM | format | table | comp GB/s limit (copy) | dec GB/s (copy) | dec GB/s (nocopy) | dec GB/s (nocopy minus TLS) |
|---|---|---|---|---|---|---|
| 4 vCPU | Parquet zstd | long | 0.66 | 2.49 | 3.22 | 3.26 |
| 4 vCPU | Parquet zstd | wide | 0.72 | 0.84 | 1.13 | 1.14 |
| 4 vCPU | Parquet ticks+DELTA+zstd | long | 0.60 | 5.43 | 6.77 | 6.84 |
| 4 vCPU | Parquet ticks+DELTA+zstd | wide | 0.63 | 2.28 | 2.91 | 2.95 |
| 4 vCPU | Parquet uncompressed | long | 1.13 | 2.33 | 3.23 | 3.23 |
| 4 vCPU | Parquet uncompressed | wide | 1.13 | 0.94 | 1.30 | 1.30 |
| 4 vCPU | Vortex default | long | 1.07 | 4.65 | 6.77 | 6.77 |
| 4 vCPU | Vortex default | wide | 0.93 | 2.42 | 3.50 | 3.57 |
| 4 vCPU | Vortex compact | long | 0.42 | 3.65 | 4.27 | 4.30 |
| 4 vCPU | Vortex compact | wide | 0.57 | 1.96 | 2.41 | 2.44 |
| 16 vCPU (upper bound) | Parquet zstd | long | 2.98 (NIC 3.1) | 11.17 | 11.70 | 11.70 |
| 16 vCPU (upper bound) | Parquet ticks+DELTA+zstd | long | 2.61 | 23.47 | 27.19 | 27.50 |
| 16 vCPU (upper bound) | Parquet uncompressed | long | 3.12 (NIC) | 6.46 | 6.46 | 6.46 |
| 16 vCPU (upper bound) | Vortex default | long | 3.12 (NIC) | 13.54 | 13.54 | 13.54 |
| 16 vCPU (upper bound) | Vortex compact | long | 1.52 | 13.33 | 14.46 | 14.55 |

Measured on 16 vCPU for comparison (section 2.3): Parquet zstd long 0.82 comp GB/s (c), 3.05 dec GB/s; Vortex default long 3.21 comp GB/s, 13.91 dec GB/s. The model's zstd 16-vCPU rows are far above these measurements.

## 4. TLS and kernel offload estimate

- **TLS crypto.** `openssl speed -evp aes-128-gcm` on the VM: 16.96 GB/s per core (AES-256-GCM 14.7 GB/s). That is 0.059 CPU-s per GB for AES-128-GCM, about 2% of the measured 2.4 to 2.7 CPU-s per GB fetch cost. At NIC speed on 4 vCPU (1.56 GB/s) it frees about 0.09 vCPU, which changes the model by about 1 percent. This is a lower bound for TLS: it excludes TLS record handling, the kernel socket receive copy, and the bytes-to-memory copy.
- **Kernel or user-space copy.** Copy-free fetch costs about 1.35 CPU-s per GB instead of 2.7. A NIC or kernel path that avoids the copies into user memory would free about 1.3 CPU-s per GB, which is about 2 vCPUs at NIC speed on 4 vCPU. The model gives +29 percent (Parquet zstd long: 2.49 to 3.22 dec GB/s), +38 percent (Parquet uncompressed wide: 0.94 to 1.30), and +46 percent (Vortex default long: 4.65 to 6.77).
- **Does this change the achievable decoded GB/s?** Yes for the fetch-bound formats, by roughly 30 to 45 percent on 4 vCPU. TLS offload alone does not change it.

## 5. Conclusions

1. **4 vCPU: decode is the bottleneck.** Fetch alone (bytes to memory) costs 2.7 CPU-s per GB, so 4 vCPUs cannot carry more than about 1.5 GB/s even with no decode (the copy-path fetch measured 0.81 GB/s with 2.2 vCPUs busy, so the harness fetch itself was not CPU-limited). Adding decode CPU caps the pipeline at 0.6 to 0.7 comp GB/s for the zstd Parquet and compact Vortex formats (2.3 to 5.4 dec GB/s), well below the 1.56 GB/s NIC rate. Uncompressed Parquet and default Vortex keep more CPU budget (1.1 comp GB/s), so they are closer to the NIC, but the measured pipeline reached only 0.7 comp GB/s on xlarge.
2. **16 vCPU: the NIC is not reached in this harness.** The paper budget (fetch plus decode CPU per GB against 16 cores) would allow about 2.6 to 3 comp GB/s for the zstd formats, but the measured decode scaled poorly (Parquet zstd long 2.6 to 3.0 dec GB/s from 4 to 16 vCPU) and the copy-path fetch plateaued at 0.9 GB/s. Decode parallelism and the copy path, not the NIC, limit the 16-vCPU rate here.
3. **Formats.** Per decoded GB, Vortex default is cheapest (0.24 CPU-s on long), then Parquet ticks+DELTA (0.44); Vortex compact is the most expensive per compressed GB (6.9 on xlarge long, 8.0 on 4xlarge long). Per compressed GB, uncompressed formats are cheapest to decode but move 2 to 4 times the bytes.
4. **TLS offload** frees about 0.06 CPU-s per GB (about 2% of fetch CPU), so it does not change the achievable rate. **Copy avoidance** is the offload that matters: about 1.3 CPU-s per GB, roughly 30 to 45 percent more decoded GB/s on 4 vCPU.

## 6. Caveats

- Synthetic data with random-walk prices. Compression ratios depend on the data; the ratios in the tables are for this data.
- No perf split and no measured TLS-off fetch (plain HTTP refused). TLS share is the AES-GCM estimate only.
- The pipelined (b) numbers are close to the sum of the separate fetch and decode times, so they are a lower bound.
- The 16-vCPU model rows are upper bounds (see section 3). The measured decode did not scale with cores.
- The first full run is superseded (pyarrow single-threaded via `OMP_NUM_THREADS=1`), kept in `results/v1-omp1-threads1/`.
- Coiled cluster and worker runs in this workspace were shared with other agents' clusters; only clusters named `s3dec-*` were touched.

## 7. Files

- `s3dec_worker.py`: data generation, fetch, decode, measurement, diagnostics (runs on the VMs via `python -c`).
- `launch_host.py`: launcher, runs on the Jupyter host.
- `analyze.py`, `model.py`: summaries and model on the laptop. Raw records: `results/bench-*.out`; diagnostics: `results/diag-*.out`; probe: `results/probe-xlarge.out`.
- `results/summary.md` (generated tables), `results/model.md`.
- `env-py314.yml`, `requirements-worker.txt`: software environment pins.

Coiled software environments `s3decode-py314` (failed build) and `s3decode-py314b` (used) remain; they hold no data.

## 8. Generated tables (from `results/summary.md`)

records: 1080  VMs: ['m8i.4xlarge', 'm8i.xlarge']  runs: [('m8i.4xlarge', 1), ('m8i.4xlarge', 2), ('m8i.4xlarge', 3), ('m8i.xlarge', 1), ('m8i.xlarge', 2), ('m8i.xlarge', 3)]

## (a) fetch only: config sweep (medians, range)
| VM | fmt | table | C | range MB | comp GB/s | range | CPU-s/GB | vCPUs busy | util total |
|---|---|---|---|---|---|---|---|---|---|
| m8i.xlarge | pq_zstd | long | 16 | 4 | 0.834 | 0.63-0.85 | 2.7110 | 2.16 | 0.588 |
| m8i.xlarge | pq_ticks_delta_zstd | long | 16 | 4 | 0.818 | 0.74-0.85 | 2.6496 | 2.13 | 0.583 |
| m8i.xlarge | pq_raw | long | 16 | 4 | 0.847 | 0.81-0.87 | 2.6896 | 2.25 | 0.605 |
| m8i.xlarge | vx_default | long | 16 | 4 | 0.832 | 0.76-0.86 | 2.6723 | 2.20 | 0.591 |
| m8i.xlarge | vx_compact | long | 16 | 4 | 0.792 | 0.73-0.83 | 2.7257 | 2.11 | 0.557 |
| m8i.xlarge | pq_zstd | wide | 16 | 4 | 0.809 | 0.69-0.84 | 2.7401 | 2.17 | 0.579 |
| m8i.xlarge | pq_ticks_delta_zstd | wide | 16 | 4 | 0.788 | 0.58-0.82 | 2.7121 | 2.10 | 0.559 |
| m8i.xlarge | pq_raw | wide | 16 | 4 | 0.823 | 0.80-0.85 | 2.6909 | 2.20 | 0.585 |
| m8i.xlarge | vx_default | wide | 16 | 4 | 0.805 | 0.76-0.84 | 2.6734 | 2.11 | 0.567 |
| m8i.xlarge | vx_compact | wide | 16 | 4 | 0.796 | 0.75-0.81 | 2.6756 | 2.13 | 0.575 |
| m8i.xlarge | pq_zstd | long | 16 | 16 | 0.615 | 0.60-0.64 | 2.5672 | 1.62 | 0.445 |
| m8i.xlarge | pq_ticks_delta_zstd | long | 16 | 16 | 0.631 | 0.61-0.66 | 2.5024 | 1.58 | 0.436 |
| m8i.xlarge | pq_raw | long | 16 | 16 | 0.764 | 0.74-0.79 | 2.7009 | 2.06 | 0.556 |
| m8i.xlarge | vx_default | long | 16 | 16 | 0.622 | 0.60-0.63 | 2.5520 | 1.59 | 0.428 |
| m8i.xlarge | vx_compact | long | 16 | 16 | 0.641 | 0.62-0.70 | 2.5310 | 1.62 | 0.449 |
| m8i.xlarge | pq_zstd | wide | 16 | 16 | 0.752 | 0.69-0.79 | 2.7401 | 2.07 | 0.549 |
| m8i.xlarge | pq_ticks_delta_zstd | wide | 16 | 16 | 0.707 | 0.68-0.72 | 2.6014 | 1.83 | 0.500 |
| m8i.xlarge | pq_raw | wide | 16 | 16 | 0.777 | 0.75-0.82 | 2.7165 | 2.11 | 0.570 |
| m8i.xlarge | vx_default | wide | 16 | 16 | 0.699 | 0.66-0.71 | 2.7139 | 1.85 | 0.500 |
| m8i.xlarge | vx_compact | wide | 16 | 16 | 0.720 | 0.55-0.73 | 2.6756 | 1.93 | 0.510 |
| m8i.xlarge | pq_zstd | long | 64 | 4 | 0.787 | 0.76-0.84 | 2.8547 | 2.24 | 0.597 |
| m8i.xlarge | pq_ticks_delta_zstd | long | 64 | 4 | 0.804 | 0.51-0.83 | 2.6986 | 2.17 | 0.588 |
| m8i.xlarge | pq_raw | long | 64 | 4 | 0.766 | 0.69-0.83 | 2.9960 | 2.14 | 0.560 |
| m8i.xlarge | vx_default | long | 64 | 4 | 0.795 | 0.73-0.86 | 2.8168 | 2.22 | 0.584 |
| m8i.xlarge | vx_compact | long | 64 | 4 | 0.801 | 0.74-0.84 | 2.7257 | 2.18 | 0.604 |
| m8i.xlarge | pq_zstd | wide | 64 | 4 | 0.755 | 0.69-0.80 | 3.0122 | 2.20 | 0.579 |
| m8i.xlarge | pq_ticks_delta_zstd | wide | 64 | 4 | 0.556 | 0.49-0.70 | 2.9888 | 1.66 | 0.434 |
| m8i.xlarge | pq_raw | wide | 64 | 4 | 0.759 | 0.73-0.80 | 2.9984 | 2.27 | 0.592 |
| m8i.xlarge | vx_default | wide | 64 | 4 | 0.683 | 0.63-0.71 | 3.0785 | 1.98 | 0.519 |
| m8i.xlarge | vx_compact | wide | 64 | 4 | 0.597 | 0.50-0.77 | 2.9967 | 1.77 | 0.465 |
| m8i.xlarge | pq_zstd | long | 64 | 16 | 0.617 | 0.60-0.64 | 2.5877 | 1.60 | 0.439 |
| m8i.xlarge | pq_ticks_delta_zstd | long | 64 | 16 | 0.646 | 0.62-0.67 | 2.5024 | 1.59 | 0.444 |
| m8i.xlarge | pq_raw | long | 64 | 16 | 0.766 | 0.73-0.78 | 2.7123 | 2.02 | 0.551 |
| m8i.xlarge | vx_default | long | 64 | 16 | 0.617 | 0.58-0.65 | 2.5038 | 1.51 | 0.437 |
| m8i.xlarge | vx_compact | long | 64 | 16 | 0.627 | 0.59-0.66 | 2.4337 | 1.57 | 0.429 |
| m8i.xlarge | pq_zstd | wide | 64 | 16 | 0.726 | 0.70-0.78 | 2.9578 | 2.11 | 0.554 |
| m8i.xlarge | pq_ticks_delta_zstd | wide | 64 | 16 | 0.700 | 0.68-0.71 | 2.7674 | 1.90 | 0.500 |
| m8i.xlarge | pq_raw | wide | 64 | 16 | 0.722 | 0.69-0.77 | 3.0113 | 2.15 | 0.561 |
| m8i.xlarge | vx_default | wide | 64 | 16 | 0.710 | 0.68-0.73 | 2.7544 | 1.96 | 0.518 |
| m8i.xlarge | vx_compact | wide | 64 | 16 | 0.703 | 0.67-0.73 | 2.7291 | 1.91 | 0.510 |
| m8i.4xlarge | pq_zstd | long | 16 | 4 | 0.944 | 0.74-1.02 | 2.4234 | 2.32 | 0.167 |
| m8i.4xlarge | pq_ticks_delta_zstd | long | 16 | 4 | 0.849 | 0.76-0.93 | 2.5024 | 2.05 | 0.156 |
| m8i.4xlarge | pq_raw | long | 16 | 4 | 0.948 | 0.86-1.03 | 2.4286 | 2.31 | 0.154 |
| m8i.4xlarge | vx_default | long | 16 | 4 | 0.933 | 0.88-0.97 | 2.4316 | 2.25 | 0.154 |
| m8i.4xlarge | vx_compact | long | 16 | 4 | 0.853 | 0.77-0.90 | 2.4823 | 2.11 | 0.143 |
| m8i.4xlarge | pq_zstd | wide | 16 | 4 | 0.941 | 0.87-0.97 | 2.4497 | 2.27 | 0.158 |
| m8i.4xlarge | pq_ticks_delta_zstd | wide | 16 | 4 | 0.875 | 0.53-0.91 | 2.4353 | 2.07 | 0.147 |
| m8i.4xlarge | pq_raw | wide | 16 | 4 | 0.924 | 0.84-0.98 | 2.4346 | 2.29 | 0.166 |
| m8i.4xlarge | vx_default | wide | 16 | 4 | 0.910 | 0.71-0.93 | 2.3899 | 2.15 | 0.147 |
| m8i.4xlarge | vx_compact | wide | 16 | 4 | 0.884 | 0.53-0.90 | 2.4616 | 2.17 | 0.153 |
| m8i.4xlarge | pq_zstd | long | 16 | 16 | 0.610 | 0.59-0.64 | 2.1975 | 1.37 | 0.096 |
| m8i.4xlarge | pq_ticks_delta_zstd | long | 16 | 16 | 0.653 | 0.42-0.70 | 2.2080 | 1.45 | 0.100 |
| m8i.4xlarge | pq_raw | long | 16 | 16 | 0.809 | 0.77-0.83 | 2.3832 | 1.93 | 0.131 |
| m8i.4xlarge | vx_default | long | 16 | 16 | 0.623 | 0.56-0.64 | 2.2149 | 1.38 | 0.093 |
| m8i.4xlarge | vx_compact | long | 16 | 16 | 0.626 | 0.59-0.69 | 2.2876 | 1.43 | 0.101 |
| m8i.4xlarge | pq_zstd | wide | 16 | 16 | 0.806 | 0.71-0.84 | 2.3953 | 1.89 | 0.128 |
| m8i.4xlarge | pq_ticks_delta_zstd | wide | 16 | 16 | 0.709 | 0.50-0.73 | 2.3246 | 1.65 | 0.113 |
| m8i.4xlarge | pq_raw | wide | 16 | 16 | 0.857 | 0.76-0.90 | 2.3065 | 2.02 | 0.139 |
| m8i.4xlarge | vx_default | wide | 16 | 16 | 0.745 | 0.71-0.77 | 2.3089 | 1.72 | 0.114 |
| m8i.4xlarge | vx_compact | wide | 16 | 16 | 0.726 | 0.54-0.74 | 2.3545 | 1.68 | 0.117 |
| m8i.4xlarge | pq_zstd | long | 64 | 4 | 0.892 | 0.82-0.96 | 2.5056 | 2.33 | 0.167 |
| m8i.4xlarge | pq_ticks_delta_zstd | long | 64 | 4 | 0.842 | 0.77-0.92 | 2.5024 | 2.06 | 0.148 |
| m8i.4xlarge | pq_raw | long | 64 | 4 | 0.911 | 0.79-0.96 | 2.6669 | 2.44 | 0.172 |
| m8i.4xlarge | vx_default | long | 64 | 4 | 0.876 | 0.80-0.95 | 2.5279 | 2.27 | 0.157 |
| m8i.4xlarge | vx_compact | long | 64 | 4 | 0.839 | 0.68-0.94 | 2.4823 | 2.09 | 0.147 |
| m8i.4xlarge | pq_zstd | wide | 64 | 4 | 0.906 | 0.78-0.93 | 2.7763 | 2.55 | 0.184 |
| m8i.4xlarge | pq_ticks_delta_zstd | wide | 64 | 4 | 0.586 | 0.51-0.87 | 2.6567 | 1.56 | 0.119 |
| m8i.4xlarge | pq_raw | wide | 64 | 4 | 0.915 | 0.86-0.95 | 2.7294 | 2.51 | 0.176 |
| m8i.4xlarge | vx_default | wide | 64 | 4 | 0.729 | 0.61-0.76 | 2.7139 | 1.92 | 0.130 |
| m8i.4xlarge | vx_compact | wide | 64 | 4 | 0.591 | 0.49-0.85 | 2.6221 | 1.50 | 0.106 |
| m8i.4xlarge | pq_zstd | long | 64 | 16 | 0.603 | 0.59-0.63 | 2.2591 | 1.37 | 0.097 |
| m8i.4xlarge | pq_ticks_delta_zstd | long | 64 | 16 | 0.648 | 0.55-0.69 | 2.2570 | 1.42 | 0.099 |
| m8i.4xlarge | pq_raw | long | 64 | 16 | 0.810 | 0.74-0.86 | 2.3605 | 1.93 | 0.132 |
| m8i.4xlarge | vx_default | long | 64 | 16 | 0.614 | 0.60-0.64 | 2.2390 | 1.38 | 0.095 |
| m8i.4xlarge | vx_compact | long | 64 | 16 | 0.616 | 0.60-0.68 | 2.2390 | 1.38 | 0.103 |
| m8i.4xlarge | pq_zstd | wide | 64 | 16 | 0.846 | 0.81-0.86 | 2.4860 | 2.10 | 0.154 |
| m8i.4xlarge | pq_ticks_delta_zstd | wide | 64 | 16 | 0.711 | 0.69-0.72 | 2.3246 | 1.64 | 0.114 |
| m8i.4xlarge | pq_raw | wide | 64 | 16 | 0.842 | 0.80-0.90 | 2.5628 | 2.14 | 0.157 |
| m8i.4xlarge | vx_default | wide | 64 | 16 | 0.732 | 0.59-0.74 | 2.3494 | 1.72 | 0.124 |
| m8i.4xlarge | vx_compact | wide | 64 | 16 | 0.712 | 0.51-0.75 | 2.3010 | 1.68 | 0.116 |

## (a') fetch only, all datasets, per VM and config (median over datasets of the per-dataset median)
| VM | C | range MB | comp GB/s | CPU-s/GB | vCPUs busy |
|---|---|---|---|---|---|
| m8i.xlarge | 16 | 4 | 0.813 | 2.6902 | 2.15 |
| m8i.xlarge | 16 | 16 | 0.703 | 2.6385 | 1.84 |
| m8i.xlarge | 64 | 4 | 0.763 | 2.9924 | 2.17 |
| m8i.xlarge | 64 | 16 | 0.701 | 2.7207 | 1.90 |
| m8i.4xlarge | 16 | 4 | 0.917 | 2.4349 | 2.21 |
| m8i.4xlarge | 16 | 16 | 0.717 | 2.3077 | 1.67 |
| m8i.4xlarge | 64 | 4 | 0.859 | 2.6394 | 2.18 |
| m8i.4xlarge | 64 | 16 | 0.712 | 2.3128 | 1.66 |

## (b) fetch + decode pipelined (config C=16, 4 MB) vs (c) decode only from RAM
| VM | format | table | comp GB/s (b) | dec GB/s (b) | range (b) | vCPUs busy (b) | util total (b) | CPU-s/comp GB (b) | comp GB/s (c) | dec GB/s (c) | range (c) | CPU-s/comp GB (c) | vCPUs busy (c) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| m8i.xlarge | Parquet zstd | long | 0.402 | 1.506 | 1.47-1.72 | 2.43 | 0.629 | 6.120 | 0.687 | 2.570 | 2.54-2.65 | 3.307 | 2.29 |
| m8i.xlarge | Parquet zstd | wide | 0.508 | 0.600 | 0.58-0.67 | 2.86 | 0.737 | 5.625 | 1.171 | 1.382 | 1.35-1.39 | 2.849 | 3.33 |
| m8i.xlarge | Parquet ticks+DELTA+zstd | long | 0.394 | 3.542 | 3.44-3.98 | 2.69 | 0.690 | 6.722 | 0.714 | 6.427 | 6.32-6.83 | 3.974 | 2.87 |
| m8i.xlarge | Parquet ticks+DELTA+zstd | wide | 0.394 | 1.419 | 1.38-1.58 | 2.55 | 0.661 | 6.365 | 0.763 | 2.746 | 2.72-2.81 | 3.598 | 2.72 |
| m8i.xlarge | Parquet uncompressed | long | 0.694 | 1.435 | 1.38-1.80 | 2.51 | 0.658 | 3.609 | 3.606 | 7.457 | 7.14-7.66 | 0.863 | 3.11 |
| m8i.xlarge | Parquet uncompressed | wide | 0.699 | 0.583 | 0.56-0.71 | 2.49 | 0.654 | 3.588 | 3.175 | 2.646 | 2.62-2.69 | 0.846 | 2.70 |
| m8i.xlarge | Vortex default | long | 0.563 | 2.441 | 2.01-3.06 | 2.52 | 0.656 | 4.478 | 2.651 | 11.487 | 7.23-12.83 | 1.059 | 2.87 |
| m8i.xlarge | Vortex default | wide | 0.369 | 0.957 | 0.86-1.13 | 1.62 | 0.427 | 4.415 | 0.646 | 1.675 | 1.50-1.96 | 1.620 | 1.05 |
| m8i.xlarge | Vortex compact | long | 0.274 | 2.399 | 1.94-2.84 | 2.97 | 0.767 | 10.854 | 0.487 | 4.267 | 3.48-4.65 | 6.863 | 3.34 |
| m8i.xlarge | Vortex compact | wide | 0.195 | 0.668 | 0.60-0.72 | 1.32 | 0.343 | 6.849 | 0.239 | 0.820 | 0.80-0.88 | 4.335 | 1.03 |
| m8i.4xlarge | Parquet zstd | long | 0.468 | 1.750 | 1.68-1.82 | 2.60 | 0.170 | 5.442 | 0.815 | 3.049 | 2.90-3.11 | 2.937 | 2.37 |
| m8i.4xlarge | Parquet zstd | wide | 0.771 | 0.910 | 0.81-0.96 | 4.37 | 0.283 | 5.680 | 2.638 | 3.113 | 3.03-3.19 | 3.067 | 8.12 |
| m8i.4xlarge | Parquet ticks+DELTA+zstd | long | 0.468 | 4.213 | 3.95-4.42 | 2.95 | 0.195 | 6.379 | 0.883 | 7.945 | 7.71-8.33 | 3.631 | 3.21 |
| m8i.4xlarge | Parquet ticks+DELTA+zstd | wide | 0.494 | 1.777 | 1.72-1.87 | 3.73 | 0.238 | 7.527 | 1.032 | 3.714 | 3.59-3.80 | 4.981 | 5.09 |
| m8i.4xlarge | Parquet uncompressed | long | 0.835 | 1.728 | 1.66-1.78 | 2.74 | 0.184 | 3.291 | 4.444 | 9.191 | 8.79-9.42 | 0.783 | 3.42 |
| m8i.4xlarge | Parquet uncompressed | wide | 0.868 | 0.724 | 0.67-0.78 | 3.13 | 0.208 | 3.575 | 4.437 | 3.697 | 3.59-3.76 | 1.153 | 5.14 |
| m8i.4xlarge | Vortex default | long | 0.611 | 2.649 | 2.42-3.14 | 3.33 | 0.217 | 5.296 | 3.210 | 13.910 | 12.20-16.62 | 1.685 | 5.42 |
| m8i.4xlarge | Vortex default | wide | 0.386 | 1.000 | 0.95-1.10 | 1.64 | 0.110 | 4.213 | 0.562 | 1.458 | 1.27-1.69 | 1.904 | 1.06 |
| m8i.4xlarge | Vortex compact | long | 0.399 | 3.499 | 2.99-4.21 | 4.99 | 0.331 | 12.120 | 1.024 | 8.973 | 7.60-10.01 | 8.031 | 8.33 |
| m8i.4xlarge | Vortex compact | wide | 0.195 | 0.668 | 0.60-0.71 | 1.31 | 0.087 | 6.742 | 0.226 | 0.773 | 0.74-0.83 | 4.548 | 1.03 |

## CPU-seconds per GB split (per compressed GB, and per decoded GB)
| VM | format | table | fetch CPU-s/comp GB (a) | decode CPU-s/comp GB (c, RAM) | pipeline total CPU-s/comp GB (b) | pipeline minus fetch (b-a) | decode CPU-s/dec GB (c) | fetch CPU-s/dec GB (a) |
|---|---|---|---|---|---|---|---|---|
| m8i.xlarge | Parquet zstd | long | 2.711 | 3.307 | 6.120 | 3.409 | 0.883 | 0.724 |
| m8i.xlarge | Parquet zstd | wide | 2.740 | 2.849 | 5.625 | 2.885 | 2.414 | 2.322 |
| m8i.xlarge | Parquet ticks+DELTA+zstd | long | 2.650 | 3.974 | 6.722 | 4.072 | 0.442 | 0.294 |
| m8i.xlarge | Parquet ticks+DELTA+zstd | wide | 2.712 | 3.598 | 6.365 | 3.653 | 1.000 | 0.753 |
| m8i.xlarge | Parquet uncompressed | long | 2.690 | 0.863 | 3.609 | 0.919 | 0.417 | 1.300 |
| m8i.xlarge | Parquet uncompressed | wide | 2.691 | 0.846 | 3.588 | 0.897 | 1.015 | 3.229 |
| m8i.xlarge | Vortex default | long | 2.672 | 1.059 | 4.478 | 1.806 | 0.244 | 0.617 |
| m8i.xlarge | Vortex default | wide | 2.673 | 1.620 | 4.415 | 1.742 | 0.625 | 1.031 |
| m8i.xlarge | Vortex compact | long | 2.726 | 6.863 | 10.854 | 8.128 | 0.783 | 0.311 |
| m8i.xlarge | Vortex compact | wide | 2.676 | 4.335 | 6.849 | 4.174 | 1.265 | 0.781 |
| m8i.4xlarge | Parquet zstd | long | 2.423 | 2.937 | 5.442 | 3.019 | 0.785 | 0.647 |
| m8i.4xlarge | Parquet zstd | wide | 2.450 | 3.067 | 5.680 | 3.230 | 2.599 | 2.076 |
| m8i.4xlarge | Parquet ticks+DELTA+zstd | long | 2.502 | 3.631 | 6.379 | 3.876 | 0.404 | 0.278 |
| m8i.4xlarge | Parquet ticks+DELTA+zstd | wide | 2.435 | 4.981 | 7.527 | 5.092 | 1.384 | 0.677 |
| m8i.4xlarge | Parquet uncompressed | long | 2.429 | 0.783 | 3.291 | 0.863 | 0.379 | 1.174 |
| m8i.4xlarge | Parquet uncompressed | wide | 2.435 | 1.153 | 3.575 | 1.140 | 1.384 | 2.922 |
| m8i.4xlarge | Vortex default | long | 2.432 | 1.685 | 5.296 | 2.865 | 0.389 | 0.561 |
| m8i.4xlarge | Vortex default | wide | 2.390 | 1.904 | 4.213 | 1.823 | 0.734 | 0.921 |
| m8i.4xlarge | Vortex compact | long | 2.482 | 8.031 | 12.120 | 9.637 | 0.917 | 0.283 |
| m8i.4xlarge | Vortex compact | wide | 2.462 | 4.548 | 6.742 | 4.281 | 1.327 | 0.718 |

## Dataset sizes (median over runs)
| table | format | compressed bytes | decoded (Arrow) bytes | ratio dec/comp |
|---|---|---|---|---|
| long | Parquet zstd | 0.487 GB | 1.823 GB | 3.74 |
| long | Parquet ticks+DELTA+zstd | 0.204 GB | 1.834 GB | 9.00 |
| long | Parquet uncompressed | 0.881 GB | 1.823 GB | 2.07 |
| long | Vortex default | 0.415 GB | 1.800 GB | 4.33 |
| long | Vortex compact | 0.205 GB | 1.800 GB | 8.76 |
| wide | Parquet zstd | 0.551 GB | 0.650 GB | 1.18 |
| wide | Parquet ticks+DELTA+zstd | 0.181 GB | 0.650 GB | 3.60 |
| wide | Parquet uncompressed | 0.780 GB | 0.650 GB | 0.83 |
| wide | Vortex default | 0.247 GB | 0.640 GB | 2.59 |
| wide | Vortex compact | 0.187 GB | 0.640 GB | 3.43 |

## 9. Throughput model output (`model.py`)

| VM | vCPU | NIC GB/s | format | table | fetch CPU/GB copy (a) | fetch CPU/GB nocopy (diag) | decode CPU/comp GB (c) | dec/comp ratio | CPU-bound comp GB/s (copy) | comp GB/s limit (copy) | dec GB/s (copy) | dec GB/s (nocopy) | dec GB/s (nocopy - TLS AES) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| m8i.xlarge | 4 | 1.562 | Parquet zstd | long | 2.71 | 1.35 | 3.31 | 3.74 | 0.66 | 0.66 | 2.49 | 3.22 | 3.26 |
| m8i.xlarge | 4 | 1.562 | Parquet zstd | wide | 2.74 | 1.35 | 2.85 | 1.18 | 0.72 | 0.72 | 0.84 | 1.13 | 1.14 |
| m8i.xlarge | 4 | 1.562 | Parquet ticks+DELTA+zstd | long | 2.65 | 1.35 | 3.97 | 9.00 | 0.60 | 0.60 | 5.43 | 6.77 | 6.84 |
| m8i.xlarge | 4 | 1.562 | Parquet ticks+DELTA+zstd | wide | 2.71 | 1.35 | 3.60 | 3.60 | 0.63 | 0.63 | 2.28 | 2.91 | 2.95 |
| m8i.xlarge | 4 | 1.562 | Parquet uncompressed | long | 2.69 | 1.35 | 0.86 | 2.07 | 1.13 | 1.13 | 2.33 | 3.23 | 3.23 |
| m8i.xlarge | 4 | 1.562 | Parquet uncompressed | wide | 2.69 | 1.35 | 0.85 | 0.83 | 1.13 | 1.13 | 0.94 | 1.30 | 1.30 |
| m8i.xlarge | 4 | 1.562 | Vortex default | long | 2.67 | 1.35 | 1.06 | 4.33 | 1.07 | 1.07 | 4.65 | 6.77 | 6.77 |
| m8i.xlarge | 4 | 1.562 | Vortex default | wide | 2.67 | 1.35 | 1.62 | 2.59 | 0.93 | 0.93 | 2.42 | 3.50 | 3.57 |
| m8i.xlarge | 4 | 1.562 | Vortex compact | long | 2.73 | 1.35 | 6.86 | 8.76 | 0.42 | 0.42 | 3.65 | 4.27 | 4.30 |
| m8i.xlarge | 4 | 1.562 | Vortex compact | wide | 2.68 | 1.35 | 4.33 | 3.43 | 0.57 | 0.57 | 1.96 | 2.41 | 2.44 |
| m8i.4xlarge | 16 | 3.125 | Parquet zstd | long | 2.42 | 1.66 | 2.94 | 3.74 | 2.98 | 2.98 | 11.17 | 11.70 | 11.70 |
| m8i.4xlarge | 16 | 3.125 | Parquet zstd | wide | 2.45 | 1.66 | 3.07 | 1.18 | 2.90 | 2.90 | 3.42 | 3.69 | 3.69 |
| m8i.4xlarge | 16 | 3.125 | Parquet ticks+DELTA+zstd | long | 2.50 | 1.66 | 3.63 | 9.00 | 2.61 | 2.61 | 23.47 | 27.19 | 27.50 |
| m8i.4xlarge | 16 | 3.125 | Parquet ticks+DELTA+zstd | wide | 2.44 | 1.66 | 4.98 | 3.60 | 2.16 | 2.16 | 7.77 | 8.67 | 8.74 |
| m8i.4xlarge | 16 | 3.125 | Parquet uncompressed | long | 2.43 | 1.66 | 0.78 | 2.07 | 4.98 | 3.12 | 6.46 | 6.46 | 6.46 |
| m8i.4xlarge | 16 | 3.125 | Parquet uncompressed | wide | 2.43 | 1.66 | 1.15 | 0.83 | 4.46 | 3.12 | 2.60 | 2.60 | 2.60 |
| m8i.4xlarge | 16 | 3.125 | Vortex default | long | 2.43 | 1.66 | 1.69 | 4.33 | 3.89 | 3.12 | 13.54 | 13.54 | 13.54 |
| m8i.4xlarge | 16 | 3.125 | Vortex default | wide | 2.39 | 1.66 | 1.90 | 2.59 | 3.73 | 3.12 | 8.11 | 8.11 | 8.11 |
| m8i.4xlarge | 16 | 3.125 | Vortex compact | long | 2.48 | 1.66 | 8.03 | 8.76 | 1.52 | 1.52 | 13.33 | 14.46 | 14.55 |
| m8i.4xlarge | 16 | 3.125 | Vortex compact | wide | 2.46 | 1.66 | 4.55 | 3.43 | 2.28 | 2.28 | 7.82 | 8.83 | 8.91 |

AES-GCM estimate per GB (CPU-s): 0.0590 (AES-128-GCM)
nocopy fetch CPU/GB medians: {'m8i.xlarge': 1.345, 'm8i.4xlarge': 1.664}
