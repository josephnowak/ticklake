# Conformance suite

Language-neutral scenarios that every Ticklake implementation must pass. The Rust crates run them in
their tests (`crates/ticklake-conformance`).

* `scenarios/<component>/*.json`: one scenario per file. The code that reads them is `crates/ticklake-conformance`, and the tests
  of `ticklake-iceberg` and `ticklake-table`.
* A scenario runs in a fresh place: in memory, where faults can be provoked, in a directory, or on S3.

Rules:

* Scenarios state outcomes, not implementation details: ETags are only saved and passed back.
* Golden files (`*.golden.json`, next to their scenario) hold a canonical table state: random ids,
  UUIDs and timestamps replaced by placeholders, locations relative to the table.
  A changed golden file is a reviewed change.
* Scenarios that inject faults declare `"requires": ["faults"]`; other targets skip them.
* A scenario is never weakened to make an implementation pass.

| Component | Scenarios |
|---|---|
| `store` | object-store contract: conditional writes, ranges, listing, keys, faults |
| `iceberg` | catalog.json, `vN.metadata.json` commits, fast append, partition replace, watermarks, lost/duplicated/dropped commits, crash after commit; golden table states (`*.golden.json`) |
| `bulk` | matrix tables: partitions, series-/date-major order, only cells with data stored, decimal/fixed/double fields, aligned groups, replace, refused values, abort cleanup; golden layouts and exact read-back |
| `bulk` (in `read/`) | reads: `scan_matrix` with and without lives, union with tail sources (priority, epochs, unavailable sources) |
| `writer` | ingestion acks and sequences, deferred durable acks, crash recovery with and without the log, late ticks correcting bars, time triggers |
