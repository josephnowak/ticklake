# Folding rows into bars

2026-12-27, m6i.2xlarge (8 vCPU), one core. 4 million ticks of 5,000 keys in batches of 10,000 go into bars of a second, as a node
does it with each batch that it accepted. Only the folding is measured, without network, log or store. Middle of three runs:

```bash
cargo test --release --workspace --test all bar_speed -- --ignored --nocapture
```

| Fields | Before expressions | With expressions |
|---|---:|---:|
| open, high, low, close, volume, count | 11.5 M rows/s | **14.5 M rows/s** |
| and the weighted mean | 10.6 | 13.6 |
| and `(price * size).sum()` | | 13.3 |
| and `price.max() - price.min()` | | 14.4 |
| and `price.mean()` and `price.std()` | | 12.9 |

* A definition becomes a program first, in which each column, expression and aggregation is there once. `max - min` has nothing new
  to compute for a row.
* There is one loop for each kind of aggregation, and before every row asked which one it was. Columns of doubles without nulls are
  not copied any more.
* The same ticks in a read, where they are not sorted by key, take 1.1 M rows/s on one core, before and after. Files are sorted by
  key, so this is the worst case.

Not measured: folding on several cores, and a whole cluster since this change.
