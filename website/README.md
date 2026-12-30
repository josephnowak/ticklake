# Ticklake website

The [live site](https://josephnowak.github.io/ticklake/) runs on GitHub Pages. After a merge to main that changes website files, the Pages workflow uploads the HTML, CSS, JS, SVGs and fonts. Regenerate the checked-in documentation and benchmark pages before merging changes to their inputs.

Open [index.html](index.html) directly in a browser. For local HTTP preview, run
`python -m http.server 8000 --bind 127.0.0.1 --directory website` from the repository root.
Deploy the directory as static files. The generated benchmark page is included, so serving the site requires no build or Ticklake runtime.

## Documentation

Open [Docs](docs.html) directly. The language switch remembers your choice. The query preview evaluates four sample records in JavaScript and generates equivalent programs for local execution. It never submits queries or credentials to a server.

Edit the guides under [docs](../docs/README.md). The Rust guide and Python guide share numbered topics. Rebuild the checked-in bundle from the repository root after changing Markdown or public APIs.

```bash
cargo doc --locked --no-deps --lib -p ticklake -p ticklake-node -p ticklake-table -p ticklake-sql -p ticklake-finance -p ticklake-gateway -p ticklake-core -p ticklake-store -p ticklake-iceberg -p ticklake-s3 -p ticklake-control -p ticklake-sim -p ticklake-conformance
uv run --script website/build_docs.py
```

The generator reads the default Cargo output directory, Python source and the Rust starter in the crate README. Rust re-exports appear under each public path. For changed Mermaid blocks, run `node website/doc_diagrams.cjs` before rebuilding. This step uses locally installed Chrome, playwright-core and mermaid. The deployed site only needs the generated SVGs and static site files.

The [founder’s letter](why.html) expands the homepage introduction. [reliability.js](reliability.js) illustrates three failure cases without starting nodes. The [S3 index study](../benchmarks/rust-indexes/RESULTS.md) and [in-memory batch tests](../benchmarks/rust-matrix/RESULTS.md) measure different datasets. Keep the distinction visible in the homepage and report summaries.

## Identity

**Backtest every tick.** The [lag portrait](mark.svg) plots a two-frequency signal against
itself half a period earlier. Use the double loop next to the Ticklake wordmark or as the site icon.
[Explore the original study](identity.html#1-5) with Graphite + Mint selected.

| Role | Color |
| --- | --- |
| Mint for the mark, actions and data | `#5AF6AC` |
| Graphite background | `#121414` |
| Section panels | `#1D201F` |
| Headlines | `#E1E2D6` |
| Secondary text | `#A3B5AE` |

Inter sets the headings and body text. IBM Plex Mono sets the labels, measurements and code.
The Latin font files and their licenses are in [fonts](fonts/).

## Content

- [Navigation](navigation.js) is shared by the homepage, [backtesting](backtesting.html),
  [architecture](cluster.html), [bulk ingestion](bulk.html), [blog](blog.html) and [benchmarks](benchmarks.html).
- To refresh the full reports, run `uv run --script website/build_reports.py` from the repository root.
  Edit `reports.template` for the curated comparisons. Check the summaries and links in
  `site.js` when changing report headings or measurements. The HTML embeds the local reports
  so that tables and section links also work offline.

- [Live cluster](cluster.html) and [parallel bulk ingestion](bulk.html) share the
  interactive diagrams in [architecture.js](architecture.js). The walkthroughs illustrate
  data paths and visibility changes. They do not execute jobs or measure performance.
- [wave.js](wave.js) draws the price trace. [surface.js](surface.js) draws the particle layer on a
  worker using OffscreenCanvas when served over HTTP(S) in a supported browser. Direct file previews
  use a slower redraw cadence on the main thread. Both paths stop animating during scrolling and
  when hidden. The replay starts paused with reduced motion.
- [playground.js](playground.js) illustrates a fixed sample. [examples.js](examples.js) supplies
  complete Python and Rust programs. The language preference is shared with the documentation.
  Subscribe and Mirror start a node when run locally. Python Write and Query use the Polars extra.
  Both Backtest examples use `read_matrix` on the same calendar. SQL uses DataFusion and requires
  the additional `ticklake-sql` crate in Rust.
- [python.js](python.js) starts [Pyodide](https://pyodide.org/en/stable/usage/webworker.html)
  in a module worker only on Run. The first run downloads the pinned runtime from jsDelivr.
  The editor receives the sample prices and symbol. It runs standard Python, without Ticklake's
  native extension. Stop or close the editor to terminate the worker. As with the browser console,
  use only trusted code. The worker has access to network APIs.
- [home.css](home.css) contains homepage-specific styles. [pages.css](pages.css) styles the shared header.
- [site.js](site.js) contains the illustrative state transitions and workload charts.
  The examples follow the [Python guide](../docs/guide-python.md).
- Update the summary in [index.html](index.html) and charts together when the
  [ingestion](../benchmarks/rust-questdb/RESULTS.md), [index scan](../benchmarks/rust-indexes/RESULTS.md)
  or [parallel bulk](../benchmarks/rust-dask/RESULTS.md) measurements change.
  Keep burst, sustained and durable write rates distinct.

## Homepage checks

- Run `node --test website/wave.test.cjs` to check replay scheduling.
- Play, pause and seek the sample. With reduced motion enabled before loading, playback starts paused.
- Change the operation, language and symbol in the preview. Copy includes the table definition and sample prices.
- In the Python editor, run the default calculation for AAPL. It should show +0.71%. Check Stop and Reset.
- In the walkthrough, add and remove a node, stage four files, publish them and advance the matrix window.
  Before publication the example stays at 10,000 visible rows. After publication it shows 12,000.
- Select each worker count. These are individual runs from 27 December 2026 on AWS m8i.xlarge workers
  with same-zone S3 Express and 16 tasks per worker. The [Dask report](../benchmarks/rust-dask/RESULTS.md)
  gives 11.1, 21.5, 37.2, 72.6 and 133.1 million rows/s for 1, 2, 4, 8 and 16 workers.
- Inject each failure and step through recovery. Node and scheduler failures move ownership.
  The network and upload examples retry with the same owner. Each sequence ends with six durable rows.
