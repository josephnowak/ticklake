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
  `index.html` when changing report headings or measurements. The HTML embeds the local reports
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
- [home.css](home.css) contains homepage-specific styles. [pages.css](pages.css) styles the shared header.
- [site.js](site.js) runs the cluster walkthrough and the entrance animations.
  The examples follow the [Python guide](../docs/guide-python.md).
- Update the summary and the QuestDB comparison in [index.html](index.html) when the
  [ingestion](../benchmarks/rust-questdb/RESULTS.md), [index scan](../benchmarks/rust-indexes/RESULTS.md)
  or [parallel bulk](../benchmarks/rust-dask/RESULTS.md) measurements change.
  Say which live rates are only in memory and which are saved to S3.
- [og.png](og.png) is the 1200×630 image for shared links. Capture the top of the homepage again after changing it.

## Homepage checks

- Run `node --test website/wave.test.cjs` to check replay scheduling.
- Play, pause and seek the sample. With reduced motion enabled before loading, playback starts paused.
- Change the operation, language and symbol in the preview. Copy includes the table definition and sample prices.
  The preview opens with the short example. Full program shows the setup that Copy always includes.
- In the walkthrough, add and remove a node.
- Inject each failure and step through recovery. Node and scheduler failures move ownership.
  The network and upload examples retry with the same owner. Each sequence ends with six durable rows.
