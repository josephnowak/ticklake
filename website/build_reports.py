# /// script
# requires-python = ">=3.11"
# dependencies = ["mistune==3.4.0"]
# ///
"""Run uv run --script website/build_reports.py after changing benchmark reports."""

import re
from html import escape, unescape
from pathlib import Path

import mistune

ROOT = Path(__file__).resolve().parent
BASE = "https://github.com/josephnowak/ticklake/tree/main/benchmarks/"
REPORTS = {
    "rust-questdb": (
        "Ticklake and QuestDB",
        "Network bursts, sustained writes, history, reads, durability, bars and failover. Separate two-machine and single-host runs.",
    ),
    "parallel-ingestion": (
        "Parallel ingestion on S3",
        "1 to 16 workers on AWS EC2 with S3 Express. Compare shared keys, disjoint keys, trading days and task sizes.",
    ),
    "rust-indexes": (
        "34,000 securities in one read",
        "One read_matrix call returned the full 3,780-weekday history from S3 Express in 0.64 s. Median of five reads.",
    ),
    "rust-matrix": (
        "Matrix batches in memory",
        "Compare first-batch latency and total scan time with different batch sizes and overlaps.",
    ),
    "rust-mirrors": (
        "Mirrors per node",
        "Up to 5,000 subscribers of one node, each with its own connection, before and after the node learned to serve them together.",
    ),
    "rust-bars": (
        "Bar expressions",
        "Single-core aggregation of four million ticks, including weighted prices and custom arithmetic. Network and storage excluded.",
    ),
    "matrixwrite": (
        "Icechunk and Parquet layouts",
        "Historical Python experiment on local disk. System B used Icechunk and Zarr. These are prototype layouts, not the current Rust engine.",
    ),
    "rust-scan": (
        "Query CPU and memory",
        "10M and 40M rows. Compare Arrow reads, SQL, Polars and replay on a local directory.",
    ),
    "rust-ingest": (
        "Live ingestion",
        "Producer, node and subscriber on one host. TCP and TLS over loopback.",
    ),
    "memory": (
        "Node memory and keys",
        "How producer count and key count affect the live path on an eight-core host.",
    ),
    "rust-transport": (
        "Transport latency",
        "TCP, TLS, ZeroMQ and QUIC between threads on one host.",
    ),
    "s3commits": (
        "Conditional commits",
        "S3 Express metadata operations and concurrent writers using PyIceberg.",
    ),
    "s3decode": (
        "Fetch and decode costs",
        "CPU, network and compression on S3 Express with four and sixteen vCPUs.",
    ),
    "bulkingest": (
        "One upload or two?",
        "Direct Parquet versus Arrow IPC staging and later compaction on S3 Express.",
    ),
    "rust-build": (
        "Building Ticklake",
        "Cold and incremental builds, dependency choices and compiler settings.",
    ),
}


def display_copy(source: str) -> str:
    """Keep provenance in the linked reports and omit run timestamps from the site."""
    date = r"\d{4}-\d{2}-\d{2}"
    stamp = r"\d{8}T\d{6}Z"
    source = re.sub(r"^Run date: [^.]+\. |^\* Stamps: .*\n", "", source, flags=re.M)
    source = re.sub(rf" \((?:{date}|stamp {stamp})\)", "", source)
    source = re.sub(rf"on since {date}", "now on by default", source)
    source = re.sub(rf"^({date}), on the", "On the", source, flags=re.M)
    source = re.sub(rf"^{date}, ", "", source, flags=re.M)
    source = re.sub(rf",? {date}", "", source)
    source = re.sub(stamp, "RUN_ID", source)
    source = re.sub(
        r"^(?:- Coiled cluster and worker runs|Coiled software environments).*\n?",
        "",
        source,
        flags=re.M,
    )
    labels = {
        "from a Dask cluster": "from parallel workers",
        "`dask_load.py`. 1 to 16 workers of Dask on": "1 to 16 workers on AWS EC2 instances of type",
        "Coiled, region": "AWS EC2, region",
        "Coiled m8i.xlarge": "AWS EC2 m8i.xlarge",
        "upload and Coiled launch": "upload and instance launch",
        "| Dask | `coiled.Cluster`": "| Worker setup | AWS EC2",
        "a Dask task": "a task",
        "Coiled images": "instance images",
        "files in memory": "in-memory object store",
    }
    for original, label in labels.items():
        source = source.replace(original, label)
    return source


RATE = "Throughput in millions of rows per second (M rows/s). Higher is better."
LATENCY = "Latency in milliseconds (ms), median / 99th percentile (p50 / p99). Lower is better."
TIME = "Elapsed time in seconds (s). Lower is better."
COST = "CPU seconds per GB. Lower is better for the same workload."
IO = (
    "Throughput in GB/s. Higher is better. "
    + COST
    + " Busy vCPUs describe resource use."
)
COMPRESSION = "Decoded size ÷ compressed size. Higher means better compression."
STAGES = (
    "Lower is better for elapsed seconds and transferred GB. Objects are counts. "
    "CPU utilization is a fraction of capacity (1 = 100%), not a performance score."
)
MATRIX = "Lower is better for elapsed seconds (s), peak memory (MB) and storage (GB)."
FOLLOW = (
    "Lower is better for the median delay (p50) and for the time to write 20 s of rows. "
    "CPU is in busy cores."
)
LIVE = "Higher is better for rows/s (M = million). Lower is better for latency in milliseconds (ms)."

# One note per source table in report order. Stop the build when the count changes.
NOTES = {
    "rust-questdb": [
        "Higher is better for millions of rows/s. Lower is better for CPU seconds. Two runs of each.",
        "Millions of rows/s. Higher is better. Two runs of each.",
        LATENCY,
        "Millions of rows/s. Higher is better. Two runs of each.",
        RATE,
        RATE,
        RATE,
        "Median latency (p50) in milliseconds. Lower is better.",
        "Lower is better for median latency (ms) and CPU seconds per million rows.",
        RATE,
        "Rows/s is the input rate. All four wait times are in milliseconds. Lower is better.",
        "Higher is better for millions of rows/s. Lower is better for seconds and stored GB at equal row counts.",
        LIVE + " Lower CPU seconds per million rows is better.",
        RATE,
        RATE,
        RATE,
        LATENCY,
        LATENCY,
        LATENCY,
        "Accepted and durable throughput in M rows/s. Higher is better. " + LATENCY,
    ],
    "parallel-ingestion": [RATE],
    "rust-indexes": [TIME] * 5,
    "rust-matrix": [TIME],
    "rust-mirrors": [
        FOLLOW,
        FOLLOW,
        FOLLOW,
        "Lower is better for delay in milliseconds (ms) and CPU in busy cores. Sent data describes the load.",
        "Lower is better in every column. Memory in MB, CPU in busy cores, requests per second.",
        "Seconds (s) from the kill until receivers had new rows. Lower is better.",
    ],
    "rust-bars": [RATE],
    "matrixwrite": [MATRIX, MATRIX + " Verification should pass for all fields."],
    "rust-scan": [
        "Lower is better for elapsed seconds, memory in MB and node CPU seconds. M = million input rows."
    ],
    "rust-ingest": [LIVE],
    "memory": [LIVE, LATENCY],
    "rust-build": [TIME, TIME],
    "rust-transport": [
        "Higher is better for messages/s (M = million) and GB/s. Lower is better for round-trip time in microseconds (µs).",
        "Higher is better for GB/s. Lower is better for dropped messages (%).",
        "Each pair shows GB/s (higher is better), then median round-trip time (µs or ms, lower is better). Lower UDP loss (%) is better.",
    ],
    "s3commits": [
        "Latency in milliseconds (ms). Lower is better at each percentile and for the maximum.",
        "Higher is better for commits/s. Lower is better for elapsed time (s), latency (ms), retries and failures. Counts check completeness.",
    ],
    "s3decode": [
        "Test configuration. Sizes and counts describe the inputs.",
        IO,
        IO,
        IO,
        COST + " Decode share (%) describes the split of CPU time.",
        "Estimated throughput in GB/s. Higher is better.",
        IO + " Utilization describes CPU load.",
        IO,
        IO + " Utilization describes CPU load.",
        COST,
        COMPRESSION + " File sizes are in GB.",
        IO + " " + COMPRESSION,
    ],
    "bulkingest": [
        "UTC clock times (HH:MM:SS). Ranges show stage start and end times.",
        STAGES,
        STAGES,
        STAGES,
        TIME
        + " Ratios divide stage time by direct-write time. Lower is better. 1× means equal time.",
        TIME,
    ],
}


def label_tables(html, key):
    tables = html.split("<table>")
    notes = NOTES[key]
    if len(notes) != len(tables) - 1:
        raise ValueError(f"{key}: check measurement notes against the source tables")
    parts = [tables[0]]
    for i, (note, table) in enumerate(zip(notes, tables[1:], strict=True)):
        if note == RATE:
            head, rest = table.split("</thead>", 1)
            first, metrics = head.split("</th>", 1)
            metrics = metrics.replace("</th>", " (M rows/s)</th>")
            table = first + "</th>" + metrics + "</thead>" + rest
        label = f"{key}-units-{i}"
        parts.append(
            f'<div class="units" id="{label}">{escape(note)}</div>'
            f'<div class="sheet" tabindex="0"><table aria-describedby="{label}">'
            + table.replace("</table>", "</table></div>")
        )
    return "".join(parts)


def securities_report(source: str) -> str:
    """Present current measurements from the 100-index run, retaining the raw study in Git."""
    setup, study = source.split("## Many indexes in one table, on S3 Express")
    results, formats = study.split("## Parquet and Vortex 0.99")
    reads, writes = re.findall(r"^\|.*(?:\n\|.*)+", results, re.M)

    def column(table: str, heading: str) -> str:
        rows = [line.strip("|").split("|") for line in table.splitlines()]
        at = [label.strip() for label in rows[0]].index(heading)
        return "\n".join(f"| {r[0].strip()} | {r[at].strip()} |" for r in rows[2:])

    read_times = column(reads, "100 indexes").replace(
        "all of it (1 GB of matrix)", "34,000 securities, full history (1 GB)"
    )
    write_times = column(writes, "Now")
    commands = setup[setup.index("```bash") : setup.index("**Every read")].strip()
    return f"""## Full history and smaller selections

One call to `read_matrix` returned a 1 GB matrix in one batch. Each of the 34,000 columns represents
a security and each of the 3,780 rows represents a weekday. The synthetic dataset spans more than
14 years and contains 64.1 million weights. Securities have different membership periods, so some
cells have no value.

| Selection | Median read time (s) |
|---|---:|
{read_times}

## How the scan was measured

An AWS m6i.2xlarge (8 vCPUs, 30 GB) read from S3 Express. The benchmark opened the table for each
read and timed the operation until the matrix was available. It ran each selection five times and
checked the first result against the input. Strategy calculations were excluded.

The table held 100 indexes partitioned by index and year. Each read selected one index, with a
different index in each repetition. Its 15 yearly files hold one field of weights. The 1 GB figure
describes the returned matrix. A single scan can issue multiple storage requests.
[See how partitions narrow the read](docs.html#system-6/many-indexes-in-one-table).

## Write measurements

| Write workload | Elapsed time (s) |
|---|---:|
{write_times}

## Reproducing the study

{commands}

## Parquet and Vortex 0.99
{formats}"""


md = mistune.create_markdown(escape=True, plugins=["table"])
cards = []
sections = []
for key, (title, intro) in REPORTS.items():
    folder, name = (
        ("rust-ingest", "MEMORY.md") if key == "memory" else (key, "RESULTS.md")
    )
    if key == "parallel-ingestion":
        folder = "rust-dask"
    directory = ROOT.parent / "benchmarks" / folder
    source = display_copy((directory / name).read_text(encoding="utf-8"))
    if key == "rust-indexes":
        source = securities_report(source)
    if key == "rust-matrix":
        # Keep the original API measurements in the linked source report.
        source = source.split("## Earlier window benchmarks")[0]
        source = re.sub(
            r"^\| Earlier `scan_window`.*\n|^\* The windows looked.*\n",
            "",
            source,
            flags=re.M,
        )
        source = source.replace(
            "[one index from a table of 100](../rust-indexes/RESULTS.md)",
            "[the full history of 34,000 securities](#rust-indexes)",
        )
    html = md(source)
    if key == "parallel-ingestion":
        # Use the measured rows for all four strategies in the overview too.
        scaling = html.split("<table>", 1)[1].split("</table>", 1)[0]
    html = html.replace("../rust-questdb/RESULTS.md", "#rust-questdb")
    html = label_tables(html, key)
    toc = []

    def heading(match, key=key, toc=toc):
        level, caption = match.groups()
        anchor = f"{key}-{len(toc) + 1}"
        label = escape(unescape(re.sub("<[^>]+>", "", caption)))
        toc.append(f'<a href="#{anchor}">{label}</a>')
        tag = "h2" if level in ("1", "2") else "h3"
        return f'<{tag} id="{anchor}">{caption}</{tag}>'

    html = re.sub(r"<h([1-6])>(.*?)</h[1-6]>", heading, html)
    code = (
        "Browse benchmark code ↗"
        if folder.startswith("rust-")
        else "Historical study · scripts not retained"
    )
    code_link = (
        f'<a href="{BASE}{folder}">{code}</a>'
        if folder.startswith("rust-")
        else f"<span>{code}</span>"
    )
    cards.append(
        f'<a href="#{key}"><small>Report {len(cards) + 1:02} ↗</small><h3>{title}</h3><p>{intro}</p></a>'
    )
    sections.append(f"""<section class="study" id="{key}" hidden>
    <div class="lead"><a class="eyebrow" href="#all">← All benchmarks</a>
    <h1>{title}</h1><p>{intro}</p><div class="jump"><a href="{BASE.replace("/tree/", "/blob/")}{folder}/{name}">Original report ↗</a>{code_link}</div></div>
    <div class="research"><aside><small>In this report</small>{"".join(toc)}</aside><div class="paper">{html}</div></div></section>""")
template = (ROOT / "reports.template").read_text(encoding="utf-8")
template = template.replace("WORKER_TABLE", scaling)
(ROOT / "benchmarks.html").write_text(
    template.replace("REPORT_CARDS", "\n".join(cards)).replace(
        "REPORT_PAGES", "\n".join(sections)
    ),
    encoding="utf-8",
)
