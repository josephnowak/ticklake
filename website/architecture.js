// Each frame describes the participants and messages in one part of the workflow.
const nodes = ["Node A|Scheduler", "Node B|MSFT", "Node C|NVDA"];
const files = ["Jan 05|Parquet", "Jan 06|Parquet", "Jan 07|Parquet"];
const workers = ["Worker A|Jan 05", "Worker B|Jan 06", "Worker C|Jan 07"];
const cluster = [
  {
    title: "The producer routes each tick.",
    copy: "The scheduler stores the placement map in S3. A producer uses it to send AAPL to A, MSFT to B and NVDA to C. Each owner buffers its rows and can deliver them to subscribers immediately.",
    result: "A received tick can be read before it is durable in S3.",
    flow: [
      ["Market feed|One producer"],
      "TCP · TLS",
      ["Node A|AAPL", ...nodes.slice(1)],
      "Live updates",
      ["Subscriber|Three series"],
    ],
  },
  {
    title: "Nodes make ticks durable.",
    copy: "Each owner writes Parquet to S3 and updates its own manifest. By default, publication happens after 30 seconds or 256 MB per table. The next rows fill a new block meanwhile. A producer can request it sooner with flush().",
    result: "Ticklake can now read the published rows from storage.",
    flow: [
      nodes,
      "Direct uploads",
      ["A.parquet|Manifest A", "B.parquet|Manifest B", "C.parquet|Manifest C"],
      "Durable in",
      ["S3 bucket|Files and manifests"],
    ],
  },
  {
    title: "The scheduler promotes files.",
    copy: "By default, every ten minutes the scheduler gathers the published file references and adds them to one Iceberg snapshot per table. The Parquet files stay where the nodes put them.",
    result: "Other Iceberg readers can now see these rows.",
    flow: [
      ["Manifest A", "Manifest B", "Manifest C"],
      "File references",
      ["Node A|Scheduler"],
      "Metadata commit",
      ["Iceberg snapshot|market.trades"],
    ],
  },
  {
    title: "A surviving node takes over.",
    copy: "Suppose B stops responding. Writes for MSFT wait. Once the scheduler confirms the failure, it seals B’s manifest and reassigns its range to C in this example. The surviving producer resends any unpublished batches to C.",
    result: "The seal prevents the old process from publishing if it wakes up.",
    flow: [
      ["Node B|Offline"],
      "Range reassigned",
      ["Node C|MSFT + NVDA"],
      "Publishes recovered rows",
      ["S3 bucket|New files"],
    ],
  },
];
const bulk = [
  {
    title: "Split the input by day.",
    copy: "Your job runner assigns each source day to a different machine. Each gets a path to its own data and the destination table. Load the new volatility field into its own table, keyed by instrument and time.",
    result: "Three worker tasks. No live Ticklake nodes required.",
    flow: [
      ["Job runner|Three source paths"],
      "Task assignments",
      workers,
      "Read independently",
      ["Jan 05|New field", "Jan 06|New field", "Jan 07|New field"],
    ],
  },
  {
    title: "Write straight to the bucket.",
    copy: "Each worker calls lake.stage() on its input. It partitions, sorts and encodes rows locally, then uploads its own Parquet files to S3. Each day can produce multiple files.",
    result: "The files exist in S3. The table still shows the previous snapshot.",
    flow: [workers, "Parallel uploads", files, "Staged in", ["S3 bucket|Unpublished files"]],
  },
  {
    title: "Collect the file descriptions.",
    copy: "Each worker returns the list from stage(). The job runner checks that all three days succeeded and sends the combined list to the publisher. A missing day should stop the job here.",
    result: "Only file descriptions travel back. The rows stay in S3.",
    flow: [
      workers,
      "Return metadata",
      ["Day 1|File list", "Day 2|File list", "Day 3|File list"],
      "Combine lists",
      ["Publisher|All three days"],
    ],
  },
  {
    title: "Publish one snapshot.",
    copy: "One call to lake.publish() registers the staged files in an Iceberg commit. A reader sees either the previous snapshot or the one containing all three days. No worker uploads its files again.",
    result: "The entire batch becomes visible in one table.",
    flow: [
      ["Publisher|lake.publish()"],
      "One metadata commit",
      ["Iceberg snapshot|Jan 05 – 07"],
      "References files in S3",
      files,
    ],
  },
];

const periods = ["Worker A|January", "Worker B|February", "Worker C|March"];
const factors = ["January|Exposures", "February|Exposures", "March|Exposures"];
const risk = [
  {
    title: "Align weights and factors.",
    copy: "For each date, align portfolio weights, index weights and instrument factor loadings on the same IDs. Use only inputs known at that date. Here each worker handles one month.",
    result: "Include earlier observations if the model needs a rolling lookback.",
    flow: [
      ["Pinned inputs|Weights + factors"],
      "Assign dates",
      periods,
      "Align instruments",
      ["January", "February", "March"],
    ],
  },
  {
    title: "Compute exposures by date.",
    copy: "For each factor, sum instrument weights times their loadings. Repeat for the benchmark index. Subtract index exposure from portfolio exposure to get active exposure.",
    result: "Your model computes the values. Each worker stages its own dates.",
    flow: [periods, "Weighted factor sums", factors, "Parallel uploads", ["S3 bucket|Unpublished files"]],
  },
  {
    title: "Check coverage.",
    copy: "Check that every expected trading date has both portfolio and index results for each factor. Resolve missing constituents explicitly. Gather file descriptions only after every period succeeds.",
    result: "Retry a failed month before publishing the run.",
    flow: [
      factors,
      "Return metadata",
      ["Jan|File list", "Feb|File list", "Mar|File list"],
      "Validate dates",
      ["Publisher|All periods"],
    ],
  },
  {
    title: "Publish an exposure history.",
    copy: "Commit the dated portfolio, index and active exposures together to a results table. Analysts can pin that snapshot and compare changes across rebalances.",
    result: "A single table commit covers all three months.",
    flow: [
      ["Publisher|lake.publish()"],
      "One commit",
      ["Iceberg snapshot|risk.exposures"],
      "References files",
      factors,
    ],
  },
];
function connections(from, to, label) {
  // Rows have equally sized columns. Join their centers in a normalized viewBox.
  const paths = Array.from({ length: Math.max(from, to) }, (_, i) => {
    const x = from === 1 ? 50 : ((i + 0.5) * 100) / from;
    const y = to === 1 ? 50 : ((i + 0.5) * 100) / to;
    const d = `M${x} 0 C${x} 35 ${y} 25 ${y} 60`;
    return `<path vector-effect="non-scaling-stroke" d="${d}"/><path class="packet" pathLength="100" d="${d}"/>`;
  });
  return `<div class="wires"><svg viewBox="0 0 100 60" preserveAspectRatio="none">${paths.join("")}</svg><span>↓ ${label}</span></div>`;
}
let screens = document.body.dataset.guide === "cluster" ? cluster : bulk;
const buttons = document.querySelectorAll(".steps button");

const workloads = document.querySelectorAll(".workloads button");
workloads.forEach(
  (b, i) =>
    (b.onclick = () => {
      location.hash = i ? "risk" : "field";
    }),
);
function show(index) {
  const { title, copy, result, flow } = screens[index];
  buttons.forEach((button, i) => button.setAttribute("aria-pressed", i === index));
  document.querySelector("#step-title").textContent = title;
  document.querySelector("#step-copy").textContent = copy;
  document.querySelector("#outcome").textContent = result;
  document.querySelector("#map").innerHTML = flow
    .map((row, i) => {
      if (typeof row === "string") return connections(flow[i - 1].length, flow[i + 1].length, row);
      const boxes = row.map((item) => {
        const [name, info] = item.split("|");
        return `<div>${name}${info ? "<span>" + info + "</span>" : ""}</div>`;
      });
      return '<div class="lane">' + boxes.join("") + "</div>";
    })
    .join("");
}
buttons.forEach((button, i) => (button.onclick = () => show(i)));
show(0);
if (workloads.length) {
  function route() {
    screens = location.hash === "#risk" ? risk : bulk;
    workloads.forEach((b, i) => b.setAttribute("aria-pressed", i === (screens === risk ? 1 : 0)));
    show(0);
  }
  window.addEventListener("hashchange", route);
  route();
}
