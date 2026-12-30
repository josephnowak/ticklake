const find = (selector) => document.querySelector(selector);

for (const button of document.querySelectorAll(".install")) {
  let timeout;
  button.onclick = async () => {
    try {
      await navigator.clipboard.writeText("pip install ticklake");
      button.dataset.message = "Copied!";
    } catch {
      const selection = window.getSelection();
      const range = document.createRange();
      range.selectNodeContents(button.querySelector("span").nextSibling);
      selection.removeAllRanges();
      selection.addRange(range);
      button.dataset.message = "Press Ctrl/Cmd+C";
    }
    clearTimeout(timeout);
    timeout = setTimeout(() => delete button.dataset.message, 2000);
  };
}

function switcher(section, display) {
  const buttons = document.querySelectorAll(section + " .switch button");
  buttons.forEach((button, index) => {
    button.onclick = () => {
      buttons.forEach((b) => b.setAttribute("aria-pressed", b === button));
      display(index);
    };
  });
  display(0);
}

// Branch from the common source to the center of each equal-width column.
function flow(source, columns, target, connected = true) {
  function links(reverse) {
    const paths = columns.map((_, i) => {
      const x = ((i + 0.5) * 100) / columns.length;
      return '<path vector-effect="non-scaling-stroke" d="M50 0 C50 19 ' + x + " 11 " + x + ' 30"/>';
    });
    return (
      '<svg aria-hidden="true" class="branches ' +
      (reverse ? "reverse" : "") +
      '" viewBox="0 0 100 30" preserveAspectRatio="none">' +
      paths.join("") +
      "</svg>"
    );
  }
  return (
    '<div class="box">' +
    source +
    "</div>" +
    links(false) +
    '<div class="nodes">' +
    columns.join("") +
    "</div>" +
    (connected ? links(true) : '<div class="pending"></div>') +
    '<div class="box">' +
    target +
    "</div>"
  );
}

const lessons = [
  {
    title: "Share a live feed",
    description:
      "One node doubles as the scheduler. It assigns ranges of series to nodes and records ownership in S3. Add a node to see one possible placement after rebalancing.",
    page: "cluster.html",
    link: "Explore cluster architecture",
    initial: 2,
    buttons: ["Remove node", "Add node"],
    draw(count) {
      const symbols = ["AAPL", "MSFT", "NVDA", "TSLA", "META", "AMZN"];
      const nodes = Array.from({ length: count }, (_, i) => {
        const keys = symbols.slice((i * 6) / count, ((i + 1) * 6) / count);
        return "<div>Node 0" + (i + 1) + "<span>" + keys.join(" · ") + "</span></div>";
      });
      return {
        html: flow("Producer · 6 series", nodes, "S3 · Iceberg tables"),
        status:
          "Node 01 schedules · " + count + " active node" + (count === 1 ? "" : "s") + " · 1 shared bucket",
        disabled: [count === 1, count === 3],
      };
    },
  },
  {
    title: "Publish a new field in one commit",
    description:
      "Start with 10,000 volatility observations in a separate table. Four workers each call stage() to write 500 more to the store. Only publish() makes the full batch visible to readers of this table. No live nodes are needed.",
    page: "bulk.html",
    link: "Explore parallel ingestion",
    initial: 0,
    reset: true,
    buttons: ["Reset", "Stage files"],
    draw(step) {
      const file = step ? "500 rows" : "Ready";
      return {
        html: flow(
          "4 workers",
          [1, 2, 3, 4].map((n) => "<div>File " + n + "<span>" + file + "</span></div>"),
          "market.volatility · " + (step === 2 ? "12,000" : "10,000") + " visible rows",
          step === 2,
        ),
        status: [
          "Waiting for files",
          "2,000 staged · 0 new rows visible",
          "1 commit · 2,000 new rows visible",
        ][step],
        labels: ["Reset", step === 0 ? "Stage files" : "Publish"],
        disabled: [step === 0, step === 2],
      };
    },
  },
  {
    title: "Roll through a price matrix",
    description:
      "Use iter_matrix() to read prices in batches with a stable column order. Overlap carries the last observations forward while Ticklake prefetches the next batch. Slide a three-day window to see the returns available at each step.",
    page: "backtesting.html",
    link: "Explore parallel backtesting",
    initial: 0,
    buttons: ["Previous", "Next window"],
    draw(start) {
      const prices = {
        AAPL: [180, 182, 179, 184, 186, 185],
        MSFT: [410, 408, 414, 412, 410, 418],
        NVDA: [119, 122, 125, 124, 122, 126],
      };
      const rows = { Day: [1, 2, 3, 4, 5, 6], ...prices };
      const cells = Object.entries(rows).map(
        ([key, values]) =>
          "<span>" +
          key +
          "</span>" +
          values
            .map(
              (value, i) =>
                '<span class="' +
                (i >= start && i < start + 3 ? "selected" : "") +
                '">' +
                value +
                "</span>",
            )
            .join(""),
      );
      const returns = Object.entries(prices).map(([symbol, values]) => {
        const change = 100 * (values[start + 2] / values[start] - 1);
        return symbol + " " + (change >= 0 ? "+" : "") + change.toFixed(2) + "%";
      });
      return {
        html:
          "Close · Days " +
          (start + 1) +
          "–" +
          (start + 3) +
          '<div class="series">' +
          cells.join("") +
          "</div>",
        status: returns.join(" · "),
        disabled: [start === 0, start === 3],
      };
    },
  },
];

switcher("#explore", (index) => {
  const lesson = lessons[index];
  let state = lesson.initial;
  find("#lesson").textContent = lesson.title;
  find("#description").textContent = lesson.description;
  find("#guide").href = lesson.page;
  find("#guide").textContent = lesson.link + (lesson.page.startsWith("https:") ? " ↗" : " →");
  const actions = lesson.buttons.map((_, i) => {
    const button = document.createElement("button");
    button.onclick = () => {
      state = i ? state + 1 : Math.max(0, state - 1);
      if (lesson.reset && !i) state = lesson.initial;
      render();
    };
    return button;
  });
  find("#actions").replaceChildren(...actions);
  function render() {
    const { html, status, labels, disabled } = lesson.draw(state);
    find("#model").innerHTML = html;
    find("#status").textContent = status;
    actions.forEach((button, i) => {
      button.disabled = disabled[i];
      button.textContent = (labels || lesson.buttons)[i];
    });
  }
  render();
});

const reports = [
  {
    title: "1.6 billion ticks in one commit",
    unit: "M rows/s",
    bars: [
      ["1 worker", 11.1],
      ["2 workers", 21.5],
      ["4 workers", 37.2],
      ["8 workers", 72.6],
      ["16 workers", 133.1],
    ],
    notes:
      "Each worker generated 100M synthetic ticks across 16 tasks on an AWS EC2 m8i.xlarge instance. The timer covered generation, staging to same-zone S3 Express and publication. One run per configuration. A count verified the total after each run.",
    source: "parallel-ingestion",
  },
  {
    title: "300 million ticks",
    unit: "M rows/s",
    bars: [
      ["Ordered by time", 12.8],
      ["Unordered", 9.2],
    ],
    notes:
      "One run each on an 8 vCPU m6idn.2xlarge with an 8 GB memory budget. One commit to S3 Express across 5,000 keys and 30 days. Timing includes data generation.",
    source: "rust-questdb-6",
  },
  {
    title: "Four producers",
    unit: "M rows/s",
    bars: [
      ["Readable · 4 s burst", 25],
      ["Readable · 30 s", 8.1],
      ["On S3 · 30 s", 5.9],
    ],
    notes:
      "Two m6idn.2xlarge machines, 8 vCPU each. Batches of 50,000, no TLS or disk log. The burst is the median on three fresh starts. File writes limit sustained throughput.",
    source: "rust-questdb-2",
  },
  {
    title: "Producer to subscriber",
    unit: "ms",
    bars: [
      ["One receiver · p50", 2.2],
      ["Ten receivers · p50", 2.9],
    ],
    notes:
      "One producer sending 1M rows/s every 10 ms between two 8 vCPU m6idn.2xlarge machines without TLS. Lower is better. The report also records network delays at p99.",
    source: "rust-questdb-2",
  },
  {
    title: "34,000 securities in one read",
    unit: "s",
    bars: [
      ["Full history (1 GB)", 0.64],
      ["One year, all securities", 0.14],
      ["One day, all securities", 0.13],
      ["One security, all days", 0.05],
    ],
    notes:
      "One read_matrix call returned the full 3,780-weekday history of synthetic weights from S3 Express. Each time is the median of five reads on an eight-vCPU m6i.2xlarge, including opening the table.",
    source: "rust-indexes",
  },
];
switcher("#benchmarks", (index) => {
  const report = reports[index];
  const max = Math.max(...report.bars.map(([, value]) => value));
  const bars = report.bars
    .map(
      ([name, value]) =>
        '<div class="measure">' +
        name +
        "<b>" +
        value +
        " " +
        report.unit +
        "</b></div>" +
        '<div class="track"><div style="width:' +
        (100 * value) / max +
        '%"></div></div>',
    )
    .join("");
  const guidance = report.unit === "M rows/s"
    ? "Millions of rows per second · Higher is better"
    : report.unit === "ms"
      ? "Median latency in milliseconds · Lower is better"
      : "Elapsed time in seconds · Lower is better";
  find("#report").innerHTML =
    '<div><div class="units">' + guidance + "</div>" +
    bars +
    "</div><div><h3>" +
    report.title +
    "</h3><p>" +
    report.notes +
    '</p><a class="link" href="' +
    "benchmarks.html#" +
    report.source +
    '">See methods and results →</a></div>';
});
