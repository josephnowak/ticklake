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
      const d = `M50 0 C50 19 ${x} 11 ${x} 30`;
      return `<path vector-effect="non-scaling-stroke" d="${d}"/>
        <path class="packet" pathLength="100" d="${d}"/>`;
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
        const tags = keys.map((key) => `<b data-key="${key}">${key}</b>`).join("");
        return `<div>Node 0${i + 1}<span>${tags}</span></div>`;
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
      "Use scan_matrix() to read prices in batches with a stable column order. Overlap carries the last observations forward while Ticklake prefetches the next batch. Slide a three-day window to see the returns available at each step.",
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
          `<div class="series"><i class="window" style="grid-column:${start + 2} / span 3"></i>` +
          cells.join("") +
          "</div>",
        status: returns.join(" · "),
        disabled: [start === 0, start === 3],
      };
    },
  },
];

const reducedMotion = matchMedia("(prefers-reduced-motion: reduce)");
const stacked = matchMedia("(min-width: 881px) and (min-height: 640px)");

// Keep the same symbols visually attached to their old positions while ownership changes.
function layout(model) {
  const elements = model.querySelectorAll("[data-key], .window");
  return new Map(Array.from(elements, (el) => [el.dataset.key, el.getBoundingClientRect()]));
}

function walkthrough() {
  const model = find("#model");
  const chapters = find(".chapters");
  const states = lessons.map((lesson) => lesson.initial);
  const names = ["Live cluster", "Bulk ingestion", "Backtesting"];
  let active;
  const buttons = lessons.map((lesson, i) => {
    const chapter = document.createElement("div");
    chapter.className = "chapter";
    chapter.innerHTML = `<button aria-pressed="false">${names[i]}</button>
      <div><h3>${lesson.title}</h3><p>${lesson.description}</p>
      <a class="link" href="${lesson.page}">${lesson.link} →</a></div>`;
    chapters.append(chapter);
    const button = chapter.querySelector("button");
    button.onclick = () => select(i);
    return button;
  });
  const actions = [-1, 1].map((delta) => {
    const button = document.createElement("button");
    button.onclick = () => {
      if (delta < 0 && lessons[active].reset) states[active] = 0;
      else states[active] += delta;
      render(true);
    };
    find("#actions").append(button);
    return button;
  });
  function select(index) {
    if (active === index) return;
    active = index;
    buttons.forEach((b, i) => b.setAttribute("aria-pressed", i === index));
    find("#lesson").textContent = names[index] + " / Interactive example";
    render(false);
  }
  function render(moving) {
    const lesson = lessons[active];
    const { html, status, labels, disabled } = lesson.draw(states[active]);
    const old = moving && !reducedMotion.matches ? layout(model) : null;
    model.innerHTML = html;
    model.dataset.mode = ["live", "bulk", "matrix"][active];
    model.dataset.step = states[active];
    find("#status").textContent = status;
    actions.forEach((button, i) => {
      button.disabled = disabled[i];
      button.textContent = (labels || lesson.buttons)[i];
    });
    if (old) {
      for (const el of model.querySelectorAll("[data-key], .window")) {
        const from = old.get(el.dataset.key);
        const to = el.getBoundingClientRect();
        if (!from) continue;
        const transform = `translate(${from.left - to.left}px, ${from.top - to.top}px)`;
        el.animate([{ transform }, { transform: "none" }], {
          duration: 580, easing: "cubic-bezier(.22,.7,.25,1)",
        });
      }
    }
  }
  select(0);

  // Only a chapter crossing the reading line changes the example. Manual choices stick in between.
  let previous;
  function follow() {
    if (!stacked.matches || reducedMotion.matches || find("#actions :focus-visible")) return;
    const index = Math.max(0, buttons.findLastIndex((b) => b.getBoundingClientRect().top < innerHeight * 0.53));
    if (index !== previous) select(index);
    previous = index;
  }
  window.addEventListener("scroll", follow, { passive: true });
  follow();
}
walkthrough();

const reports = [
  {
    title: "Parallel ingestion",
    unit: "M rows/s",
    bars: [
      ["1 worker", 11.1],
      ["2 workers", 21.5],
      ["4 workers", 37.2],
      ["8 workers", 72.6],
      ["16 workers", 133.1],
    ],
    notes:
      "On 27 Dec 2026, each AWS m8i.xlarge worker generated 100M synthetic ticks across 16 tasks. The timer covered generation, staging to same-zone S3 Express and publication. One run per configuration. A count verified the total after each run.",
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
      "One scan_matrix call returned the full 3,780-weekday history of synthetic weights from S3 Express. Each time is the median of five reads on an eight-vCPU m6i.2xlarge, including opening the table.",
    source: "rust-indexes",
  },
];
switcher("#benchmarks", (index) => {
  const report = reports[index];
  const max = Math.max(...report.bars.map(([, value]) => value));
  const guidance = report.unit === "M rows/s"
    ? "Millions of rows per second · Higher is better"
    : report.unit === "ms"
      ? "Median latency in milliseconds · Lower is better"
      : "Elapsed time in seconds · Lower is better";
  const hint = index === 0 ? "<small>Choose a worker count</small>" : "";
  const bars = report.bars.map(([name, value]) => {
    const tag = index === 0 ? "button" : "div";
    return `<${tag} class="reading-bar">
      <span class="measure">${name}<b>${value} ${report.unit}</b></span>
      <span class="track"><span style="width:${100 * value / max}%"></span></span>
    </${tag}>`;
  });
  const panel = find("#report");
  panel.innerHTML = `<div><div class="units">${guidance}</div>${hint}${bars.join("")}</div>
    <div><h3>${report.title}</h3><div id="workers"></div><p>${report.notes}</p>
    <a class="link" href="benchmarks.html#${report.source}">See methods and results →</a></div>`;
  if (index !== 0) return;
  const options = panel.querySelectorAll("button");
  const workers = find("#workers");
  workers.innerHTML = '<div class="fleet" aria-hidden="true">' + "<i></i>".repeat(16) +
    '</div><div id="run"></div>';
  function choose(i) {
    const [label, rate] = report.bars[i];
    const count = parseInt(label, 10);
    options.forEach((option, j) => option.setAttribute("aria-pressed", i === j));
    workers.querySelectorAll("i").forEach((worker, j) => worker.classList.toggle("on", j < count));
    find("#run").textContent = `${label} · ${rate} M rows/s`;
    panel.querySelector("h3").textContent =
      (count === 16 ? "1.6 billion" : count * 100 + " million") + " ticks in one commit";
  }
  options.forEach((option, i) => {
    const [label, rate] = report.bars[i];
    option.title = `${label} · ${parseInt(label, 10) * 100}M ticks · ${rate} M rows/s`;
    option.onclick = () => choose(i);
  });
  choose(options.length - 1);
});

// Leave the final measurements in the document for assistive technology and without JS.
const entrances = new IntersectionObserver((entries) => {
  for (const entry of entries) {
    if (!entry.isIntersecting) continue;
    const element = entry.target;
    entrances.unobserve(element);
    element.classList.add("entered");
    if (reducedMotion.matches) continue;
    for (const value of element.querySelectorAll(".stats strong")) {
      const label = value.textContent;
      value.style.minWidth = value.getBoundingClientRect().width + "px";
      const number = parseFloat(label);
      const decimals = (String(number).split(".")[1] || "").length;
      const unit = label.slice(String(number).length);
      const start = performance.now();
      value.parentElement.setAttribute("aria-label", value.parentElement.textContent.trim());
      function count(now) {
        const t = Math.min(1, Math.max(0, (now - start) / 850));
        value.textContent = (number * (1 - (1 - t) ** 3)).toFixed(decimals) + unit;
        if (t < 1) requestAnimationFrame(count);
        else value.style.removeProperty("min-width");
      }
      requestAnimationFrame(count);
    }
  }
});
document.querySelectorAll(".stats, .terminal, .columns, .diagram, #report, #fault-demo, .snippet")
  .forEach((el) => entrances.observe(el));
