(() => {
  const { pages, api } = documentation;
  const $ = (q) => document.querySelector(q);
  const reader = $("#reader"),
    search = $("#find"),
    chapters = $("#chapters"),
    browse = $("#browse");
  const esc = (s) => s.replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;");
  let language = "python",
    page,
    symbol = "AAPL",
    metric = "MAX";
  try {
    if (localStorage.getItem("ticklake-language") === "rust") language = "rust";
  } catch {}
  const link = (key, label) => `<a href="#${key}">${esc(label)}</a>`;
  const plain = (s) => new DOMParser().parseFromString(s, "text/html").body.textContent;
  for (const p of pages) p.search = (p.title + " " + plain(p.python + (p.rust || ""))).toLowerCase();
  function menu() {
    const q = search.value.toLowerCase().trim();
    let group = "",
      content = "";
    const matches = (s) => q.split(/\s+/).every((word) => s.includes(word));
    for (const p of pages) {
      if (q && !matches(p.search)) continue;
      if (group !== p.group) {
        group = p.group;
        content += `<div class="label">${group}</div>`;
      }
      content += link(p.key, p.title);
    }
    if (q)
      for (const lang of [language, language === "python" ? "rust" : "python"]) {
        const hits = api[lang].filter((a) => matches(a[0].toLowerCase()));
        if (hits.length)
          content +=
            `<div class="label">${lang} API</div>` +
            hits.map(([name]) => link("api/" + lang + "/" + name, name)).join("");
      }
    chapters.innerHTML = content || "<p>No results. Try a method name or a shorter phrase.</p>";
    const active = chapters.querySelector('[href="#' + page.key + '"]');
    if (active) active.setAttribute("aria-current", "page");
  }
  function expand(on) {
    browse.setAttribute("aria-expanded", on);
    chapters.classList.toggle("expanded", on);
  }
  browse.onclick = () => expand(!chapters.classList.contains("expanded"));
  search.oninput = () => {
    menu();
    expand(true);
    chapters.scrollTop = 0;
  };
  search.onfocus = () => expand(true);
  chapters.onclick = (e) => {
    if (e.target.closest("a")) {
      search.value = "";
      expand(false);
      menu();
    }
  };
  document.addEventListener("keydown", (e) => {
    if (e.key === "/" && !e.ctrlKey && !e.metaKey && !e.target.matches("input,textarea,select")) {
      e.preventDefault();
      search.focus();
    }
    if (e.key === "Escape") {
      search.value = "";
      search.blur();
      expand(false);
      menu();
    }
  });
  function codeBlocks(root) {
    for (const pre of root.querySelectorAll("pre[data-lang]")) {
      const frame = document.createElement("div");
      frame.className = "sample";
      pre.before(frame);
      frame.innerHTML = `<div>${pre.dataset.lang}<button>Copy</button></div>`;
      frame.append(pre);
      const button = frame.querySelector("button");
      button.onclick = async () => {
        try {
          await navigator.clipboard.writeText(pre.textContent);
          button.textContent = "Copied";
        } catch {
          const selection = getSelection();
          selection.selectAllChildren(pre);
          button.textContent = "Selected";
        }
        setTimeout(() => (button.textContent = "Copy"), 1800);
      };
    }
  }
  function playground() {
    const trades = [
      ["AAPL", 190],
      ["MSFT", 410],
      ["AAPL", 193],
      ["MSFT", 407],
    ];
    reader.innerHTML = `<p>Build a time series lake with Python or Rust. Write historical data directly to storage, add nodes for live ticks, and query both through one API.</p>
 <div class="paths">${[
   ["quickstart", "First local lake", "Write and read without a server"],
   ["guide-3", "Run a node", "Connect producers and readers"],
   ["sql", "DataFusion SQL", "Query and stream Arrow batches"],
   ["api", "API explorer", "Find types, methods and defaults"],
 ]
   .map(([key, title, desc]) => `<a href="#${key}">${title} ↗<span>${desc}</span></a>`)
   .join("")}</div>
 <h2>Try a query</h2>
 <p>Choose a symbol and an aggregate. This browser preview calculates the result from four sample trades. Copy the generated program to run it with DataFusion.</p>
 <div class="lab"><label>Symbol <select id="ticker"><option>AAPL</option><option>MSFT</option></select></label>
 <label>Aggregate <select id="metric"><option>MAX</option><option>MIN</option><option>SUM</option></select></label><div id="answer" aria-live="polite"></div></div>
 <div id="program"></div><p>See ${link("guide-2", "installation")} and ${link("sql", "SQL dependencies")} before running the program.</p>
 <h2>Explore the system</h2><p>Follow a batch from ${link("guide-6", "producer")} to ${link("system-11", "Iceberg snapshot")}, review the ${link("system-12", "cluster diagram")} or serve results to another process with ${link("flight", "Arrow Flight SQL")}.</p>`;
    const ticker = $("#ticker"),
      agg = $("#metric");
    ticker.value = symbol;
    agg.value = metric;
    function update() {
      symbol = ticker.value;
      metric = agg.value;
      const values = trades.filter((r) => r[0] === symbol).map((r) => r[1]);
      const result =
        metric === "MAX"
          ? Math.max(...values)
          : metric === "MIN"
            ? Math.min(...values)
            : values.reduce((a, b) => a + b);
      $("#answer").textContent = `${metric}(${values.join(", ")}) = ${result}`;
      const stmt = `SELECT ${metric}(price) AS result
FROM (VALUES ${trades.map(([s, v]) => `('${s}', ${v})`).join(",\n             ")})
     AS trades(symbol, price)
WHERE symbol = '${symbol}'`;
      const program =
        language === "rust"
          ? `#[tokio::main]
async fn main() -> ticklake::Result<()> {
    let lake = ticklake::Lake::open("memory://demo").await?;
    let sql = ticklake_sql::Sql::new(lake);
    let (_, rows) = sql.query("${stmt}").await?;
    println!("{rows:?}");
    Ok(())
}`
          : `import ticklake

lake = ticklake.connect("memory://demo")
print(lake.sql("""${stmt}""").to_pylist())`;
      $("#program").innerHTML = `<pre data-lang="${language}"><code>${esc(program)}</code></pre>`;
      codeBlocks($("#program"));
    }
    ticker.onchange = agg.onchange = update;
    update();
  }
  function explorer(name) {
    reader.innerHTML = `<p>Search ${api[language].length} entries from the ${language === "rust" ? "Rust crate indexes" : "Python client and finance module"}. Expand a signature to inspect its types and usage notes.</p>
 <input type="search" id="filter" placeholder="Filter names or signatures" aria-label="Filter API">
 <div id="entries"></div>`;
    const input = $("#filter");
    function list() {
      const q = input.value.toLowerCase().trim();
      const rows = api[language].filter(([n, s]) => (n + " " + s).toLowerCase().includes(q));
      $("#entries").innerHTML =
        rows
          .map(
            ([n, s, d]) => `<details ${n === name ? "open" : ""}><summary>${esc(n)}</summary>
      <pre><code>${esc(s)}</code></pre>${d ? "<p>" + esc(d) + "</p>" : ""}${link("api/" + language + "/" + n, "Permalink")}</details>`,
          )
          .join("") || "<p>No matching calls.</p>";
    }
    input.oninput = list;
    list();
  }
  function relatedCalls() {
    const calls = {
      "guide-3": ["connect Lake.serve Node.stop", "Lake::open Lake::serve Running::stop"],
      "guide-4": ["Lake.create_table Lake.table Table Lake.describe month", "Lake::create_table Lake::table TableSpec"],
      "guide-5": ["Lake.write Lake.stage Lake.publish", "Table::write Table::stage Table::publish"],
      parallel: ["Lake.stage Lake.publish Lake.pin", "Table::stage Table::publish Client::pin"],
      "guide-6": [
        "Lake.producer Producer.write Producer.flush",
        "Table::producer Producer::write Producer::flush",
      ],
      "guide-7": ["Lake.scan Lake.read Lake.pin", "Table::scan TableScan::collect Client::pin"],
      "guide-8": ["Lake.subscribe Subscription", "TableScan::subscribe Subscription"],
      "guide-9": ["Lake.read_matrix Lake.iter_matrix Batch", "Table::read_matrix Table::iter_matrix MatrixRead"],
      "guide-10": ["Bars Bars.ohlcv col", "Bars TableScan::aggregate"],
      "guide-11": ["Book", "finance::OrderBook"],
      "guide-12": ["finance.asof_join finance.SessionCalendar", "finance::asof_join finance::Sessions"],
      sql: ["Lake.sql Lake.sql_reader", "sql::Sql::query sql::Sql::stream"],
      flight: ["Lake.serve_sql Server", "sql::serve_flight sql::FlightServer"],
      "guide-13": ["Lake.serve_gateway Lake.metrics", "gateway::Settings gateway::serve"],
    }[page.key];
    if (!calls) return "";
    const rust = language === "rust";
    const links = calls[Number(rust)]
      .split(" ")
      .map((short) => {
        const name =
          (rust ? "ticklake" + (short.match(/^(sql|gateway|finance)::/) ? "_" : "::") : "ticklake.") + short;
        return api[language].some((entry) => entry[0] === name)
          ? link("api/" + language + "/" + name, short)
          : "";
      })
      .join("");
    return links ? '<div class="label">Related API</div>' + links : "";
  }
  function render() {
    const [key, section, name] = location.hash.slice(1).split("/");
    page = pages.find((p) => p.key === key) || pages[0];
    if (key === "api" && ["rust", "python"].includes(section)) language = section;
    for (const b of document.querySelectorAll("#languages button")) {
      b.setAttribute("aria-pressed", language === b.dataset.lang);
      b.onclick = () => {
        language = b.dataset.lang;
        try {
          localStorage.setItem("ticklake-language", language);
        } catch {}
        if (key === "api" && section) location.hash = "api";
        else render();
      };
    }
    $("#languages").hidden = !(page.rust || ["start", "api"].includes(page.key));
    $("#category").textContent = " / " + page.group;
    $("main h1").textContent = page.title;
    document.title = page.title + " · Ticklake";
    if (page.key === "start") playground();
    else if (page.key === "api") explorer(name);
    else {
      const i = Number(page.key.split("-")[1]);
      const note =
        page.key.startsWith("guide-") && i >= 4 && i <= 13
          ? language === "rust"
            ? `Use the ${link("quickstart", "Rust starter")} for the imports, trades helper and async context. Each recipe assumes its own setup.`
            : `These examples build on the ${link("guide-3", "connection")} and ${link("guide-4", "table setup")} in the Python guide. Run the sections in order.`
          : "";
      reader.innerHTML =
        (note ? '<div class="notice">' + note + "</div>" : "") + (page[language] || page.python);
      codeBlocks(reader);
      for (const table of reader.querySelectorAll("table")) {
        const wrap = document.createElement("div");
        wrap.className = "scrolltable";
        table.before(wrap);
        wrap.append(table);
      }
      for (const img of reader.querySelectorAll("img")) {
        const a = document.createElement("a");
        a.href = img.src;
        a.target = "_blank";
        a.title = "Open full diagram";
        img.before(a);
        a.append(img);
      }
    }
    const headings = [...reader.querySelectorAll("h2,h3")];
    for (const h of headings)
      h.id = h.textContent
        .toLowerCase()
        .replace(/[^\p{L}\d ]/gu, "")
        .trim()
        .replace(/\s+/g, "-");
    $("#outline").innerHTML =
      (headings.length
        ? '<div class="label">On this page</div>' +
          headings.map((h) => link(page.key + "/" + h.id, h.textContent)).join("")
        : "") +
      relatedCalls() +
      '<div class="label">Resources</div>' +
      link("api", "API explorer") +
      link("system-22", "Troubleshooting") +
      '<a href="https://github.com/josephnowak/ticklake/tree/main/docs">Source guides ↗</a>';
    const i = pages.indexOf(page);
    $("#pager").innerHTML =
      (i ? link(pages[i - 1].key, "← " + pages[i - 1].title) : "<span></span>") +
      (pages[i + 1] ? link(pages[i + 1].key, pages[i + 1].title + " →") : "");
    menu();
    const target =
      key === "api" ? reader.querySelector("details[open]") : section && document.getElementById(section);
    if (target) target.scrollIntoView();
    else window.scrollTo(0, 0);
    const selected = chapters.querySelector("[aria-current]");
    if (selected && selected.offsetParent && !search.value)
      chapters.scrollTop = Math.max(0, selected.offsetTop - 240);
  }
  window.addEventListener("hashchange", render);
  render();
})();
