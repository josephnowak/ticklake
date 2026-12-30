// Browser-only previews. Copy includes the setup hidden from the abbreviated examples.
(() => {
  const prices = {
    AAPL: [182.1, 182.3, 182.22, 182.61, 182.9, 182.72, 182.94, 183.12, 183.03, 183.51, 183.4],
    MSFT: [414.51, 414.03, 414.31, 413.72, 413.53, 413.87, 413.71, 413.88, 413.43, 413.52, 413.29],
    NVDA: [119.13, 118.98, 119.37, 119.22, 119.41, 119.88, 119.61, 119.52, 119.91, 120.24, 120.12],
  };
  const select = find("#instrument");
  const copy = find("#copy-program");
  const code = find("#example");
  const toggle = find("#toggle-program");
  const installer = find("#install-command");
  let full = false;
  const languages = document.querySelectorAll(".languages button");
  const tabs = document.querySelectorAll("[data-example]");
  const guides = { write: 5, query: 7, subscribe: 8, mirror: 8, replay: 8, backtest: 9 };
  let language = "python", mode = "write", program, reset;
  try {
    if (localStorage.getItem("ticklake-language") === "rust") language = "rust";
  } catch {}

  function preview(symbol, values) {
    const change = values.at(-1) / values[0] - 1;
    const mean = values.reduce((sum, p) => sum + p, 0) / values.length;
    const [result, label, description] = {
      write: [values.length, "rows published", "One commit makes the whole batch visible."],
      query: [mean.toFixed(2), "mean price", "Filter by symbol and average the matching prices."],
      sql: [Math.max(...values).toFixed(2), "highest price", "DataFusion finds the highest trade price for " + symbol + "."],
      subscribe: [values.length, "new ticks", "Consume every new batch as it arrives."],
      mirror: [values.at(-1).toFixed(2), "latest price", "Keep the last three ticks in local memory."],
      replay: ["2×", "replay speed", "Read stored ticks in time order at twice the original speed."],
      backtest: [(100 * change).toFixed(2) + "%", "buy and hold", "Buy the first tick and sell the last."],
    }[mode];
    find("#sample-result").innerHTML = `<strong>${result}</strong> ${label}<p>${description}</p>`;
    const view = find("#sample-view");
    const time = i => "09:30:" + String(i).padStart(2, "0");
    if (["query", "sql", "backtest"].includes(mode)) {
      const low = Math.min(...values);
      const range = Math.max(...values) - low;
      const y = value => 84 - 76 * (value - low) / range;
      const points = values.map((value, i) => [5 + i * 350 / (values.length - 1), y(value)]);
      view.innerHTML = `<svg id="spark" viewBox="0 0 360 92" preserveAspectRatio="none" aria-hidden="true">
        ${mode === "query" ? `<path class="mean" d="M0 ${y(mean)}H360"/>` : ""}
        <polyline pathLength="1" points="${points.join(" ")}"/>
        ${points.map(([x, h], i) => `<circle cx="${x}" cy="${h}" r="3"><title>${values[i].toFixed(2)}</title></circle>`).join("")}
      </svg><div class="scale"><span>${time(0)} · ${values[0].toFixed(2)}</span>
        <span>${time(10)} · ${values.at(-1).toFixed(2)}</span></div>`;
      return;
    }
    const rows = values.map((price, i) => `<div class="sample-row"><span>${time(i)}</span>
      <span>${symbol}</span><b>${price.toFixed(2)}</b></div>`);
    view.innerHTML = `<small>${mode === "mirror" ? "Local window" : mode === "replay" ? "Stored ticks" : "Incoming batch"}</small>
      <div class="tape"><div class="${mode}">${(mode === "mirror" ? rows.slice(-3) : rows).join("")}</div></div>`;
  }

  function render() {
    const symbol = select.value;
    const values = prices[symbol];
    const python = language === "python";
    const example = (python ? pythonExample : rustExample)(mode, symbol, values);
    program = example.program;
    languages.forEach(b => b.setAttribute("aria-pressed", b.dataset.lang === language));
    tabs.forEach(b => b.setAttribute("aria-pressed", b.dataset.example === mode));
    find("#language-intro").textContent = python
      ? "Write Polars DataFrames, run lazy queries and backtest with NumPy. Every example runs in memory, with no server or account."
      : "Write Arrow batches and query them with Ticklake’s async Rust API. Every example runs in memory, with no server or account.";
    find("#filename").textContent = python ? "Python / trades.py" : "Rust / main.rs";
    find(".requirements").textContent = example.install;
    installer.dataset.command = python ? example.install : "cargo add ticklake" + (mode === "sql" ? " ticklake-sql" : "");
    installer.querySelector("b").textContent = installer.dataset.command;
    toggle.setAttribute("aria-pressed", full);
    clearTimeout(reset);
    copy.firstChild.textContent = "Copy program ";
    // Tokenize only our own short snippets. Keep the executable program as plain text.
    code.replaceChildren();
    for (const token of (full ? example.program : example.snippet).split(/(#[^\n]*|"[^"]*"|\b(?:with|as|if|is|not|None|print|False)\b)/)) {
      if (!token) continue;
      const style = token.startsWith("#") ? "i" : token.startsWith('"') ? "b" : /^\w+$/.test(token) ? "em" : null;
      if (style) {
        const part = document.createElement(style);
        part.textContent = token;
        code.append(part);
      } else {
        code.append(token);
      }
    }
    code.parentElement.scrollTop = code.parentElement.scrollLeft = 0;
    const guide = find("#example-guide");
    guide.href = mode === "sql" ? "docs.html#sql" : "docs.html#guide-" + guides[mode];
    guide.textContent = mode === "sql" ? "Open SQL guide →" : python ? "Open Python guide →" : "Open Rust guide →";
    preview(symbol, values);
  }
  languages.forEach(button => {
    button.onclick = () => {
      language = button.dataset.lang;
      try { localStorage.setItem("ticklake-language", language); } catch {}
      render();
    };
  });
  tabs.forEach(button => {
    button.onclick = () => {
      mode = button.dataset.example;
      render();
    };
  });
  toggle.onclick = () => { full = !full; render(); };
  select.onchange = render;
  copy.onclick = async () => {
    try {
      await navigator.clipboard.writeText(program);
      copy.firstChild.textContent = "Copied ";
    } catch {
      code.textContent = program;
      const selection = window.getSelection();
      selection.selectAllChildren(code);
      copy.firstChild.textContent = "Press Ctrl/Cmd+C ";
    }
    clearTimeout(reset);
    reset = setTimeout(() => { copy.firstChild.textContent = "Copy program "; }, 2000);
  };
  render();
})();
