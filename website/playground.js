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
  let program, reset;

  function render(index) {
    const symbol = select.value;
    const values = prices[symbol];
    const change = values.at(-1) / values[0] - 1;
    const setup = `from datetime import datetime, timedelta

import pyarrow as pa
import ticklake

lake = ticklake.connect("memory://sample")
table = "market.trades"
prices = [${values.join(", ")}]
start = datetime(2026, 1, 5, 9, 30)
ticks = pa.table({
    "symbol": ["${symbol}"] * len(prices),
    "time": [start + timedelta(seconds=i) for i in range(len(prices))],
    "price": prices,
})
lake.create_table(table, ticks.schema, key="symbol", time="time")
`;
    const examples = [
      {
        guide: "guide-5",
        label: "rows published",
        result: values.length,
        code: `# Write all ticks in one commit
lake.write(table, ticks)

rows = lake.read(table)
print(rows.num_rows)`,
      },
      {
        guide: "guide-7",
        label: "last price",
        result: values.at(-1).toFixed(2),
        code: `lake.write(table, ticks)
rows = lake.read(
    table, where={"symbol": "${symbol}"}
)
ordered = rows.sort_by("time")
print(ordered["price"][-1].as_py())`,
      },
      {
        guide: "guide-8",
        label: "rows in the live batch",
        result: values.length,
        code: `node = lake.serve("demo", log=False)
with lake.subscribe(table) as live:
    live.next(0.1)
    with lake.producer(table, "feed") as feed:
        feed.write(ticks)
        batch = live.next(timeout=10)
        if batch is not None:
            print(batch.num_rows)`,
      },
      {
        guide: "quickstart",
        label: "buy and hold return",
        result: (change > 0 ? "+" : "") + (100 * change).toFixed(2) + "%",
        code: `lake.write(table, ticks)
rows = lake.read(table).sort_by("time")
p = rows["price"].to_numpy()

# Buy the first tick, sell the last
print(f"{p[-1] / p[0] - 1:+.2%}")`,
      },
    ];
    const example = examples[index];
    program = setup + "\n" + example.code + "\n";
    // Tokenize only our own short snippets. Keep the executable program as plain text.
    code.replaceChildren();
    for (const token of example.code.split(/(#[^\n]*|"[^"]*"|\b(?:with|as|if|is|not|None|print|False)\b)/)) {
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
    find("#example-guide").href = "docs.html#" + example.guide;
    find("#sample-result").innerHTML = `<strong>${example.result}</strong> ${example.label}
      <small>${symbol} · ${values.length} sample prices</small>`;
    const low = Math.min(...values);
    const range = Math.max(...values) - low;
    const points = values.map((value, i) => [5 + i * 350 / (values.length - 1), 84 - 76 * (value - low) / range]);
    find("#spark").innerHTML = `<polyline pathLength="1" points="${points.join(" ")}"/>` +
      points.map(([x, y], i) => `<circle cx="${x}" cy="${y}" r="3"><title>${values[i].toFixed(2)}</title></circle>`).join("");
    select.onchange = () => render(index);
  }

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
  switcher("#playground", render);
})();
