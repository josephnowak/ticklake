// A module worker built from a Blob also works when visitors open index.html directly.
async function pythonWorker() {
  let runtime;
  self.onmessage = async ({ data }) => {
    let output = "";
    const append = (line) => {
      if (output.length < 8192) output += line.slice(0, 8192) + "\n";
    };
    try {
      if (!runtime) {
        const { loadPyodide } = await import("https://cdn.jsdelivr.net/pyodide/v314.0.8/full/pyodide.mjs");
        runtime = await loadPyodide({ stdout: append, stderr: append });
      } else {
        runtime.setStdout({ batched: append });
        runtime.setStderr({ batched: append });
      }
      self.postMessage({ ready: true });
      const globals = runtime.toPy({ prices: data.prices, symbol: data.symbol });
      try {
        const result = await runtime.runPythonAsync(data.code, { globals });
        result?.destroy?.();
      } finally {
        globals.destroy();
      }
      self.postMessage({ output: output.trimEnd() || "Done. Use print() to display a result." });
    } catch (error) {
      self.postMessage({ error: String(error).slice(-2000) });
    }
  };
}

function pythonLab() {
  const panel = find("#python-lab");
  const editor = find("#python-code");
  const result = find("#python-result");
  const run = find("#run-python");
  const initial = `# prices contains the 11 sample ticks
print(symbol, prices)
change = prices[-1] / prices[0] - 1
print(f"Return {change:+.2%}")`;
  let worker, timer, sample;
  function finish(message) {
    clearTimeout(timer);
    timer = null;
    run.textContent = "Run Python";
    result.textContent = message;
  }
  function stop(message) {
    worker?.terminate();
    worker = null;
    finish(message);
  }
  run.onclick = () => {
    if (timer) return stop("Stopped.");
    try {
      if (!worker) {
        const blob = new Blob(["(", pythonWorker.toString(), ")()"], { type: "text/javascript" });
        const url = URL.createObjectURL(blob);
        try {
          worker = new Worker(url, { type: "module" });
        } finally {
          URL.revokeObjectURL(url);
        }
        worker.onerror = () => stop("Could not start Python. Check your connection and try again.");
        worker.onmessage = ({ data }) => {
          if (data.ready) {
            clearTimeout(timer);
            timer = setTimeout(() => stop("Stopped after 10 seconds."), 10000);
            result.textContent = "Running…";
          } else if (data.error) stop(data.error);
          else finish(data.output);
        };
        result.textContent = "Loading Python…";
      } else {
        result.textContent = "Running…";
      }
      timer = setTimeout(() => stop("Python took too long to load. Please retry."), 60000);
      run.textContent = "Stop";
      worker.postMessage({ ...sample, code: editor.value });
    } catch (error) {
      stop("Could not start Python. " + error.message);
    }
  };
  editor.value = initial;
  find("#reset-python").onclick = () => {
    editor.value = initial;
    stop("Ready.");
  };
  panel.ontoggle = () => { if (!panel.open) stop("Ready."); };
  return (language, symbol, prices) => {
    panel.hidden = language !== "python";
    if (panel.hidden || sample?.symbol !== symbol) stop("Ready. Only run code you trust.");
    sample = { symbol, prices };
    find("#python-symbol").textContent = symbol;
  };
}
