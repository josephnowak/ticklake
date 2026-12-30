// A six-row illustration. These are discrete states, not measured failover timings.
function clusterDemo(render, reduced) {
  const panel = find(".diagram");
  const choices = document.querySelectorAll("button[data-fault]");
  const pause = find("#pause");
  const next = find("#step");
  const speed = find("#speed");
  const names = ["A", "B", "C", "D"];
  const phases = {
    node: [
      ["Node B offline", "B stopped before publication. The producer keeps NVDA and TSLA while the other owners publish."],
      ["Seal B", "The scheduler seals B’s manifest in S3. Even if B wakes up, it can no longer publish."],
      ["Transfer ownership", "The scheduler assigns the affected series to surviving nodes. The producer checks what B published."],
      ["Resend two ticks", "The producer sends just the two unpublished ticks to their new owners."],
    ],
    scheduler: [
      ["Scheduler offline", "A owned AAPL and MSFT. Other nodes can keep publishing their own rows."],
      ["Elect a scheduler", "After the old lease expires, B takes the scheduler lease and seals A’s manifest."],
      ["Transfer ownership", "B assigns A’s series to surviving nodes. The producer checks A’s last published batch."],
      ["Resend two ticks", "The producer sends the two unpublished ticks to their new owners. A stays offline."],
    ],
    network: [
      ["Link interrupted", "Only the producer’s connection to B failed. The producer keeps NVDA and TSLA."],
      ["Buffer ticks", "B can still reach S3. It keeps ownership while the producer waits."],
      ["Reconnect", "The link returns. The producer checks B’s progress before retrying."],
      ["Retry missing batch", "B did not receive these two ticks. The producer sends them to B again."],
    ],
    storage: [
      ["Upload interrupted", "B received NVDA and TSLA but its upload failed. The producer keeps a copy."],
      ["Wait for publication", "B holds the two ticks in memory. Flush waits for confirmation from the store."],
      ["Storage available", "B can reach S3 again. Ownership stays the same."],
      ["Retry upload", "B retries the upload and publishes its manifest. The producer waits for confirmation."],
    ],
  };
  let fault, step, paused, rate = 1, timer, visible = false;
  function reset() {
    clearTimeout(timer);
    fault = null;
    step = 0;
    paused = false;
    find("#controls").hidden = true;
    panel.classList.remove("paused");
    choices.forEach(button => button.setAttribute("aria-pressed", false));
  }
  function schedule() {
    clearTimeout(timer);
    const running = fault && step < 4 && !paused && visible && !document.hidden;
    panel.classList.toggle("paused", Boolean(fault && !running && step < 4));
    pause.textContent = step === 4 ? "Replay" : paused ? "Play" : "Pause";
    next.disabled = step === 4;
    speed.textContent = rate + "×";
    panel.style.setProperty("--packet-time", (1.2 / rate) + "s");
    if (running) timer = setTimeout(() => {
      step++;
      update();
    }, 2900 / rate);
  }
  function update() {
    render();
    schedule();
  }
  choices.forEach(button => {
    button.onclick = () => {
      fault = button.dataset.fault;
      step = 0;
      paused = reduced.matches;
      choices.forEach(b => b.setAttribute("aria-pressed", b === button));
      find("#controls").hidden = false;
      update();
    };
  });
  pause.onclick = () => {
    if (step === 4) {
      step = 0;
      paused = reduced.matches;
      update();
    } else {
      paused = !paused;
      schedule();
    }
  };
  next.onclick = () => {
    paused = true;
    step++;
    update();
  };
  speed.onclick = () => {
    rate = rate === 1 ? 2 : 1;
    schedule();
  };
  find("#reset").onclick = () => { reset(); render(); };
  reduced.addEventListener("change", () => {
    if (reduced.matches && fault) {
      paused = true;
      schedule();
    }
  });
  new IntersectionObserver(([entry]) => {
    visible = entry.isIntersecting;
    schedule();
  }).observe(panel);
  document.addEventListener("visibilitychange", schedule);

  // The key labels move when ownership changes. On the next step show the data itself
  // coming from the surviving producer (or from B on an upload retry).
  function showRetries(model) {
    if (!fault || step !== 3 || reduced.matches) return;
    const upload = fault === "storage";
    const source = model.querySelector(".box").getBoundingClientRect();
    const store = model.querySelector(".box:last-child").getBoundingClientRect();
    const holders = Array.from(model.querySelectorAll("b.held"), el => ({
      name: el.textContent, rect: el.getBoundingClientRect(),
    }));
    holders.forEach(({ name, rect }, i) => {
      const start = upload ? rect : source;
      const end = upload ? store : rect;
      const packet = document.createElement("span");
      packet.className = "batch-label";
      packet.setAttribute("aria-hidden", "true");
      packet.textContent = name;
      packet.style.setProperty("--origin", (start.left + start.width / 2 - source.left - source.width / 2) + "px");
      packet.style.setProperty("--target", (end.left + end.width / 2 - source.left - source.width / 2) + "px");
      packet.style.setProperty("--travel", (end.top - start.bottom) + "px");
      packet.style.top = (start.bottom - source.top) + "px";
      packet.style.animationDelay = `calc(var(--packet-time) * ${i * 0.85})`;
      model.querySelector(".box").append(packet);
    });
  }
  function draw(count) {
    const groups = [["AAPL", "MSFT"], ["NVDA", "TSLA"], [], []].slice(0, count);
    // When only two nodes remain, keep the two sample ticks distinct from the rest of the batch.
    const extra = ["META", "AMZN"];
    extra.forEach((key, j) => groups[count === 2 ? j : 2 + j % (count - 2)].push(key));
    const failed = fault === "scheduler" ? 0 : 1;
    const offline = fault === "node" || fault === "scheduler";
    const leader = fault === "scheduler" ? (step ? 1 : -1) : 0;
    const affected = groups[failed].slice(0, 2);
    const moved = offline && step >= 2;
    const pending = fault && step < 4;
    if (moved) {
      const remaining = groups.filter((_, i) => i !== failed);
      groups[failed].splice(0).forEach((key, i) => remaining[i % remaining.length].push(key));
    }
    function paths(upload) {
      const wires = groups.map((group, i) => {
        const d = `M50 0 C50 22 ${(i + 0.5) * 100 / count} 18 ${(i + 0.5) * 100 / count} 40`;
        const broken = i === failed && (offline ||
          (step < 2 && (upload ? fault === "storage" : fault === "network")));
        const retry = step === 3 && group.some(key => affected.includes(key)) && (upload || fault !== "storage");
        const idle = i === failed && fault && step < 3 && (fault === "network" || fault === "storage");
        const packet = broken || idle || (step === 4 && fault) ? "" :
          `<path class="packet${retry ? " retry" : ""}" pathLength="100" d="${d}"/>`;
        return `<path class="${broken ? "cut" : ""}" vector-effect="non-scaling-stroke" d="${d}"/>${packet}`;
      });
      return `<svg aria-hidden="true" class="branches${upload ? " reverse" : ""}"
        viewBox="0 0 100 40" preserveAspectRatio="none">${wires.join("")}</svg>`;
    }
    const nodes = groups.map((keys, i) => {
      const down = offline && i === failed;
      const label = down ? "Offline" : i === leader ? "Scheduler" : "Owner";
      const tags = keys.map(key => `<b data-key="${key}" class="${pending && affected.includes(key) ? "held" : ""}">${key}</b>`);
      return `<div class="${down ? "down" : ""}">Node ${names[i]}<em>${label}</em><span>${tags.join("")}</span></div>`;
    });
    const retained = pending ? "Holding " + affected.join(" · ") : "Buffer empty";
    const durable = !fault ? "Ready" : pending ? "4 / 6 durable" : "6 / 6 durable";
    const html = `<div class="box">Producer <span class="${pending ? "held" : ""}">${retained}</span></div>
      ${paths(false)}<div class="nodes">${nodes.join("")}</div>${paths(true)}
      <div class="box">S3 <span>${durable}</span></div>`;
    const [title, status] = !fault ? ["Live cluster", "One tick per symbol. Choose a failure to follow a batch through recovery."]
      : step === 4 ? ["Recovered", "Six ticks published once. The producer releases the retained copies. " +
          (offline ? `Node ${names[failed]} remains offline.` : "All owners are online.")]
      : phases[fault][step];
    return {
      html, status: count === 2 && fault && step === 0
        ? status + " Each node already published its third symbol."
        : status,
      phase: (fault ? `${step + 1}/5 · ` : "") + title,
      disabled: [Boolean(fault) || count === 2, Boolean(fault) || count === 4],
    };
  }
  return { reset, draw, showRetries };
}
