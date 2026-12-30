(() => {
  const panel = document.querySelector("#fault-demo");
  const owner = panel.querySelector("#owner");
  const store = panel.querySelector("#store");
  const outcome = panel.querySelector("#outcome");
  const recover = panel.querySelector("#recover");
  const choices = panel.querySelectorAll("[data-fault]");
  const scenarios = {
    node: [
      "Node A offline",
      "Pending",
      "The producer retains the unconfirmed batch. Writes for this series wait while the scheduler checks ownership.",
      "The scheduler seals A’s manifest and moves the series to B. The surviving producer resends any missing rows.",
    ],
    network: [
      "Unreachable",
      "Pending",
      "The producer cannot reach the owner. It buffers unconfirmed rows and waits if its buffer fills.",
      "Connectivity returns. The producer checks progress with the owner and resends only the missing batches.",
    ],
    storage: [
      "Buffered",
      "Upload failed",
      "The node has received the rows. Publication is stalled, so the producer keeps its copy and flush waits.",
      "The upload succeeds on retry. The node publishes its manifest and confirms durability to the producer.",
    ],
  };
  function render(fault, restored = false) {
    const scenario = scenarios[fault];
    const waiting = scenario && !restored;
    panel.classList.toggle("waiting", !!waiting);
    panel.dataset.fault = waiting ? fault : restored ? "restored" : "ready";
    owner.textContent = waiting ? scenario[0] : restored && fault === "node" ? "Node B" : "Node A";
    store.textContent = waiting ? scenario[1] : "S3";
    outcome.textContent = scenario
      ? scenario[restored ? 3 : 2]
      : "A producer sends a batch to the node that owns its series. Choose a failure to see what happens before publication.";
    choices.forEach((button) =>
      button.setAttribute("aria-pressed", waiting && button.dataset.fault === fault ? "true" : "false"),
    );
    recover.hidden = !scenario;
    recover.textContent = restored ? "Reset example ↺" : "Restore service →";
    recover.onclick = () => (restored ? render() : render(fault, true));
  }
  choices.forEach((button) => (button.onclick = () => render(button.dataset.fault)));
  render();
})();
