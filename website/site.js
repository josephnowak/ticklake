const find = (selector) => document.querySelector(selector);

for (const button of document.querySelectorAll(".install")) {
  let timeout;
  button.onclick = async () => {
    try {
      await navigator.clipboard.writeText(button.dataset.command || "pip install ticklake");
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

const reducedMotion = matchMedia("(prefers-reduced-motion: reduce)");

// Keep the same symbols visually attached to their old positions while ownership changes.
function layout(model) {
  const elements = model.querySelectorAll("[data-key]");
  return new Map(Array.from(elements, (el) => [el.dataset.key, el.getBoundingClientRect()]));
}

function walkthrough() {
  const model = find("#model");
  let size = 3;
  const cluster = clusterDemo(() => render(true), reducedMotion);
  const actions = ["Remove node", "Add node"].map((label, i) => {
    const button = document.createElement("button");
    button.textContent = label;
    button.onclick = () => {
      size += i ? 1 : -1;
      render(true);
    };
    find("#actions").append(button);
    return button;
  });
  model.dataset.mode = "live";
  cluster.reset();
  render(false);
  function render(moving) {
    const { html, status, disabled, phase } = cluster.draw(size);
    find("#phase").textContent = phase || "Interactive example";
    const old = moving && !reducedMotion.matches ? layout(model) : null;
    model.innerHTML = html;
    find("#status").textContent = status;
    cluster.showRetries(model);
    actions.forEach((button, i) => { button.disabled = disabled[i]; });
    if (!old) return;
    for (const el of model.querySelectorAll("[data-key]")) {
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
walkthrough();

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
document.querySelectorAll(".stats, .terminal, .columns, .diagram")
  .forEach((el) => entrances.observe(el));
