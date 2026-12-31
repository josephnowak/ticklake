// An illustration of the memory of a node. Three batches fill a block here. A real one has 256 MB.
(() => {
  const root = document.querySelector("#memory");
  if (!root) return;
  const find = (selector) => root.querySelector(selector);
  const symbols = ["AAPL", "MSFT", "NVDA"];
  // The symbol and price of each row, batch after batch.
  const feed = [
    [["AAPL", 190.1], ["MSFT", 410.2], ["AAPL", 190.3], ["NVDA", 119.1]],
    [["NVDA", 119.3], ["MSFT", 410.0], ["NVDA", 119.2], ["AAPL", 190.2]],
    [["MSFT", 410.5], ["AAPL", 190.4], ["MSFT", 410.4], ["NVDA", 119.5]],
  ];
  const full = feed.length;
  let filling, saving, saved, sent;

  function reset() {
    [filling, saving, saved, sent] = [[], null, 0, 0];
    render("Empty. Send a batch with rows of three symbols.");
  }
  function send() {
    const rows = feed[sent % feed.length];
    sent += 1;
    filling.push(...rows.map(([symbol, price]) => ({ symbol, price, batch: sent })));
    let note = `Batch ${sent}: each row went to the end of its own symbol. A query can read all of it now.`;
    if (batches() === full && !saving) {
      saving = filling;
      filling = [];
      note = `Batch ${sent} filled the block. It is on its way to S3, and new rows go to the next one.`;
    } else if (batches() === full) {
      note = "Both blocks are full in this example, so the producer waits until the upload has finished.";
    }
    render(note);
  }
  function finish() {
    saved += saving.length;
    saving = null;
    let note = "The upload has finished. These rows now survive the loss of every machine.";
    if (batches() === full) {
      saving = filling;
      filling = [];
      note += " The next full block follows, and the producer goes on.";
    }
    render(note);
  }
  const batches = () => new Set(filling.map((row) => row.batch)).size;

  function block(name, rows, state) {
    const lanes = symbols.map((symbol) => {
      const own = (rows || []).filter((row) => row.symbol === symbol);
      const cells = own.map(
        (row) => `<i class="${row.batch === sent ? "new" : ""}">${row.price.toFixed(1)}<small>#${row.batch}</small></i>`,
      );
      return `<div class="series-lane"><b>${symbol}</b><div>${cells.join("")}</div></div>`;
    });
    return `<div class="block ${state}"><small>${name}</small>${lanes.join("")}</div>`;
  }
  function render(note) {
    find(".blocks").innerHTML =
      block("Filling", filling, "open") + block(saving ? "Being saved to S3" : "Next block, free", saving, saving ? "busy" : "");
    find(".note").textContent = note;
    find(".saved").textContent = `${saved} rows on S3`;
    find("[data-do=send]").disabled = batches() === full;
    find("[data-do=finish]").disabled = !saving;
  }
  for (const [name, action] of Object.entries({ send, finish, reset })) {
    find(`[data-do=${name}]`).onclick = action;
  }
  reset();
})();
