// Run from a checkout with playwright-core, mermaid and Chrome installed.
const { chromium } = require("playwright-core");
const fs = require("node:fs"),
  path = require("node:path");
(async () => {
  const browser = await chromium.launch({ channel: "chrome" });
  try {
    const page = await browser.newPage();
    await page.addScriptTag({
      path: require.resolve("mermaid/dist/mermaid.min.js"),
    });
    await page.evaluate(() =>
      mermaid.initialize({
        startOnLoad: false,
        theme: "base",
        deterministicIds: true,
        themeVariables: {
          darkMode: true,
          background: "#121414",
          primaryColor: "#173c31",
          primaryTextColor: "#e1e2d6",
          primaryBorderColor: "#5af6ac",
          lineColor: "#a3b5ae",
          edgeLabelBackground: "#121414",
          actorBkg: "#173c31",
          actorTextColor: "#e1e2d6",
          signalColor: "#5af6ac",
          signalTextColor: "#e1e2d6",
          noteBkgColor: "#353f39",
          noteTextColor: "#e1e2d6",
          noteBorderColor: "#a3b5ae",
        },
        flowchart: { htmlLabels: false },
      }),
    );
    for (const name of [
      "guide-python",
      "how-it-works",
      "parallel-workloads",
      "sql",
    ]) {
      let i = 0;
      for (const [, diagram] of fs
        .readFileSync(path.join(__dirname, "../docs/" + name + ".md"), "utf8")
        .matchAll(/```mermaid\s+([\s\S]*?)```/g)) {
        const svg = await page.evaluate(
          async (diagram) => (await mermaid.render("diagram", diagram)).svg,
          diagram,
        );
        fs.writeFileSync(path.join(__dirname, name + ++i + ".svg"), svg);
      }
    }
  } finally {
    await browser.close();
  }
})();
