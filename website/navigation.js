(() => {
  const header = document.querySelector("header");
  header.innerHTML = `<div class="wrap bar">
<a class="brand" href="index.html" aria-label="Ticklake home"><img src="mark.svg" alt="">Ticklake</a>
<nav id="menu" aria-label="Main">
<div class="dropdown">
<button aria-expanded="false" aria-controls="topics">Product <span>⌄</span></button>
<div id="topics" hidden>
<a href="index.html#playground">Explore Ticklake</a>
<a href="index.html#explore">Interactive overview</a>
<a href="index.html#workloads">Use cases</a>
<a href="cluster.html">Cluster architecture</a>
<a href="cluster.html#recovery">Producer recovery</a>
<a href="backtesting.html">Parallel backtesting</a>
<a href="backtesting.html#universe">Matrix &amp; universe filtering</a>
<a href="bulk.html">New field ingestion</a>
<a href="bulk.html#risk">Portfolio &amp; index risk</a>
<a href="cluster.html#testing">Simulation testing</a>
<a href="why.html">Why Ticklake</a>
</div></div>
<a href="cluster.html">Architecture</a>
<a href="benchmarks.html">Benchmarks</a>
<a href="docs.html">Docs</a>
<a href="blog.html">Blog</a>
</nav>
<a class="docs" href="docs.html">Docs</a>
<a class="git button" href="https://github.com/josephnowak/ticklake">GitHub ↗</a>
<a class="button primary start-link" href="index.html#start">Get started →</a>
<button class="toggle" aria-expanded="false" aria-controls="menu" aria-label="Menu"><svg viewBox="0 0 24 24"><path d="M2 6h20M2 12h20M2 18h20"/></svg></button></div>`;
  const menu = header.querySelector("nav"),
    toggle = header.querySelector(".toggle"),
    drop = header.querySelector(".dropdown"),
    trigger = drop.querySelector("button"),
    list = drop.querySelector("#topics");
  const mobile = matchMedia("(max-width:1050px)");
  function topics(open) {
    list.hidden = !open;
    trigger.setAttribute("aria-expanded", open);
  }
  function expand(open) {
    topics(false);
    menu.classList.toggle("open", open);
    toggle.setAttribute("aria-expanded", open);
  }
  toggle.onclick = () => expand(!menu.classList.contains("open"));
  let hovered = false;
  drop.onpointerenter = (e) => {
    if (!mobile.matches && e.pointerType === "mouse") {
      hovered = true;
      topics(true);
    }
  };
  drop.onpointerleave = () => {
    hovered = false;
    if (!mobile.matches && !list.contains(document.activeElement)) topics(false);
  };
  trigger.onclick = () => {
    topics(hovered || list.hidden);
    hovered = false;
  };
  document.addEventListener("click", (e) => {
    if (!header.contains(e.target) || e.target.closest("a")) expand(false);
  });
  document.addEventListener("focusin", (e) => {
    if (!header.contains(e.target)) expand(false);
    else if (!drop.contains(e.target)) topics(false);
  });
  document.addEventListener("keydown", (e) => {
    if (e.key === "Escape") {
      if (!list.hidden) {
        topics(false);
        trigger.focus();
      } else if (menu.classList.contains("open")) {
        expand(false);
        toggle.focus();
      }
    }
  });
  mobile.onchange = () => expand(false);
  for (const a of menu.querySelectorAll(":scope > a"))
    if (a.pathname === location.pathname && !a.hash) a.setAttribute("aria-current", "page");
  const top = document.querySelector(".back-top");
  if (top) {
    const syncTop = () => {
      const hidden = scrollY < 500;
      if (top.hidden !== hidden) top.hidden = hidden;
    };
    window.addEventListener("scroll", syncTop, { passive: true });
    syncTop();
  }
})();
