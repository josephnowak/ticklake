const palettes = [
  [
    "Carbon + citron",
    "#0E100F",
    "#171A17",
    "#D1FC50",
    "#E0DFCA",
    "#ACB1A2",
    "A dark trading terminal with a single luminous signal. Citron draws attention to the data, the mark and the primary action.",
  ],
  [
    "Mulberry + coral",
    "#1B1018",
    "#2B1723",
    "#FF795F",
    "#F8D9B6",
    "#D1ABA8",
    "Warm coral against an aubergine surface. This gives the technical illustrations a softer, more editorial feel.",
  ],
  [
    "Espresso + amber",
    "#19130F",
    "#261E17",
    "#FFB33E",
    "#EED8AC",
    "#C6B49C",
    "Inspired by amber instrument displays. The gold trace and sand lettering make a good pairing for research charts.",
  ],
  [
    "Pine + orchid",
    "#0C1911",
    "#13261D",
    "#EEA7EC",
    "#DBE2BA",
    "#ABC4AA",
    "Orchid against deep forest green makes a distinctive contrast. The green stays in the background so it has no implied trading direction.",
  ],
  [
    "Graphite + mint",
    "#121414",
    "#1D201F",
    "#5AF6AC",
    "#E1E2D6",
    "#A3B5AE",
    "Mint on graphite recalls a phosphor display. The thin traces stay bright even where the lines spread apart.",
  ],
  [
    "Plum + apricot",
    "#211124",
    "#311B32",
    "#FFBA75",
    "#F3D1DE",
    "#CBAFC9",
    "Apricot gives the curves a warm glow against plum. Dusty pink softens the surrounding type.",
  ],
  [
    "Onyx + rose",
    "#100E10",
    "#1E181D",
    "#FF5897",
    "#E9D9DA",
    "#C1ADB5",
    "A vivid rose mark anchors a near-black page. The muted labels leave the strongest contrast for the signal.",
  ],
  [
    "Olive + saffron",
    "#16190C",
    "#242816",
    "#FFDB48",
    "#DFE5C5",
    "#BCC19E",
    "Saffron on olive takes its cues from field instruments and high-visibility markings.",
  ],
  [
    "Sand + rust",
    "#DFCAAA",
    "#EEDBBA",
    "#912F12",
    "#301F17",
    "#604938",
    "Rust ink and warm sand give charts the feel of a printed research journal.",
  ],
  [
    "Sage + forest",
    "#BCCEB4",
    "#D3DFC4",
    "#105434",
    "#162A1A",
    "#3C543C",
    "A quiet, tonal palette for long reading sessions. The deep green plot stands out against pale sage.",
  ],
  [
    "Blush + wine",
    "#E4BFBF",
    "#F2D2CA",
    "#85183C",
    "#341723",
    "#68404C",
    "Wine lettering on soft pink brings the curves forward and gives the wordmark a distinctive editorial style.",
  ],
  [
    "Honey + ink",
    "#EDB640",
    "#F7CD66",
    "#42220C",
    "#231B0C",
    "#59441B",
    "A golden canvas with dark ink reverses the usual terminal palette. The logo reads like a stamp on the page.",
  ],
  [
    "Charcoal + rust",
    "#101010",
    "#1C1B1A",
    "#E37548",
    "#DFDAD2",
    "#B3ADA6",
    "Rust highlights the logo and signal against charcoal. Warm gray lettering keeps the focus on the data.",
  ],
];
const concepts = [
  [
    "Lag portrait",
    "x(t) × x(t − τ)",
    "A signal meets its past.",
    "Plot each value of a signal against an earlier value. For this mark, a two-frequency signal and a half-period delay produce a tilted double loop. The fine traces show how that shape changes with the delay. It’s a visual shorthand for comparing today’s market with its history.",
    "Delay sweep · synthetic signal",
  ],
  [
    "Recurrence plot",
    "R(i, j) = 1 when xᵢ = xⱼ",
    "Find the pattern that returns.",
    "Each axis represents time. A square lights up when the same state occurs at two different times. The diagonal is the series matching itself. Repeated sequences leave shorter parallel diagonals. The logo condenses this into seven observations, so it also reads as a rising tick chart.",
    "State recurrence · synthetic sequence",
  ],
  [
    "Haar wavelet",
    "ψ(t), ψ(2t), ψ(4t)",
    "One signal at several scales.",
    "The Haar wavelet compares adjacent halves of a window with a positive step and a negative step. The mark stacks that shape at three widths. It connects a single tick to the longer intervals researchers examine in a backtest.",
    "Haar wavelet · dyadic scales",
  ],
];
const $ = (s) => document.querySelector(s);
const svg = (body) =>
  '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 100 100" fill="currentColor">' + body + "</svg>";

// A lag plot of a deterministic periodic signal, scaled equally on both axes.
function portrait(delay, amplitude, cx, cy, scale) {
  function signal(t) {
    return Math.cos(t) + amplitude * Math.sin(2 * t);
  }
  let d = "";
  for (let i = 0; i < 180; i++) {
    const t = (i * Math.PI) / 90;
    d +=
      (i ? "L" : "M") +
      (cx + scale * signal(t)).toFixed(2) +
      " " +
      (cy - scale * signal(t - delay)).toFixed(2);
  }
  return d + "Z";
}
function recurrence(states, step, offsetX, offsetY, side) {
  let cells = "";
  states.forEach((v, i) =>
    states.forEach((other, j) => {
      if (v === other)
        cells +=
          '<rect x="' +
          (offsetX + i * step) +
          '" y="' +
          (offsetY - j * step) +
          '" width="' +
          side +
          '" height="' +
          side +
          '" rx="' +
          side * 0.16 +
          '"/>';
    }),
  );
  return cells;
}
function haar(x, y, w, h) {
  return (
    "M" +
    (x - w * 0.68) +
    " " +
    y +
    "h" +
    w * 0.18 +
    "v-" +
    h +
    "h" +
    w / 2 +
    "v" +
    2 * h +
    "h" +
    w / 2 +
    "v-" +
    h +
    "h" +
    w * 0.18
  );
}
const marks = [
  svg(
    '<path fill="none" stroke="currentColor" stroke-width="10" d="' +
      portrait(Math.PI, 0.76, 50, 50, 29) +
      '"/>',
  ),
  svg(recurrence("ABCABDA".split(""), 14, 2, 86, 12)),
  svg(
    '<path fill="none" stroke="currentColor" stroke-width="6" d="' +
      [0, 1, 2].map((i) => haar(50, 18 + i * 32, 66 / 2 ** i, 10)).join(" ") +
      '"/>',
  ),
];
function art(index) {
  let body = "";
  for (let i = 0; i < 11; i++)
    body +=
      '<path d="M' +
      (20 + i * 50) +
      " 5v400M20 " +
      (5 + i * 40) +
      'h500" stroke="var(--text)" opacity=".07"/>';
  if (index === 0) {
    for (let i = 0; i < 55; i++) {
      const d = portrait(Math.PI + (i - 27) * 0.017, 0.76, 270, 205, 121);
      body +=
        '<path fill="none" stroke="var(--accent)" stroke-width="1" opacity="' +
        (0.25 + i / 100) +
        '" d="' +
        d +
        '"/>';
    }
    body +=
      '<path fill="none" stroke="var(--accent)" stroke-width="3" d="' +
      portrait(Math.PI, 0.76, 270, 205, 121) +
      '"/>';
  } else if (index === 1) {
    const sequence = "012345012346120123450123467012346012345012346".split("");
    body += '<g fill="var(--accent)">' + recurrence(sequence, 8.5, 79, 389, 7) + "</g>";
  } else {
    for (let i = 0; i < 4; i++) {
      for (let j = 0; j < 12; j++) {
        body +=
          '<path d="' +
          haar(270, 54 + 100 * i + j * 1.6, 346 / 2 ** i, 35 - j) +
          '" fill="none" stroke="var(--accent)" opacity="' +
          (1 - j * 0.07) +
          '"/>';
      }
    }
  }
  return body;
}

let mark = 0,
  palette = palettes.findIndex(([name]) => name === "Graphite + mint");
function render() {
  const [name, ...colors] = palettes[palette];
  const [title, formula, headline, description, caption] = concepts[mark];
  ["bg", "panel", "accent", "text", "muted"].forEach((key, i) =>
    document.body.style.setProperty("--" + key, colors[i]),
  );
  document.querySelectorAll("#marks button").forEach((b, i) => b.setAttribute("aria-pressed", mark === i));
  document
    .querySelectorAll("#colors button")
    .forEach((b, i) => b.setAttribute("aria-pressed", palette === i));
  $("#icon").innerHTML = marks[mark];
  $("#art").innerHTML = art(mark);
  $("figcaption").textContent = caption;
  $("#formula").textContent = formula;
  $("#title").textContent = headline;
  $("#explain").textContent = description;
  $("#palette").textContent = name;
  $(".chips").innerHTML = colors
    .slice(0, 5)
    .map((c) => '<div><i style="background:' + c + '"></i>' + c + "</div>")
    .join("");
  $("#tone").textContent = colors[5];
  $("#download").download = "ticklake-" + title.toLowerCase().replace(" ", "-") + ".svg";
  $("#download").href =
    "data:image/svg+xml;charset=utf-8," +
    encodeURIComponent(marks[mark].replaceAll("currentColor", colors[2]));
  history.replaceState(null, "", "#" + (mark + 1) + "-" + (palette + 1));
}
concepts.forEach(([title], i) => {
  const button = document.createElement("button");
  button.className = "choice";
  button.innerHTML = marks[i] + "<div><small>Study 0" + (i + 1) + "</small>" + title + "</div>";
  button.onclick = () => {
    mark = i;
    render();
  };
  $("#marks").append(button);
});
palettes.forEach(([title, ...colors], i) => {
  const button = document.createElement("button");
  button.innerHTML =
    title +
    '<span class="samples">' +
    colors
      .slice(1, 4)
      .map((c) => '<i style="background:' + c + '"></i>')
      .join("") +
    "</span>";
  button.onclick = () => {
    palette = i;
    render();
  };
  $("#colors").append(button);
});
const selected = /^#(\d+)-(\d+)$/.exec(location.hash);
if (selected && concepts[selected[1] - 1] && palettes[selected[2] - 1]) {
  mark = selected[1] - 1;
  palette = selected[2] - 1;
}
render();
