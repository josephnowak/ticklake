// The same deterministic sample feeds the chart and its playback controls.
(() => {
  const canvas = document.querySelector("canvas");
  const ctx = canvas.getContext("2d");
  const cursor = document.querySelector(".cursor");
  const tick = document.querySelector("#tick");
  const play = document.querySelector("#play");
  const time = document.querySelector("output");
  const mobile = matchMedia("(max-width:880px)");
  let seed = 193;
  function random() {
    seed = (seed * 16807) % 2147483647;
    return seed / 2147483647;
  }
  const peak = (x) => Math.exp(-x * x);
  function ridge(x) {
    return (
      0.57 -
      0.13 * x -
      0.29 * peak((x - 0.745) / 0.136) -
      0.132 * peak((x - 0.38) / 0.09) +
      0.06 * Math.sin(13 * x) -
      0.15 * peak((x - 1.04) / 0.09)
    );
  }

  const samples = Array.from({ length: 161 }, (_, i) => {
    const x = 0.235 + (0.68 * i) / 160;
    const y = ridge(x) - 0.023 * Math.sin(i * 0.62) + 0.053 * (random() - 0.5);
    return { x, y, price: (184.35 - y * 3).toFixed(2) };
  });

  function update() {
    const i = Number(tick.value);
    const { x, y, price } = samples[i];
    cursor.style.left = x * 100 + "%";
    cursor.style.bottom = (1 - y) * 100 + "%";
    cursor.style.height = Math.min(mobile.matches ? 10 : 14, y * 40) + "%";
    cursor.firstElementChild.textContent = price;
    tick.style.setProperty("--progress", i / 1.6 + "%");
    time.textContent = "09:30:" + (i * 0.05).toFixed(3).padStart(6, "0");
    tick.setAttribute("aria-valuetext", time.textContent + " at " + price);
  }

  function draw() {
    const w = canvas.clientWidth,
      h = canvas.clientHeight;
    const scale = Math.min(2.5, Math.max(1.5, devicePixelRatio));
    canvas.width = w * scale;
    canvas.height = h * scale;
    ctx.scale(scale, scale);
    seed = 389;
    const step = w / 10;
    ctx.strokeStyle = "#95d7bd1b";
    ctx.lineWidth = 0.7;
    ctx.beginPath();
    for (let i = 0; i < 10; i++) {
      const x = step * (i + 0.45),
        y = step * (i + 0.5);
      ctx.moveTo(x, 0);
      ctx.lineTo(x, h);
      ctx.moveTo(0, y);
      ctx.lineTo(w, y);
    }
    ctx.stroke();
    ctx.fillStyle = "#87e8bd70";
    for (const [a, b] of [
      [3, 1],
      [5, 0],
      [8, 0],
      [4, 5],
      [9, 4],
      [6, 2],
    ]) {
      const x = step * (a + 0.45),
        y = step * (b + 0.5);
      ctx.fillRect(x - 4, y, 9, 1);
      ctx.fillRect(x, y - 4, 1, 9);
    }

    // Project successive rows of dots onto an undulating surface.
    const spacing = Math.max(3, w / 215);
    for (let j = 0; j < 126; j++) {
      const z = j / 125;
      const color = z < 0.18 ? "#98ffda" : z < 0.47 ? "#5af6ac" : "#24d990";
      const radius = (0.15 + 0.155 * z) * spacing;
      ctx.fillStyle = color;
      for (let i = -18; i < w / spacing + 22; i++) {
        const x = ((i + z * 15 * Math.sin(z * 4 + i * 0.017) - 4) * spacing) / w;
        const base = ridge(x + 0.16 * z) + 0.045;
        const y =
          base * (1 - z) +
          (0.765 + 0.055 * Math.sin(x * 13 + 1)) * z +
          0.111 * Math.sin(x * 11 - z * 6 + 1) * Math.sin(z * 3.14) +
          0.085 * Math.sin(x * 6 + z * 8) * Math.sin(z * 3.14);
        ctx.globalAlpha = Math.min(1, 0.17 + z * 1.6) * Math.min(1, (1 - z) * 3);
        ctx.beginPath();
        ctx.arc(x * w, y * h, radius, 0, Math.PI * 2);
        ctx.fill();
      }
    }
    // A sparse spray of individual ticks along the crest.
    for (let i = 0; i < 3300; i++) {
      const x = random(),
        y = ridge(x) + 0.05 + (random() - 0.5) * random() * 0.46;
      ctx.globalAlpha = random() * 0.48;
      ctx.fillRect(x * w, y * h, spacing * 0.36, spacing * 0.36);
    }
    ctx.globalAlpha = 1;
    ctx.lineWidth = 1.5;
    ctx.strokeStyle = "#5af6ac";
    ctx.beginPath();
    for (const { x, y } of samples) ctx.lineTo(x * w, y * h);
    ctx.stroke();
    ctx.globalCompositeOperation = "destination-in";
    const fade = ctx.createLinearGradient(0, 0, w, 0);
    fade.addColorStop(0, "transparent");
    fade.addColorStop(mobile.matches ? 0.07 : 0.19, "#0001");
    fade.addColorStop(mobile.matches ? 0.25 : 0.37, "black");
    ctx.fillStyle = fade;
    ctx.fillRect(0, 0, w, h);
    const edge = ctx.createLinearGradient(0, 0, 0, h);
    edge.addColorStop(0, "transparent");
    edge.addColorStop(0.15, "black");
    edge.addColorStop(0.75, "black");
    edge.addColorStop(0.92, "transparent");
    ctx.fillStyle = edge;
    ctx.fillRect(0, 0, w, h);
    update();
  }

  let timer;
  function toggle(running) {
    clearInterval(timer);
    timer = null;
    if (running)
      timer = setInterval(() => {
        tick.value = (Number(tick.value) + 1) % samples.length;
        update();
      }, 110);
    play.setAttribute("aria-label", (running ? "Pause" : "Play") + " sample ticks");
    play.querySelector("path").setAttribute("d", running ? "M5 4h5v16H5zM14 4h5v16h-5z" : "M7 4v16l13-8z");
  }
  play.onclick = () => toggle(!timer);
  tick.oninput = () => {
    toggle(false);
    update();
  };
  canvas.onclick = (e) => {
    tick.value = Math.round(((e.offsetX / canvas.clientWidth - 0.235) * 160) / 0.68);
    tick.oninput();
  };
  document.addEventListener("visibilitychange", () => {
    if (document.hidden) toggle(false);
  });
  new ResizeObserver(draw).observe(canvas);
})();
