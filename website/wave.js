// The chart, scrubber and price tag share a seeded, eight-second market sample.
(() => {
  const canvas = document.querySelector(".visual canvas");
  const ctx = canvas.getContext("2d");
  const cursor = document.querySelector(".cursor");
  const price = cursor.firstElementChild;
  const tick = document.querySelector("#tick");
  const play = document.querySelector("#play");
  const time = document.querySelector(".playback output");
  const reduced = matchMedia("(prefers-reduced-motion: reduce)");
  const mobile = matchMedia("(max-width: 880px)");
  const clamp = (x) => Math.min(1, Math.max(0, x));
  const peak = (x) => Math.exp(-x * x);
  const ridge = (x) =>
    0.57 - 0.13 * x - 0.29 * peak((x - 0.745) / 0.136) -
    0.132 * peak((x - 0.38) / 0.09) + 0.06 * Math.sin(13 * x) -
    0.15 * peak((x - 1.04) / 0.09);
  let seed = 193;
  function random() {
    seed = (seed * 16807) % 2147483647;
    return seed / 2147483647;
  }
  const last = Number(tick.max);
  const samples = Array.from({ length: last + 1 }, (_, i) =>
    ridge(0.235 + 0.68 * i / last) - 0.023 * Math.sin(i * 0.62) + 0.053 * (random() - 0.5)
  );
  let width, height, start, span, rows, spacing;
  let progress = Number(tick.value);
  let phase = 0;
  let entrance = reduced.matches ? 1 : 0;
  let playing = !reduced.matches;
  let visible = false;
  let frame, previous;
  let shownTick;
  let pointer = null;
  let influence = 0;
  const xAt = (i) => start + span * i / last;

  // Cache the surface projection and the phase of each point until the layout changes.
  function resize() {
    width = canvas.clientWidth;
    height = canvas.clientHeight;
    const scale = Math.min(2, devicePixelRatio);
    canvas.width = width * scale;
    canvas.height = height * scale;
    ctx.setTransform(scale * width, 0, 0, scale * height, 0, 0);
    start = mobile.matches ? 0.09 : 0.3;
    span = 0.92 - start;
    spacing = Math.max(3.6, width / 175);
    const depth = mobile.matches ? 44 : 76;
    rows = Array.from({ length: depth }, (_, j) => {
      const z = j / depth;
      const swell = Math.sin(z * Math.PI);
      const points = [];
      for (let i = -18; i < width / spacing + 22; i++) {
        const x = (i + z * 15 * Math.sin(z * 4 + i * 0.017) - 4) * spacing / width;
        const y = (ridge(x + 0.16 * z) + 0.07) * (1 - z) +
          (0.765 + 0.055 * Math.sin(x * 13 + 1)) * z;
        points.push({ x, y, a: x * 11 - z * 6 + 1, b: x * 6 + z * 8 });
      }
      return { points, swell, z };
    });
    draw();
  }

  function surface(head, reveal) {
    for (const { points, z, swell } of rows) {
      ctx.fillStyle = z < 0.2 ? "#afffe1" : z < 0.5 ? "#65ffc0" : "#27dc95";
      ctx.globalAlpha = (0.28 + 0.69 * swell) * clamp((1 - z) * 4);
      const size = spacing * (0.27 + 0.28 * z);
      for (const { x, y, a, b } of points) {
        const dx = x - head + z * 0.11;
        const wake = Math.max(0, 1 - Math.abs(dx) * 10);
        const ripple = pointer && influence
          ? influence * Math.max(0, 1 - Math.hypot(x - pointer.x, y - pointer.y) * 4)
          : 0;
        const h = y + swell * (0.108 * Math.sin(a - phase) + 0.082 * Math.sin(b + phase * 0.7)) +
          0.02 * Math.sin(b - phase) - 0.065 * ripple - wake * wake * 0.04 +
          (1 - reveal) * (0.28 + 0.15 * Math.sin(a + b));
        ctx.fillRect(x + 0.009 * Math.sin(b + phase), h, size / width, size / height);
      }
    }
  }

  function draw() {
    if (!width || !height) return;
    ctx.clearRect(0, 0, 1, 1);
    const reveal = 1 - (1 - entrance) ** 3;
    const index = Math.min(last, progress) * reveal;
    const i = Math.floor(index);
    const head = xAt(index);
    const y = samples[i] + (samples[Math.min(i + 1, last)] - samples[i]) * (index - i);
    surface(head, reveal);
    // Crossfade the finished line into the faint guide before restarting the sample.
    const opacity = 1 - clamp((progress - last - 4) / 8);
    cursor.style.opacity = opacity;
    // Each recent tick falls away from the trace into the lake.
    ctx.fillStyle = "#b1ffde";
    for (let n = i; n >= Math.max(0, i - 30); n--) {
      const age = (index - n) / 31;
      ctx.globalAlpha = opacity * 0.8 * (1 - age);
      for (let j = 1; j <= 4; j++) {
        const x = xAt(n) + age * 0.054 * Math.sin(n + j * 2);
        const h = samples[n] + age * age * (0.16 + j * 0.066);
        ctx.fillRect(x, h, 1.7 / width, 1.7 / height);
      }
    }
    // Draw in CSS pixels to keep stroke weights independent of aspect ratio.
    ctx.save();
    ctx.scale(1 / width, 1 / height);
    ctx.globalAlpha = 0.24 + 0.76 * opacity;
    ctx.strokeStyle = "#6effbb";
    ctx.lineWidth = 1.6;
    ctx.beginPath();
    for (let n = 0; n <= i; n++) ctx.lineTo(xAt(n) * width, samples[n] * height);
    ctx.lineTo(head * width, y * height);
    ctx.stroke();
    ctx.beginPath();
    ctx.moveTo(head * width, y * height);
    ctx.globalAlpha = 0.24;
    for (let n = i + 1; n <= last; n++) ctx.lineTo(xAt(n) * width, samples[n] * height);
    ctx.stroke();
    ctx.restore();

    cursor.style.left = head * 100 + "%";
    cursor.style.bottom = (1 - y) * 100 + "%";
    cursor.style.height = Math.min(mobile.matches ? 10 : 14, y * 42) + "%";
    tick.style.setProperty("--progress", 100 * index / last + "%");
    if (i === shownTick) return;
    shownTick = i;
    price.textContent = (184.35 - samples[i] * 3).toFixed(2);
    tick.value = i;
    time.textContent = "09:30:" + (i * 0.05).toFixed(3).padStart(6, "0");
    tick.setAttribute("aria-valuetext", time.textContent + " at " + price.textContent);
  }

  function advance(now) {
    const dt = previous ? Math.min(0.1, (now - previous) / 1000) : 0;
    previous = now;
    if (entrance < 1) entrance = Math.min(1, entrance + dt / 1.45);
    else progress = (progress + dt * 20) % (last + 12);
    phase += dt * 0.55;
    influence += ((pointer ? 1 : 0) - influence) * Math.min(1, dt * 7);
    draw();
    frame = requestAnimationFrame(advance);
  }
  function sync() {
    cancelAnimationFrame(frame);
    previous = null;
    if (playing && visible && !document.hidden) frame = requestAnimationFrame(advance);
    play.setAttribute("aria-label", (playing ? "Pause" : "Play") + " sample ticks");
    play.querySelector("path").setAttribute("d", playing ? "M5 4h5v16H5zM14 4h5v16h-5z" : "M7 4v16l13-8z");
  }
  function seek(index) {
    playing = false;
    progress = index;
    entrance = 1;
    sync();
    draw();
  }
  play.onclick = () => {
    if (playing) seek(Number(tick.value));
    else {
      if (progress >= last) progress = 0;
      playing = true;
      sync();
    }
  };
  tick.oninput = () => seek(Number(tick.value));
  canvas.onpointermove = (e) => {
    pointer = { x: e.offsetX / width, y: e.offsetY / height };
    if (e.buttons === 1 && e.pointerType === "mouse") seekAt(e);
  };
  function seekAt(e) {
    seek(Math.round(clamp((e.offsetX / width - start) / span) * last));
  }
  canvas.onclick = seekAt;
  canvas.onpointerleave = () => { pointer = null; };
  reduced.onchange = () => {
    if (reduced.matches) seek(Number(tick.value));
  };
  document.addEventListener("visibilitychange", sync);
  new IntersectionObserver(([entry]) => {
    visible = entry.isIntersecting;
    sync();
  }).observe(canvas);
  new ResizeObserver(resize).observe(canvas);
  sync();
})();
