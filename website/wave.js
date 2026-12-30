// The chart, scrubber and price tag share a seeded, eight-second market sample.
(() => {
  const canvas = document.querySelector("#trace");
  const ctx = canvas.getContext("2d");
  const cursor = document.querySelector(".cursor");
  const price = cursor.firstElementChild;
  const tick = document.querySelector("#tick");
  const play = document.querySelector("#play");
  const time = document.querySelector(".playback output");
  const reduced = matchMedia("(prefers-reduced-motion: reduce)");
  const mobile = matchMedia("(max-width: 880px)");
  const clamp = (x) => Math.min(1, Math.max(0, x));
  let seed = 193;
  function random() {
    seed = (seed * 16807) % 2147483647;
    return seed / 2147483647;
  }
  const last = Number(tick.max);
  const samples = Array.from({ length: last + 1 }, (_, i) =>
    waveSurface.ridge(0.235 + 0.68 * i / last) - 0.023 * Math.sin(i * 0.62) + 0.053 * (random() - 0.5)
  );
  let width, height, start, span;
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

  // Keep the heavier layer off the UI thread. Only the most recent pending frame matters.
  let layer = document.querySelector("#surface");
  let worker, busy = false, pending, newSize;
  let lastPaint = -Infinity;
  function paint(state) {
    if (!worker) {
      waveSurface.paint(state);
    } else if (busy) {
      pending = state;
    } else {
      busy = true;
      worker.postMessage({ ...state, size: newSize });
      newSize = null;
    }
  }

  function fallback() {
    worker?.terminate();
    worker = null;
    const replacement = layer.cloneNode();
    layer.replaceWith(replacement);
    layer = replacement;
    resize();
  }
  if (location.protocol !== "file:" && layer.transferControlToOffscreen && window.Worker) {
    try {
      worker = new Worker("surface.js");
      worker.onerror = fallback;
      worker.onmessage = () => {
        busy = false;
        if (pending) paint(pending);
        pending = null;
      };
      const target = layer.transferControlToOffscreen();
      worker.postMessage({ canvas: target }, [target]);
    } catch {
      fallback();
    }
  }

  function resize() {
    width = canvas.clientWidth;
    height = canvas.clientHeight;
    if (!width || !height) return;
    const scale = Math.min(2, devicePixelRatio);
    canvas.width = width * scale;
    canvas.height = height * scale;
    ctx.setTransform(scale * width, 0, 0, scale * height, 0, 0);
    start = mobile.matches ? 0.09 : 0.3;
    span = 0.92 - start;
    const size = { width, height, scale, mobile: mobile.matches };
    if (worker) newSize = size;
    else waveSurface.resize(layer, size);
    draw();
  }

  function draw(now) {
    if (!width || !height) return;
    ctx.clearRect(0, 0, 1, 1);
    const reveal = 1 - (1 - entrance) ** 3;
    const index = Math.min(last, progress) * reveal;
    const i = Math.floor(index);
    const head = xAt(index);
    const y = samples[i] + (samples[Math.min(i + 1, last)] - samples[i]) * (index - i);
    // Keep the price trace fluid while limiting particle redraws on high refresh displays.
    const interval = worker && !mobile.matches ? 1000 / 30 : 1000 / 20;
    if (now === undefined || now - lastPaint >= interval - 1) {
      lastPaint = now ?? -Infinity;
      paint({ head, reveal, phase, pointer, influence });
    }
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
    draw(now);
    frame = requestAnimationFrame(advance);
  }
  let scrollTimer;
  function sync() {
    cancelAnimationFrame(frame);
    previous = null;
    if (playing && visible && !document.hidden && !scrollTimer) frame = requestAnimationFrame(advance);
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
  window.addEventListener("scroll", () => {
    if (!playing || !visible) return;
    if (!scrollTimer) {
      cancelAnimationFrame(frame);
      pending = null;
    }
    clearTimeout(scrollTimer);
    scrollTimer = setTimeout(() => {
      scrollTimer = null;
      sync();
    }, 140);
  }, { passive: true });
  document.addEventListener("visibilitychange", sync);
  new IntersectionObserver(([entry]) => {
    visible = entry.isIntersecting;
    sync();
  }).observe(canvas);
  new ResizeObserver(resize).observe(canvas);
  sync();
})();
