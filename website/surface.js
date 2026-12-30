// Shared by the dedicated worker and the file:// or unsupported-browser fallback.
const waveSurface = (() => {
  let ctx, width, height, rows, spacing;
  const clamp = (x) => Math.min(1, Math.max(0, x));
  const peak = (x) => Math.exp(-x * x);
  const ridge = (x) =>
    0.57 - 0.13 * x - 0.29 * peak((x - 0.745) / 0.136) -
    0.132 * peak((x - 0.38) / 0.09) + 0.06 * Math.sin(13 * x) -
    0.15 * peak((x - 1.04) / 0.09);

  function resize(canvas, size) {
    ({ width, height } = size);
    const { scale, mobile } = size;
    canvas.width = width * scale;
    canvas.height = height * scale;
    ctx = canvas.getContext("2d");
    ctx.setTransform(scale * width, 0, 0, scale * height, 0, 0);
    spacing = Math.max(3.6, width / 175);
    const depth = mobile ? 44 : 76;
    rows = Array.from({ length: depth }, (_, j) => {
      const z = j / depth;
      const swell = Math.sin(z * Math.PI);
      const points = [];
      for (let i = -18; i < width / spacing + 22; i++) {
        const x = (i + z * 15 * Math.sin(z * 4 + i * 0.017) - 4) * spacing / width;
        const y = (ridge(x + 0.16 * z) + 0.07) * (1 - z) +
          (0.765 + 0.055 * Math.sin(x * 13 + 1)) * z;
        const a = x * 11 - z * 6 + 1, b = x * 6 + z * 8;
        points.push({ x, y, a, b, scatter: 0.28 + 0.15 * Math.sin(a + b) });
      }
      return { points, swell, z };
    });
  }

  function paint({ head, reveal, phase, pointer, influence }) {
    ctx.clearRect(0, 0, 1, 1);
    for (const { points, z, swell } of rows) {
      ctx.fillStyle = z < 0.2 ? "#afffe1" : z < 0.5 ? "#65ffc0" : "#27dc95";
      ctx.globalAlpha = (0.28 + 0.69 * swell) * clamp((1 - z) * 4);
      const size = spacing * (0.27 + 0.28 * z);
      for (const { x, y, a, b, scatter } of points) {
        const dx = x - head + z * 0.11;
        const wake = Math.max(0, 1 - Math.abs(dx) * 10);
        const ripple = pointer && influence
          ? influence * Math.max(0, 1 - Math.hypot(x - pointer.x, y - pointer.y) * 4)
          : 0;
        const h = y + swell * (0.108 * Math.sin(a - phase) + 0.082 * Math.sin(b + phase * 0.7)) +
          0.02 * Math.sin(b - phase) - 0.065 * ripple - wake * wake * 0.04 +
          (1 - reveal) * scatter;
        ctx.fillRect(x + 0.009 * Math.sin(b + phase), h, size / width, size / height);
      }
    }
  }

  return { ridge, resize, paint };
})();

if (typeof document === "undefined") {
  let surface;
  self.onmessage = ({ data }) => {
    if (data.canvas) {
      surface = data.canvas;
      return;
    }
    if (data.size) waveSurface.resize(surface, data.size);
    waveSurface.paint(data);
    self.postMessage("painted");
  };
}
