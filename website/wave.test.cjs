// Run with node --test website/wave.test.cjs. Use manual callbacks so this checks scheduling,
// independent of the test machine's display refresh rate or CPU.
const { test } = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");

function replay({ reduced = false, file = false } = {}) {
  const events = {};
  const frames = new Set();
  const messages = [];
  let worker, visible, timer;
  const context = new Proxy({}, { get: () => () => {} });
  const control = () => ({
    style: { setProperty() {} }, setAttribute() {}, querySelector: control, firstElementChild: {},
  });
  const trace = { clientWidth: 350, clientHeight: 300, getContext: () => context };
  const layer = { getContext: () => context, transferControlToOffscreen: () => ({}) };
  const tick = { ...control(), max: 160, value: 101 };
  const play = control();
  const output = {};
  const elements = { "#surface": layer, "#trace": trace, "#tick": tick, "#play": play,
    ".cursor": control(), ".playback output": output };
  const browser = {
    devicePixelRatio: 1,
    location: { protocol: file ? "file:" : "https:" },
    matchMedia: query => ({ matches: reduced && query.includes("reduced-motion") }),
    Worker: class {
      constructor() { worker = this; }
      postMessage(data) { messages.push(data); }
    },
    document: {
      querySelector: selector => elements[selector],
      addEventListener(name, handler) { events[name] = handler; },
    },
    addEventListener(name, handler) { events[name] = handler; },
    IntersectionObserver: class {
      constructor(callback) { visible = value => callback([{ isIntersecting: value }]); }
      observe() { visible(true); }
    },
    ResizeObserver: class {
      constructor(callback) { this.observe = callback; }
    },
    requestAnimationFrame(fn) { frames.add(fn); return fn; },
    cancelAnimationFrame(fn) { frames.delete(fn); },
    setTimeout(fn) { timer = fn; return fn; },
    clearTimeout() { timer = null; },
  };
  browser.window = browser;
  vm.createContext(browser);
  for (const script of ["surface.js", "wave.js"]) {
    vm.runInContext(fs.readFileSync(path.join(__dirname, script), "utf8"), browser);
  }
  return { frames, events, messages, visible, tick, play, output, worker, resume: () => timer() };
}

test("scrolling suspends the replay and cannot restart an offscreen or paused replay", () => {
  const demo = replay();
  assert.equal(demo.frames.size, 1);
  demo.events.scroll();
  assert.equal(demo.frames.size, 0);
  demo.resume();
  assert.equal(demo.frames.size, 1);
  demo.events.scroll();
  demo.visible(false);
  demo.resume();
  assert.equal(demo.frames.size, 0);
  demo.visible(true);
  demo.events.scroll();
  demo.play.onclick();
  demo.resume();
  assert.equal(demo.frames.size, 0);
});

test("a busy surface worker receives only the most recent seek", () => {
  const { tick, worker, messages } = replay();
  assert.equal(messages.length, 2); // canvas transfer, initial draw
  for (const i of [25, 80, 160]) {
    tick.value = i;
    tick.oninput();
  }
  assert.equal(messages.length, 2);
  worker.onmessage();
  assert.equal(messages.length, 3);
  assert.ok(Math.abs(messages[2].head - 0.92) < 1e-12);
  worker.onmessage();
  assert.equal(messages.length, 3);
});

test("reduced motion and file previews support seeking without autoplay or a worker", () => {
  const { tick, frames, output, worker } = replay({ reduced: true, file: true });
  assert.equal(worker, undefined);
  assert.equal(frames.size, 0);
  tick.value = 80;
  tick.oninput();
  assert.equal(output.textContent, "09:30:04.000");
});
