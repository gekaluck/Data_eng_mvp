// Run with node --test ai_agent/tests/chart-draw.test.mjs (Node 22.7+).
import assert from "node:assert/strict";
import test from "node:test";
import { divergingBars, lineChart } from "../agent_service/ui/charts.js";

// Just enough of a page to run the drawing code and the handlers it attaches.
function fakeNode(tag) {
  const node = {
    tag, children: [], attributes: {}, handlers: {}, dataset: {}, style: {}, hidden: false,
    clientWidth: 600, offsetWidth: 100, offsetHeight: 40, textContent: "",
    classList: { add() {}, remove() {}, toggle() {} },
    setAttribute(name, value) { node.attributes[name] = String(value); },
    addEventListener(name, handler) { node.handlers[name] = handler; },
    append(...items) { node.children.push(...items); },
    appendChild(item) { node.children.push(item); return item; },
    replaceChildren(...items) { node.children = items; },
    getBoundingClientRect: () => ({ left: 0, top: 0, width: 600, height: 200 }),
    getBBox: () => ({ x: 0, y: 0, width: 10, height: 10 }),
    getComputedTextLength: () => 10,
  };
  return node;
}
globalThis.document = { createElement: fakeNode, createElementNS: (_, tag) => fakeNode(tag) };
const all = (node) => [node, ...node.children.filter((c) => c?.children).flatMap(all)];

test("a line chart draws, and its readout opens and closes", () => {
  const box = fakeNode("div");
  const points = [["2026-12-22", 10], ["2026-12-23", 12], ["2026-12-24", 11]].map(([date, value]) => ({ date, value }));
  lineChart(box, { points, domain: ["2026-12-22", "2026-12-24"], format: String, label: "Price" });
  const tip = all(box).find((node) => node.className === "chart-tip");
  assert.equal(tip.hidden, true);
  box.onfocus();
  assert.equal(tip.hidden, false);
  box.onblur();
  assert.equal(tip.hidden, true);
});

test("a bar chart draws, and its readouts open and close", () => {
  const box = fakeNode("div");
  divergingBars(box, { items: [{ key: "a", label: "A", value: -3 }, { key: "b", label: "B", value: -1 }], format: String, label: "Drops" });
  const bars = all(box).filter((node) => node.handlers.blur);
  assert.equal(bars.length, 2);
  for (const bar of bars) { bar.handlers.focus({}); bar.handlers.blur({}); }
});
