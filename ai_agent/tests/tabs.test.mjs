// Run with node --test ai_agent/tests/tabs.test.mjs (Node 22.7+).
import assert from "node:assert/strict";
import test from "node:test";

// Just enough of a page for tabs.js: three views and no tab links.
const node = (id) => ({
  id, isConnected: true, hidden: false, dataset: {}, offsetHeight: 0,
  classList: { toggle() {} }, style: { setProperty() {} }, querySelector: () => node(),
  getBoundingClientRect: () => ({ top: 0 }),
});
const views = ["ask", "market", "about"].map(node);
const page = node("page");
globalThis.document = {
  documentElement: node(), getElementById: () => page, querySelector: () => node(),
  querySelectorAll: (selector) => (selector === ".view" ? views : []),
};
globalThis.window = { addEventListener() {}, scrollY: 0 };
globalThis.getComputedStyle = () => ({ position: "static" });
globalThis.ResizeObserver = class { observe() {} };
globalThis.location = { hash: "" };
const { setUpTabs } = await import("../agent_service/ui/tabs.js");

test("an old Explore link opens Ask on its first example", () => {
  location.hash = "#demo?example=bitcoin";
  const opened = [];
  setUpTabs({ first: "ask", load: (name, params) => opened.push([name, params.get("question")]), filled: () => false });
  assert.deepEqual(opened, [["ask", null]]);
  assert.deepEqual(views.filter((view) => !view.hidden).map((view) => view.id), ["ask"]);
});
