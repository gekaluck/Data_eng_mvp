import test from "node:test";
import assert from "node:assert/strict";
import { steps as localSteps } from "../agent_service/ui/local-tour.js";
import { besideTarget, litArea, phonePanel } from "../agent_service/ui/tour.js";
import { load } from "./packaged-site.mjs";

const { steps: publicSteps } = await load("public-tour.js");
const titles = (steps) => steps.map((step) => step.title);

test("the public tour starts at the question box, and the technical link adds two steps", () => {
  assert.deepEqual(titles(publicSteps(() => {}, false)),
    ["Ask your own question", "See what you can get back", "Compare coins", "See how it’s built"]);
  assert.deepEqual(titles(publicSteps(() => {}, true)),
    ["Ask your own question", "See what you can get back", "Check the SQL", "Compare coins", "Check the dates", "See how it’s built"]);
});

test("the local tour covers Ask, Market and About before its optional steps", () => {
  assert.deepEqual(titles(localSteps(() => {})), ["Ask a question", "Compare coins", "See how it’s built"]);
});

const bounds = { left: 8, top: 70, right: 1272, bottom: 712 };
const size = { width: 328, height: 190 };
const box = (left, top, right, bottom) => ({ left, top, right, bottom });

test("the callout takes the first side with room and never leaves the window", () => {
  const chart = box(320, 80, 1250, 412);
  assert.deepEqual(besideTarget(chart, size, bounds, ["right", "below"]), { left: 320, top: 428 });
  // Near the right edge it slides left instead of clipping.
  assert.equal(besideTarget(box(1100, 100, 1260, 140), size, bounds, ["below"]).left, 944);
  assert.equal(besideTarget(box(300, 80, 1250, 700), size, bounds, ["below", "above", "right"]), null);
});

test("the callout can line up with the bottom of its target", () => {
  const list = box(20, 100, 276, 500);
  assert.equal(besideTarget(list, size, bounds, ["right"], true).top, 310);
  assert.equal(besideTarget(list, size, bounds, ["right"]).top, 100);
});

test("the phone panel moves up only when it covers the target and there is room", () => {
  const phone = { left: 8, top: 64, right: 382, bottom: 836 };
  assert.equal(phonePanel(box(0, 100, 390, 400), size, phone).top, 646);
  assert.equal(phonePanel(box(0, 500, 390, 800), size, phone).top, 64);
  assert.equal(phonePanel(box(0, 200, 390, 800), size, phone).top, 646);
});

test("everything a step mentions stays lit, in one box", () => {
  const boxes = [box(20, 100, 60, 120), box(10, 130, 90, 180)];
  assert.deepEqual(litArea(boxes, 60), { left: 4, top: 94, width: 92, height: 92 });
  // It stops at the pinned header.
  assert.deepEqual(litArea(boxes, 110), { left: 4, top: 110, width: 92, height: 76 });
});

for (const [name, path, key] of [
  ["local", "../agent_service/ui/tour-memory.js", "market-trace.tour.local.v1"],
  ["public", "../public/tour-memory.js", "market-trace.tour.public.v1"],
]) {
  test(`the ${name} page remembers only that the invitation was answered`, async () => {
    const calls = [];
    const store = new Map();
    Object.defineProperty(globalThis, "localStorage", { configurable: true, value: {
      getItem: (k) => { calls.push(["get", k]); return store.get(k) ?? null; },
      setItem: (k, v) => { calls.push(["set", k, v]); store.set(k, v); },
    } });
    const first = await import(`${path}?first`);
    assert.equal(first.tourHandled(), false);
    first.rememberTour();
    assert.deepEqual(calls, [["get", key], ["set", key, "1"]]);
    const reload = await import(`${path}?reload`);
    assert.equal(reload.tourHandled(), true);
  });

  test(`the ${name} page copes with blocked storage`, async () => {
    Object.defineProperty(globalThis, "localStorage", { configurable: true, get() { throw new Error("blocked"); } });
    const blocked = await import(`${path}?blocked`);
    assert.equal(blocked.tourHandled(), false);
    blocked.rememberTour();
    assert.equal(blocked.tourHandled(), true);
  });
}
