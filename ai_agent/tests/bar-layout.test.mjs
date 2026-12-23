// Run with node --test ai_agent/tests/bar-layout.test.mjs
import assert from "node:assert/strict";
import test from "node:test";
import { barLayout } from "../agent_service/ui/charts.js";

// Names occupy 0..labelWidth, so every bar and the value beside it must start after that.
const VALUE_ROOM = 50;
const fits = (values, width = 600, labelWidth = 80) => {
  const { zeroX, scale } = barLayout(values, width, labelWidth);
  const tips = values.map((v) => zeroX + v * scale);
  const left = Math.min(zeroX, ...tips);
  const right = Math.max(zeroX, ...tips);
  assert.ok(left - (values.some((v) => v < 0) ? VALUE_ROOM : 0) >= labelWidth, `left ${left}`);
  assert.ok(right + (values.some((v) => v > 0) ? VALUE_ROOM : 0) <= width, `right ${right}`);
};

test("names stay clear on the left for negative, positive and mixed bars", () => {
  fits([-15, -14.9, -10.8]);
  fits([4, 2, 1]);
  fits([11.2, 0.05, -4.1]);
  fits([-15, 3], 280, 180 - 60);
});

test("all-zero bars keep a finite layout", () => {
  const { zeroX, scale } = barLayout([0, 0], 600, 80);
  assert.ok(Number.isFinite(zeroX) && Number.isFinite(scale));
});
