import test from "node:test";
import assert from "node:assert/strict";
import { periodCoverage } from "../public/coverage.js";

test("saved coverage uses distinct dates rather than chart order or the requested length", () => {
  const data = {
    window_start: "2026-12-01", anchor_date: "2026-12-14", window_days: 14,
    market_trend: { columns: ["coins", "snapshot_date"], rows: [
      [20, "2026-12-14"], [19, "2026-12-02"], [20, "2026-12-02"],
    ] },
  };
  const coverage = periodCoverage(data);
  assert.equal(coverage.count, 2);
  assert.equal(coverage.first, "2026-12-02");
  assert.equal(coverage.days, 14);
});
