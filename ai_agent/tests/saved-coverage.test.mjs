import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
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

test("every trend in the saved demo reports dates within its window", () => {
  const file = new URL("../public/market-snapshot.json", import.meta.url);
  const { anchor_date, windows } = JSON.parse(readFileSync(file));
  for (const days of [14, 60, 180]) {
    const window = windows[days];
    const coverage = periodCoverage({ ...window, anchor_date, window_days: days });
    assert.ok(coverage.count > 0 && coverage.count <= days);
    const index = window.market_trend.columns.indexOf("snapshot_date");
    for (const row of window.market_trend.rows) {
      assert.ok(row[index] >= window.window_start && row[index] <= anchor_date);
    }
  }
});
