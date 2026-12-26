import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { priceStudy, rankCount } from "../agent_service/ui/demo-data.js";
import { seriesRuns } from "../agent_service/ui/charts.js";

const load = name => JSON.parse(readFileSync(new URL(`../agent_service/ui/demo-${name}.json`, import.meta.url)));
const prices = load("prices");
const recordings = load("recordings");

test("each asset starts at zero and uses its own price as the denominator", () => {
  const { points, answer, figures } = priceStudy("compare", {
    rows: [["2026-10-25", 100, 2000], ["2026-12-24", 95, 1600]],
  });
  assert.deepEqual([points[0].value, points[0].average], [0, 0]);
  assert.deepEqual(figures.map(f => [f.label, f.value]), [["ETH", "-5.00%"], ["BTC", "-20.00%"]]);
  assert.match(answer, /ETH outperformed BTC by 15.00 percentage points/);
  assert.equal(seriesRuns(points, "value").length, 2);
});

test("a missing BTC price stays a gap in both comparative lines", () => {
  const rows = structuredClone(prices.compare.rows);
  rows[2][2] = null;
  const { points } = priceStudy("compare", { rows });
  for (const field of ["value", "average"]) {
    assert.ok(seriesRuns(points, field).length >= 2);
    assert.ok(points.every(p => p.date !== rows[2][0]));
  }
});

test("SOL reports the actual observed extremes and dates", () => {
  const study = priceStudy("solana", {
    rows: [["2026-11-24", 100], ["2026-12-01", 80], ["2026-12-24", 90]],
  });
  assert.equal(study.journey.change.value, "-10.00%");
  assert.match(study.answer, /\$80.00 on Dec 1 to \$100.00 on Nov 24/);
  assert.match(study.note, /3 of 31/);
});

test("Bitcoin keeps the price on a missing-volume day and reports the observed peak", () => {
  const study = priceStudy("bitcoin", { rows: [
    ["2026-11-09", 100, 0], ["2026-12-03", 85, null], ["2026-12-24", 80, 8e9],
  ] });
  assert.deepEqual(study.points.map(p => p.volume), [0, null, 8e9]);
  assert.equal(study.points[1].value, 85);
  assert.match(study.answer, /\$8.0B on Dec 24/);
  assert.match(study.note, /3 of 46 dates have prices and 2 have volume/);
  assert.match(study.note, /On Dec 3, Bitcoin’s price was available/);
  assert.deepEqual(study.journey, {
    from: { label: "Nov 9, 2026", value: "$100.00" },
    to: { label: "Dec 24, 2026", value: "$80.00" },
    change: { label: "45-day change", value: "-20.00%", tone: "loss" },
  });
  // The sentence adds to the figures above it instead of repeating them (D088).
  assert.doesNotMatch(study.answer, /\$100.00|-20.00%/);
});

test("the saved chart and both counting trials have supporting rows", () => {
  const { drops, count21, count22 } = recordings;
  assert.equal(drops.view.kind, "bar");
  assert.equal(drops.rows.length, 7);
  for (const [, , start, end, change] of drops.rows) {
    assert.ok(Math.abs(100 * (end / start - 1) - change) < 1e-9);
  }
  for (const [recording, count] of [[count21, 7], [count22, 6]]) {
    assert.equal(recording.rows.filter(([, a, b]) => a === b).length, count);
    assert.ok(recording.answer.includes(`${count} kept the same rank`));
  }
  for (const recording of Object.values(recordings)) {
    assert.match(recording.sql, /gold\.crypto_dbt\./);
    assert.doesNotMatch(JSON.stringify(recording), /request_id|model_id|trace_id|api_key|access_token/i);
  }
});

test("the volume caption follows the data instead of naming a fixed day", () => {
  const note = rows => priceStudy("bitcoin", { rows }).note;
  assert.doesNotMatch(note([["2026-11-09", 100, 5], ["2026-12-24", 80, 8]]), /dash|missing/);
  assert.match(note([["2026-11-09", 100, null], ["2026-11-10", 90, null], ["2026-12-24", 80, 8]]), /each of the 2 days/);
});

test("the counting example leads with a count and denominator from its rows", () => {
  assert.equal(rankCount(recordings.count21).figure.value, "7 of 19");
  assert.equal(rankCount(recordings.count22).figure.value, "6 of 19");
});
