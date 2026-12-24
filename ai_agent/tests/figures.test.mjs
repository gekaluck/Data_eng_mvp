// Run with node --test ai_agent/tests/figures.test.mjs (Node 22.7+).
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { figureParts } from "../agent_service/ui/format.js";
import { headlineFigures } from "../agent_service/ui/results.js";

const figures = (text) => figureParts(text).filter((p) => p.kind === "figure").map((p) => [p.text, p.tone]);

test("prices, percentages and rank moves are picked out of a sentence", () => {
  assert.deepEqual(figures("Down about 15.02% from $714.99 to $1,607.60. Cap was $1.74T, or $2.1 billion more."), [
    ["15.02%", "loss"], ["$714.99", null], ["$1,607.60", null], ["$1.74T", null], ["$2.1 billion", null],
  ]);
  assert.deepEqual(figures("LEO rose the most (+5 places) and Monero fell the most (-4 places)."),
    [["+5 places", "gain"], ["-4 places", "loss"]]);
  assert.deepEqual(figures("ETH returned -5.00%, ahead by 15.00 percentage points."),
    [["-5.00%", "loss"], ["15.00 percentage points", null]]);
});

test("a figure has a direction only when the text gives one right before it", () => {
  assert.deepEqual(figures("Coverage was 95%."), [["95%", null]]);
  assert.deepEqual(figures("Its share went down to 12%."), [["12%", null]]);
  assert.deepEqual(figures("It is up 1.84% and rose by roughly 2%."), [["1.84%", "gain"], ["2%", "gain"]]);
  // The hyphen in a range is not a minus sign.
  assert.deepEqual(figures("Between 5-10% of coins"), [["10%", null]]);
});

test("dates stay whole and other numbers stay plain", () => {
  assert.deepEqual(figureParts("On 2026-12-03, 19 coins."), [
    { text: "On ", kind: null, tone: null },
    { text: "2026-12-03", kind: "date", tone: null },
    { text: ", 19 coins.", kind: null, tone: null },
  ]);
});

test("splitting never changes the words of a recorded answer", () => {
  const url = new URL("../agent_service/ui/demo-recordings.json", import.meta.url);
  for (const { answer } of Object.values(JSON.parse(readFileSync(url)))) {
    assert.equal(figureParts(answer).map((p) => p.text).join(""), answer);
  }
});

test("a one-row answer leads with its own values, not text parsed from the answer", () => {
  assert.deepEqual(
    headlineFigures(["snapshot_date", "name", "price_usd", "price_change_pct", "market_cap_usd"],
      [["2026-12-23", "Bitcoin", "87412.55", "1.84", "1741000000000"]]),
    [
      { label: "Price", value: "$87,412.55", tone: null },
      { label: "Price change", value: "+1.84%", tone: "gain" },
      { label: "Market cap", value: "$1.74T", tone: null },
    ]);
});

test("the starting value never leads, and a share or coverage has no sign", () => {
  const row = headlineFigures(["start_price_usd", "end_price_usd", "volume_coverage_pct"], [[100, 0.05412, 95]]);
  assert.deepEqual(row.map((f) => [f.label, f.value, f.tone]), [
    ["End price", "$0.05412", null], ["Start price", "$100.00", null], ["Volume coverage", "95.00%", null],
  ]);
});

test("ids, flags, nulls and multi-row results give no headline figures", () => {
  assert.deepEqual(headlineFigures(["coin_id", "held_flag", "price_usd"], [[7, 1, null]]), []);
  assert.deepEqual(headlineFigures(["price_usd"], [[1], [2]]), []);
  // The model's chosen columns win over the full row.
  assert.deepEqual(headlineFigures(["price_usd", "coin_rank"], [[1, 3]], { columns: ["coin_rank"] }),
    [{ label: "Coin rank", value: "3", tone: null }]);
});

test("the 7-snapshot averages get readable labels", () => {
  const figures = headlineFigures(["wkly_roll_avg_price", "roll_avg_volume_7_snapshots"], [[58.6199, 2035588775.2]]);
  assert.deepEqual(figures.map((figure) => figure.label), ["7-snapshot average price", "7-snapshot average volume"]);
});
