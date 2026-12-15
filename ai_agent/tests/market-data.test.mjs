// Run with node --test ai_agent/tests/market-data.test.mjs (Node 22.7+).
import assert from "node:assert/strict";
import test from "node:test";
import { breakdown, capComparison, changeLabel, changes, isStable } from "../agent_service/ui/market-data.js";

test("stable labels use coin IDs, independent of ticker, price and peg", () => {
  for (const coin_id of ["tether", "usd-coin", "usds", "ethena-usde"]) {
    assert.equal(isStable({ coin_id, price_usd: 0.85 }), true);
  }
  assert.equal(isStable({ coin_id: "unknown", symbol: "USDC", price_usd: 1 }), false);
});

test("shares partition reported values exactly once, including valid zeros", () => {
  const rows = [
    { coin_id: "bitcoin", cap: 4, volume: null },
    { coin_id: "ethereum", cap: 2, volume: 0 },
    { coin_id: "usd-coin", cap: 1, volume: 2 },
    { coin_id: "tether", cap: 2, volume: 3 },
    { coin_id: "wrapped-bitcoin", cap: 1, volume: 1 },
  ];
  const cap = breakdown(rows, "cap");
  assert.equal(cap.total, 10);
  assert.deepEqual(cap.parts.map((p) => p.value), [4, 2, 3, 1]);
  const volume = breakdown(rows, "volume");
  assert.equal(volume.count, 4);
  assert.equal(volume.stableValue, 5);
  assert.equal(volume.total, 6);
  assert.equal(breakdown(rows, "missing").total, null);
  assert.equal(breakdown([{ volume: 0 }], "volume").total, 0);
});

test("breadth excludes missing comparisons and single observations, preserving real zeros", () => {
  const change = {
    columns: ["first_date", "last_date", "change_pct"],
    rows: [["a", "b", -5], ["a", "b", 0], ["b", "b", 0], ["a", "b", null], ["a", "b", 4]],
  };
  assert.deepEqual(changes({ change }, []).map((m) => m.change), [4, 0, -5]);
  const latest = [null, 0, 1].map((price_change_pct) => ({ price_change_pct }));
  assert.deepEqual(changes({ change: null }, latest).map((m) => m.change), [1, 0]);
  assert.equal(changeLabel(-0.001), "−0.001%");
  assert.equal(changeLabel(0.001), "+0.001%");
  assert.equal(changeLabel(0.00001), "↑ <0.0001%");
  assert.equal(changeLabel(0), "0.00%");
  assert.equal(changeLabel(null), "n/a");
});

test("the cap baseline is the first comparable day before the anchor", () => {
  const trend = [
    { snapshot_date: "a", coins: 19, market_cap_usd: 60 },
    { snapshot_date: "b", coins: 20, market_cap_usd: 80 },
    { snapshot_date: "c", coins: 20, market_cap_usd: 100 },
  ];
  assert.deepEqual(capComparison(trend, 20, 100, "c"), { date: "b", delta: 25 });
  assert.equal(capComparison(trend, 21, 100, "c"), null);
  assert.equal(capComparison(trend.slice(2), 20, 100, "c"), null);
});
