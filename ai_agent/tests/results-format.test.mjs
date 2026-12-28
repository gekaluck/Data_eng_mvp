// Run with node --test ai_agent/tests/results-format.test.mjs (Node 22.7+).
import assert from "node:assert/strict";
import test from "node:test";
import { columnFormat, resultTable, volumeColumn } from "../agent_service/ui/results.js";

const shown = (name, values) => values.map(columnFormat(name, values));

test("a ranking shares its date and pairs each coin with its visible symbol", () => {
  const columns = ["snapshot_date", "symbol", "coin_name", "current_mc_rank", "rank_improvement_30d"];
  const rows = [["2026-12-24", "USDS", "USDS", 14, 4], ["2026-12-24", "BTC", "Bitcoin", 1, 0]];
  const table = resultTable(columns, rows, [...columns.slice(1), "snapshot_date"]);
  assert.equal(table.caption, "Market cap ranks on Dec 24, 2026");
  assert.deepEqual(table.columns.map(c => c.label), ["Coin", "Rank", "30d change"]);
  assert.deepEqual(rows.map(table.columns[1].value), ["14", "1"]);
  assert.deepEqual(rows.map(table.columns[2].value), ["+4", "0"]);
});

test("different or missing dates stay in the rows and hidden fields stay hidden", () => {
  const columns = ["snapshot_date", "symbol", "coin_name", "current_mc_rank"];
  const rows = [["2026-12-24", "BTC", "Bitcoin", 1], ["2026-12-23", "BTC", "Bitcoin", 1]];
  for (const date of ["2026-12-23", null]) {
    rows[1][0] = date;
    const table = resultTable(columns, rows, ["snapshot_date", "symbol", "current_mc_rank"]);
    assert.equal(table.caption, null);
    assert.deepEqual(table.columns.map(c => c.value(rows[1])), [date ?? "n/a", "BTC", "1"]);
  }
});

test("a price line can use its own visible 24h volume, including zero and gaps", () => {
  const names = ["snapshot_date", "btc_price_usd", "btc_volume_usd_24hr"];
  const rows = [["2026-12-03", "100", null], ["2026-12-04", "92", "0"]];
  assert.equal(volumeColumn(names, rows, { y: names[1], columns: names }), 2);
  assert.equal(volumeColumn(names, rows, { y: names[1], columns: names.slice(0, 2) }), -1);
  assert.equal(volumeColumn(names, rows, { y: "eth_price_usd" }), -1);
  assert.equal(volumeColumn(names, rows, { y: "btc_price_change_pct" }), -1);
  const gold = ["snapshot_date", "price_usd", "volume_usd_24hr"];
  assert.equal(volumeColumn(gold, rows, { y: "price_usd" }), 2);
  for (const invalid of [null, -1, "unknown", "1e999"]) {
    assert.equal(volumeColumn(gold, [["2026-12-03", 5, invalid]], { y: "price_usd" }), -1);
  }
});

test("ranks and counts are plain numbers even when the name mentions price or volume", () => {
  assert.deepEqual(shown("price_change_rank", [1, 2]), ["1", "2"]);
  assert.deepEqual(shown("volume_row_count", [1500, 20]), ["1,500", "20"]);
  assert.deepEqual(shown("coin_rank", [3]), ["3"]);
  assert.deepEqual(shown("mc_rank_diff_14d", [-2, 5]), ["-2", "5"]);
  assert.deepEqual(shown("expected_asset_count", ["20"]), ["20"]);
});

test("money and percentages keep their units", () => {
  assert.deepEqual(shown("price_usd", [64123.8]), ["$64,124"]);
  assert.deepEqual(shown("market_cap_usd", [1.22e12]), ["$1.22T"]);
  assert.deepEqual(shown("volume_usd_24hr", [4.5e10]), ["$45.0B"]);
  assert.deepEqual(shown("price_change_pct", [-26]), ["\u221226.0%"]);
  // A coverage percentage is a real percent, not a count.
  assert.deepEqual(shown("volume_coverage_pct", [95]), ["+95.0%"]);
});

test("words containing rank or count are not mistaken for them", () => {
  assert.deepEqual(shown("discount_price_usd", [2]), ["$2.00"]);
});

test("a coin's symbol joins its name whichever name the query gives the coin", () => {
  const columns = ["name", "symbol", "price_usd"];
  const table = resultTable(columns, [["Monero", "XMR", 267.4]], columns);
  assert.deepEqual(table.columns.map(c => c.label), ["Coin", "Price (USD)"]);
  assert.equal(table.columns[0].className, "result-coin");
});

test("a share is a level, so only a change in it has a sign", () => {
  assert.equal(columnFormat("stablecoin_share_pct", [15.0125])(15.0125), "15.01%");
  assert.equal(columnFormat("stablecoin_share_pct", [null, 9])(null), "n/a");
  assert.equal(columnFormat("share_change_pct", [4.8])(4.8), "+4.80%");
});
