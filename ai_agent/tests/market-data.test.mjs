// Run with node --test ai_agent/tests/market-data.test.mjs (Node 22.7+).
import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import test from "node:test";
import { seriesRuns } from "../agent_service/ui/charts.js";
import {
  assetColor, assetIcon, breakdown, capChange, changeLabel, changes, dayMove, isStable, matchingCoins, periodStart, priceSummary, sortRows, stableParts, totalVolumeChange, volumeChange,
} from "../agent_service/ui/market-data.js";

test("the average breaks for missing values and dates without breaking valid prices", () => {
  const points = [
    { date: "2026-12-01", value: 100, average: 90 },
    { date: "2026-12-02", value: 98, average: null },
    { date: "2026-12-03", value: 94, average: 91 },
    { date: "2026-12-10", value: 96, average: 89 },
    { date: "2026-12-11", value: 103, average: 94 },
  ];
  const runs = (field) => seriesRuns(points, field).map((run) => run.map((p) => p.value));
  assert.deepEqual(runs("value"), [[100, 98, 94], [96, 103]]);
  assert.deepEqual(runs("average"), [[90], [91], [89, 94]]);
  assert.deepEqual(runs("absent"), []);
});

test("volume uses the stored snapshot average and handles null and zero independently", () => {
  const compare = (current, avg) => volumeChange({ volume_usd_24hr: current, wkly_roll_avg_volume: avg });
  assert.equal(compare(125, 100), 25);
  assert.equal(compare(75, 100), -25);
  assert.equal(compare(0, 100), -100);
  assert.equal(compare(25, 25), 0);
  assert.equal(compare(null, 100), null);
  assert.equal(compare(100, null), null);
  assert.equal(compare(100, 0), null);
});

test("individual colors and logos keep the four share groups intact", () => {
  const coins = ["bitcoin", "ethereum", "tether", "usd-coin", "solana", "xrp"]
    .map((coin_id) => ({ coin_id, cap: 1 }));
  const colors = coins.map(assetColor);
  assert.equal(new Set(colors).size, coins.length);
  assert.equal(colors[0], "#ed8611");
  assert.deepEqual(coins.map(assetIcon), ["btc", "eth", "usdt", "usdc", "sol", "xrp"]);
  const { parts } = breakdown(coins, "cap");
  assert.deepEqual(parts.map((part) => part.value), [1, 1, 2, 2]);
  assert.deepEqual(parts.map((part) => part.color), [colors[0], colors[1], "#07857a", "#8397b6"]);
});

test("a new coin gets a consistent color and cannot select a logo via ticker or path", () => {
  const unknown = { coin_id: "new-coin", symbol: "SOL" };
  assert.equal(assetIcon(unknown), null);
  assert.equal(assetIcon({ coin_id: "../sol" }), null);
  assert.equal(assetIcon({ coin_id: "constructor" }), null);
  assert.equal(assetColor(unknown), assetColor({ ...unknown, symbol: "XRP" }));
  assert.notEqual(assetColor(unknown), assetColor({ coin_id: "another-coin" }));
});

test("every mapped coin has a local SVG and a distinct accent", () => {
  const dir = new URL("../agent_service/ui/coins/", import.meta.url);
  const ids = [
    "bitcoin", "ethereum", "tether", "binance-coin", "xrp", "usd-coin", "solana", "tron",
    "dogecoin", "hyperliquid", "cardano", "bitcoin-cash", "unus-sed-leo", "chainlink",
    "monero", "zcash", "wrapped-bitcoin", "lido-finance-wsteth", "steth", "weth", "wrapped-eeth",
    "ethena-usde", "usds", "multi-collateral-dai", "stellar", "canton-network", "sui", "avalanche",
  ];
  const coins = ids.map((coin_id) => ({ coin_id }));
  assert.equal(new Set(coins.map(assetColor)).size, coins.length);
  const files = coins.map((coin) => `${assetIcon(coin)}.svg`);
  assert.deepEqual(files.sort(), readdirSync(dir).filter((name) => name.endsWith(".svg")).sort());
  for (const file of files) {
    const svg = readFileSync(new URL(file, dir), "utf8");
    assert.match(svg, /^<svg\s/);
    assert.doesNotMatch(svg, /<script|<foreignObject|\son\w+=|href="(?!#)|url\((?!#)/i);
  }
});

test("snapshot search combines with stablecoin filtering and leaves the market intact", () => {
  const rows = [
    { coin_id: "solana", name: "Solana", symbol: "SOL" },
    { coin_id: "tether", name: "Tether USDt", symbol: "USDT" },
    { coin_id: "usd-coin", name: "USDC", symbol: "USDC" },
    { coin_id: "unrelated", name: "Other", symbol: "USDT" },
  ];
  assert.deepEqual(matchingCoins(rows, " soL ", false), [rows[0]]);
  assert.deepEqual(matchingCoins(rows, "tether", false), [rows[1]]);
  assert.deepEqual(matchingCoins(rows, "usd-coin", false), [rows[2]]);
  assert.deepEqual(matchingCoins(rows, "USDT", true), [rows[1]]);
  assert.deepEqual(matchingCoins(rows, "", true), [rows[1], rows[2]]);
  assert.deepEqual(matchingCoins(rows, "sol", true), []);
  assert.equal(matchingCoins(rows, "", false).length, 4);
});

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

test("the cap change starts with the window and compares the same coins", () => {
  const trend = [
    { snapshot_date: "a", coins: 19, market_cap_usd: 160, same_coins_latest_cap_usd: 80 },
    { snapshot_date: "b", coins: 20, market_cap_usd: 80, same_coins_latest_cap_usd: 100 },
    { snapshot_date: "c", coins: 20, market_cap_usd: 100, same_coins_latest_cap_usd: 100 },
  ];
  // Starting from the first full day ("b") would say +25% for a window that halved (I45).
  assert.deepEqual(capChange(trend, "c"), { date: "a", coins: 19, delta: -50 });
  assert.equal(capChange(trend.slice(2), "c"), null);
  assert.equal(capChange([], "c"), null);
  assert.equal(capChange([{ snapshot_date: "a", coins: 1, market_cap_usd: 5, same_coins_latest_cap_usd: null }], "c"), null);
});

test("a coin period includes the anchor day and crosses months and years", () => {
  assert.equal(periodStart("2026-12-21", 14), "2026-12-08");
  assert.equal(periodStart("2026-12-21", 60), "2026-10-23");
  assert.equal(periodStart("2027-01-05", 14), "2026-12-23");
});

test("a coin's change runs from the first price in the period", () => {
  const points = [{ date: "a", value: 80 }, { date: "b", value: 50 }, { date: "c", value: 100 }];
  assert.deepEqual(priceSummary(points), { since: "a", change: 25, low: 50, high: 100 });
  assert.equal(priceSummary(points.slice(2)).change, null);
});

test("sorting coins keeps missing values last in both directions", () => {
  const rows = [{ n: "b", v: 2 }, { n: "x", v: null }, { n: "a", v: -1 }, { n: "c", v: 5 }, { n: "y" }];
  const names = (value, descending) => sortRows(rows, value, descending).map((r) => r.n).join("");
  assert.equal(names((r) => r.v, true), "cbaxy");
  assert.equal(names((r) => r.v, false), "abcxy");
  assert.equal(names((r) => r.n, false), "abcxy");
  assert.equal(rows[0].n, "b", "the original order is left alone");
});

test("the day's move weighs each coin by its cap the day before", () => {
  // 100 -> 50 and 100 -> 150: the caps cancel out, though an average weighted by today's cap would not.
  const even = dayMove([
    { market_cap_usd: 50, price_change_pct: -50 }, { market_cap_usd: 150, price_change_pct: 50 },
  ]);
  assert.ok(Math.abs(even.delta) < 1e-9);
  assert.deepEqual([even.up, even.flat, even.down, even.count], [1, 0, 1, 2]);
  // No previous day after a gap: the coin is left out rather than counted as flat.
  const gap = dayMove([
    { market_cap_usd: 110, price_change_pct: 10 }, { market_cap_usd: 900, price_change_pct: null },
  ]);
  assert.ok(Math.abs(gap.delta - 10) < 1e-9);
  assert.equal(gap.count, 1);
  assert.equal(dayMove([{ market_cap_usd: 900, price_change_pct: null }]), null);
});

test("total volume is compared with the averages of the same coins", () => {
  const rows = [
    { volume_usd_24hr: 80, wkly_roll_avg_volume: 100 }, { volume_usd_24hr: 40, wkly_roll_avg_volume: 100 },
    { volume_usd_24hr: 500, wkly_roll_avg_volume: null }, { volume_usd_24hr: null, wkly_roll_avg_volume: 70 },
  ];
  const result = totalVolumeChange(rows);
  assert.deepEqual([result.current, result.average, result.count], [120, 200, 2]);
  assert.ok(Math.abs(result.delta + 40) < 1e-9);
  assert.equal(totalVolumeChange([{ volume_usd_24hr: 5, wkly_roll_avg_volume: 0 }]), null);
});

test("stablecoins are split by cap, largest first, without missing caps", () => {
  const parts = stableParts([
    { coin_id: "bitcoin", symbol: "BTC", market_cap_usd: 1000 },
    { coin_id: "usd-coin", symbol: "USDC", market_cap_usd: 25 },
    { coin_id: "tether", symbol: "USDT", market_cap_usd: 75 },
    { coin_id: "usds", symbol: "USDS", market_cap_usd: null },
  ]);
  assert.deepEqual(parts.map((p) => [p.label, p.share]), [["USDT", 75], ["USDC", 25]]);
});
