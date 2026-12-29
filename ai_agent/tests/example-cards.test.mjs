// Run with node --test ai_agent/tests/example-cards.test.mjs (Node 22.7+).
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { load } from "./packaged-site.mjs";

const { CARDS, answerLabel, cardPicture, priceFigures, shownCards } = await load("example-cards.js");
const saved = JSON.parse(readFileSync(new URL("../public/ask-recordings.json", import.meta.url), "utf8"));
const values = (key, column) => {
  const { result_columns, result_rows } = saved[key].data;
  return result_rows.map((row) => row[result_columns.indexOf(column)]);
};

test("the Bitcoin card draws its 14 prices and says how far they moved", () => {
  const picture = cardPicture(saved.bitcoin.data);
  assert.equal(picture.kind, "line");
  assert.deepEqual(picture.values, values("bitcoin", "price_usd"));
  assert.equal(picture.headline, "+1.52%");
  assert.equal(picture.note, "to $46,975");
  assert.equal(picture.tone, "gain");
});

test("the saved Bitcoin headline uses chronological endpoints and matches its card", () => {
  const data = structuredClone(saved.bitcoin.data);
  data.result_rows.reverse();
  assert.deepEqual(priceFigures(data).map(f => f.value), ["$46,273", "$46,975", "+1.52%"]);
  assert.deepEqual(priceFigures(saved.stablecoins.data), []);
  assert.deepEqual(priceFigures({ ...data, result_truncated: true }), []);
  data.result_rows[0][data.result_columns.indexOf("price_usd")] = null;
  assert.deepEqual(priceFigures(data), []);
});

test("a share over time leads with where it ended", () => {
  const rows = [["2026-12-26", 14.855], ["2026-10-27", 10.2969], ["2026-11-20", "12.4"]];
  const picture = cardPicture({
    result_columns: ["snapshot_date", "stablecoin_share_pct"], result_rows: rows,
    result_view: { kind: "line", x: "snapshot_date", y: "stablecoin_share_pct", columns: [] },
  });
  assert.deepEqual(picture.values, [10.2969, 12.4, 14.855]); // in date order
  assert.equal(picture.headline, "14.9%");
  assert.equal(picture.note, "from 10.3%");
  assert.equal(picture.tone, "share");
});

test("a ranking names up to four coins with their own values", () => {
  assert.deepEqual(cardPicture(saved.caps.data).rows.map((r) => [r.label, r.value]), [
    ["BTC", "$945.6B"], ["ETH", "$186.6B"], ["USDT", "$169.8B"], ["USDC", "$68.8B"]]);
  assert.deepEqual(cardPicture(saved.ranks.data).rows.map((r) => [r.label, r.value, r.tone]), [
    ["USDS", "↑ 4", "gain"], ["LEO", "↑ 2", "gain"], ["USDC", "↑ 1", "gain"], ["HYPE", "↑ 1", "gain"]]);
  const drops = cardPicture(saved.drops.data).rows;
  assert.deepEqual(drops.map((r) => r.label), ["XMR", "DOGE", "SOL", "WBTC"]);
  assert.equal(drops[0].value, "−26.0%");
  assert.equal(drops[0].size, 1);
});

test("a gain and a drop can share a picture because each is labelled", () => {
  const picture = cardPicture(moves([["Bitcoin", "BTC", -10], ["Ethereum", "ETH", "5"]]));
  assert.deepEqual(picture.rows, [
    { label: "BTC", value: "−10.0%", size: 1, tone: "loss" },
    { label: "ETH", value: "+5.00%", size: 0.5, tone: "gain" },
  ]);
});

test("an unusable value falls back to figures", () => {
  assert.equal(cardPicture(moves([["Monero", "XMR", -26], ["Bitcoin", "BTC", null]])).kind, "figures");
});

const moves = (rows) => ({
  result_columns: ["name", "symbol", "price_change_pct"], result_rows: rows,
  result_view: { kind: "table", columns: ["name", "price_change_pct"], x: null, y: null },
});

test("dates that repeat are not joined into one line", () => {
  const data = {
    result_columns: ["snapshot_date", "price_usd"], result_rows: [["2026-12-24", 1], ["2026-12-24", 2]],
    result_view: { kind: "line", x: "snapshot_date", y: "price_usd", columns: ["snapshot_date", "price_usd"] },
  };
  assert.notEqual(cardPicture(data).kind, "line");
});

test("cards keep their order and leave out an example without a recording", () => {
  assert.deepEqual(CARDS.map((card) => card.id), ["bitcoin", "compare", "drops", "ranks", "caps", "stablecoins"]);
  const { bitcoin, caps } = saved;
  assert.deepEqual(shownCards({ caps, bitcoin }).map((card) => card.id), ["bitcoin", "caps"]);
});

test("every answer says what it is", () => {
  assert.equal(answerLabel({ recorded: "2026-12-24" }), "Recorded AI answer · Dec 24, 2026");
  assert.equal(answerLabel({ dataAsOf: "2026-12-27" }), "Live AI answer · data as of Dec 27, 2026");
});

test("a missing date breaks the sparkline and preserves isolated days at calendar spacing", () => {
  const data = structuredClone(saved.bitcoin.data);
  data.result_rows.splice(1, 5);
  data.result_rows.reverse();
  const { runs, headline } = cardPicture(data);
  assert.deepEqual(runs.map(run => run.length), [1, 8]);
  assert.equal(runs[1][0].day - runs[0][0].day, 6);
  assert.equal(headline, "+1.52%");
  assert.equal(cardPicture(saved.stablecoins.data).runs.length, 1);
});
