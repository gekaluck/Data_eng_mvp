// Run with node --test ai_agent/tests/example-cards.test.mjs (Node 22.7+).
import assert from "node:assert/strict";
import { copyFileSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test, { after } from "node:test";
import { pathToFileURL } from "node:url";

// The packaged site puts these files in one folder, so load them the same way.
const site = mkdtempSync(join(tmpdir(), "example-cards-"));
after(() => rmSync(site, { recursive: true, force: true }));
writeFileSync(join(site, "package.json"), '{"type":"module"}');
for (const file of ["public/example-cards.js", ...["dom", "format", "results", "charts"].map((n) => `agent_service/ui/${n}.js`)]) {
  copyFileSync(new URL(`../${file}`, import.meta.url), join(site, file.split("/").at(-1)));
}
const { CARDS, answerLabel, cardPicture, shownCards } = await import(pathToFileURL(join(site, "example-cards.js")));

const saved = JSON.parse(readFileSync(new URL("../public/ask-recordings.json", import.meta.url), "utf8"));
const values = (key, column) => {
  const { result_columns, result_rows } = saved[key].data;
  return result_rows.map((row) => row[result_columns.indexOf(column)]);
};

test("the Bitcoin card draws the 14 prices in the answer", () => {
  const picture = cardPicture(saved.bitcoin.data);
  assert.equal(picture.kind, "line");
  assert.equal(picture.values.length, 14);
  assert.deepEqual(picture.values, values("bitcoin", "price_usd"));
});

test("a ranking draws bars from its own rows, largest coins and rank moves alike", () => {
  assert.deepEqual(cardPicture(saved.caps.data), { kind: "bars", values: values("caps", "market_cap_usd") });
  assert.deepEqual(cardPicture(saved.ranks.data), { kind: "bars", values: values("ranks", "rank_improvement_30d").slice(0, 6) });
});

test("a one-row answer shows its figures", () => {
  assert.equal(cardPicture(saved.solana.data).kind, "figures");
});

test("drops are drawn by size, and an unusable value falls back to figures", () => {
  const data = (rows) => ({
    result_columns: ["name", "price_change_pct"], result_rows: rows,
    result_view: { kind: "table", columns: ["name", "price_change_pct"], x: null, y: null },
  });
  assert.deepEqual(cardPicture(data([["Monero", -26], ["Bitcoin", "-15.3"]])), { kind: "bars", values: [26, 15.3] });
  assert.equal(cardPicture(data([["Monero", -26], ["Bitcoin", null]])).kind, "figures");
});

test("dates that repeat are not joined into one line", () => {
  const data = {
    result_columns: ["snapshot_date", "price_usd"], result_rows: [["2026-12-24", 1], ["2026-12-24", 2]],
    result_view: { kind: "line", x: "snapshot_date", y: "price_usd", columns: ["snapshot_date", "price_usd"] },
  };
  assert.notEqual(cardPicture(data).kind, "line");
});

test("cards keep their order and leave out an example without a recording", () => {
  assert.deepEqual(CARDS.map((card) => card.id), ["bitcoin", "compare", "drops", "ranks", "caps", "solana"]);
  const { bitcoin, solana } = saved;
  assert.deepEqual(shownCards({ solana, bitcoin }).map((card) => card.id), ["bitcoin", "solana"]);
});

test("every answer says what it is", () => {
  assert.equal(answerLabel({ recorded: "2026-12-24" }), "Example, recorded Dec 24, 2026");
  assert.equal(answerLabel({ recorded: "2026-12-24", seconds: 9.25 }), "Example, recorded Dec 24, 2026 and answered in 9.3 s");
  assert.equal(answerLabel({ dataAsOf: "2026-12-27" }), "Live answer, data as of Dec 27, 2026");
});
