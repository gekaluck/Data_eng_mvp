// Run with node --test ai_agent/tests/about.test.mjs
import assert from "node:assert/strict";
import test from "node:test";
import { coverageFacts } from "../agent_service/ui/about-facts.js";

const run = (kind, start, end, days) => ({ kind, start, end, days });

test("coverage facts count days with data and find the longest gap", () => {
  const facts = coverageFacts({
    first_date: "2026-01-14", latest_date: "2026-12-23",
    runs: [run("reduced", "2026-01-14", "2026-03-14", 60), run("missing", "2026-03-15", "2026-03-18", 4),
      run("missing", "2026-04-08", "2026-07-03", 87), run("complete", "2026-07-09", "2026-12-23", 168)],
  });
  assert.deepEqual(facts, {
    withData: 228, total: 319, first: "2026-01-14", latest: "2026-12-23",
    gap: { days: 87, start: "2026-04-08", end: "2026-07-03" },
  });
});

test("no gap and no data are both handled", () => {
  const whole = coverageFacts({ first_date: "2026-01-01", latest_date: "2026-01-02",
    runs: [run("complete", "2026-01-01", "2026-01-02", 2)] });
  assert.equal(whole.gap, null);
  assert.equal(coverageFacts({ first_date: null, latest_date: null, runs: [] }), null);
});
