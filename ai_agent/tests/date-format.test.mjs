// Run with node --test ai_agent/tests/date-format.test.mjs (Node 22.7+).
// Every view formats Gold's UTC calendar dates through format.js (D065).
import assert from "node:assert/strict";
import test from "node:test";
import { dateRange, longDate, shortDate } from "../agent_service/ui/format.js";

test("one long form everywhere: month, day, comma, year", () => {
  assert.equal(longDate("2026-12-20"), "Dec 20, 2026");
  assert.equal(shortDate("2026-12-20"), "Dec 20");
});

test("dates are UTC calendar days, never shifted by the reader's time zone", () => {
  // Midnight UTC is still the previous evening in America/Chicago.
  assert.equal(longDate("2026-01-01"), "Jan 1, 2026");
});

test("ranges name the year once when it is shared", () => {
  assert.equal(dateRange("2026-03-15", "2026-03-15"), "Mar 15, 2026");
  assert.equal(dateRange("2026-03-15", "2026-03-18"), "Mar 15 – Mar 18, 2026");
  assert.equal(dateRange("2025-12-30", "2026-01-02"), "Dec 30, 2025 – Jan 2, 2026");
});
