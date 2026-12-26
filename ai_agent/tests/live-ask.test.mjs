import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { readReply } from "../public/live-ask.js";
import { checkLabel, describeStats } from "../agent_service/ui/answer.js";

const FAILED = "Couldn't answer that one. Try rewording it or asking something simpler.";
const UNAVAILABLE = "Live questions aren't available right now. The recorded answers still work.";
const LIMITED = "You've asked a lot of questions in a short time. Try again in 10 minutes.";

test("each service outcome becomes one state", () => {
  const answered = { outcome: "answered", data_as_of: "2026-12-26", answer: { answer: "Yes" } };
  assert.deepEqual(readReply(200, answered), { kind: "answered", dataAsOf: "2026-12-26", answer: { answer: "Yes" } });
  const declined = { outcome: "declined", data_as_of: "2026-12-26", reason: "No news here." };
  assert.deepEqual(readReply(200, declined), { kind: "declined", message: "No news here." });
  assert.deepEqual(readReply(200, { outcome: "failed", message: "raw" }), { kind: "failed", message: FAILED });
  assert.deepEqual(readReply(200, { outcome: "unavailable" }), { kind: "unavailable", message: UNAVAILABLE });
});

test("replies the service didn't write still give a plain message", () => {
  // The firewall and Vercel answer with HTML, which arrives here as null.
  assert.deepEqual(readReply(429, null), { kind: "limited", message: LIMITED });
  for (const status of [0, 403, 404, 500, 504]) {
    assert.deepEqual(readReply(status, null), { kind: "unavailable", message: UNAVAILABLE });
  }
  assert.deepEqual(readReply(422, null), { kind: "failed", message: FAILED });
  for (const odd of [null, {}, { outcome: "answered" }, { outcome: "new" }, "text"]) {
    assert.equal(readReply(200, odd).kind, "unavailable");
  }
});

test("the page and the service use the same messages", () => {
  const service = readFileSync(new URL("../hosted/service.py", import.meta.url), "utf8");
  for (const message of [FAILED, UNAVAILABLE]) assert.ok(service.includes(message));
});

test("evidence names the engine that ran the query", () => {
  const stats = { rows_read: 20, bytes_read: 4096, elapsed_ms: 15 };
  assert.match(describeStats(stats), /^Trino read 20 rows/);
  assert.equal(describeStats(stats, "DuckDB"), "DuckDB ran this in 15 ms.");
  assert.equal(checkLabel("sql_planned_by_trino"), "Trino accepted the query plan");
  assert.equal(checkLabel("sql_planned_by_trino", "DuckDB"), "DuckDB accepted the query plan");
});
