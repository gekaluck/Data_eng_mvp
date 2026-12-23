// Run with node --test ai_agent/tests/ask-history.test.mjs
import assert from "node:assert/strict";
import test from "node:test";
import { MAX_SAVED, clearHistory, loadHistory, saveAnswer } from "../agent_service/ui/history.js";

function fakeStorage({ limit = Infinity } = {}) {
  const data = new Map();
  return {
    getItem: (key) => data.get(key) ?? null,
    setItem: (key, value) => {
      if (value.length > limit) throw new Error("QuotaExceededError");
      data.set(key, value);
    },
    removeItem: (key) => data.delete(key),
    data,
  };
}
const entry = (question, answer = "Yes") => ({
  question, seconds: 1.5, askedAt: "2026-12-23T16:00:00.000Z", data: { answer, refusal_reason: null },
});

test("saved answers come back newest first and stop at the cap", () => {
  const storage = fakeStorage();
  for (let i = 0; i < MAX_SAVED + 3; i += 1) assert.equal(saveAnswer(entry(`q${i}`), storage), true);
  const saved = loadHistory(storage);
  assert.equal(saved.length, MAX_SAVED);
  assert.equal(saved[0].question, `q${MAX_SAVED + 2}`);
});

test("corrupt or older data is ignored", () => {
  const storage = fakeStorage();
  saveAnswer(entry("good"), storage);
  const key = [...storage.data.keys()][0];
  for (const bad of ["{oops", "null", '"text"', '{"a":1}']) {
    storage.data.set(key, bad);
    assert.deepEqual(loadHistory(storage), []);
  }
  storage.data.set(key, JSON.stringify([null, { question: "no data" }, entry("good")]));
  assert.deepEqual(loadHistory(storage).map((e) => e.question), ["good"]);
});

test("a full store drops the oldest answers to keep the new one", () => {
  const storage = fakeStorage({ limit: 420 });
  for (const q of ["a", "b", "c", "d"]) saveAnswer(entry(q), storage);
  const saved = loadHistory(storage).map((e) => e.question);
  assert.equal(saved[0], "d");
  assert.ok(saved.length < 4);
});

test("an answer that can't be saved is reported and keeps the earlier ones", () => {
  const storage = fakeStorage({ limit: 200 });
  saveAnswer(entry("small"), storage);
  assert.equal(saveAnswer(entry("big", "x".repeat(500)), storage), false);
  assert.deepEqual(loadHistory(storage).map((e) => e.question), ["small"]);
  assert.equal(saveAnswer(entry("blocked"), null), false);
  assert.deepEqual(loadHistory(null), []);
});

test("clearing removes everything", () => {
  const storage = fakeStorage();
  saveAnswer(entry("a"), storage);
  clearHistory(storage);
  assert.deepEqual(loadHistory(storage), []);
  clearHistory(null);
});
