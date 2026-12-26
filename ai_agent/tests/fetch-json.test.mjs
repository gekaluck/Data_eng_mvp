import test from "node:test";
import assert from "node:assert/strict";
import { fetchJson } from "../agent_service/ui/dom.js";

test("a dropped connection gets a sentence, not the browser's own error", async () => {
  globalThis.fetch = async () => { throw new TypeError("Failed to fetch"); };
  await assert.rejects(fetchJson("x"), { message: "The service can’t be reached." });
});
