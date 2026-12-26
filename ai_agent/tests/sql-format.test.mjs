// Run with node --test ai_agent/tests/sql-format.test.mjs (Node 22.7+).
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { formatSql } from "../agent_service/ui/format.js";

const lines = (...text) => text.join("\n");

test("clauses, columns and conditions each get a line", () => {
  assert.equal(
    formatSql("SELECT a, sum(b) AS total FROM t LEFT JOIN u ON t.id = u.id WHERE a > 1 AND d BETWEEN 1 AND 2 GROUP BY a, c ORDER BY total DESC LIMIT 5"),
    lines("SELECT", "  a,", "  sum(b) AS total", "FROM t", "LEFT JOIN u ON t.id = u.id",
      "WHERE a > 1", "  AND d BETWEEN 1 AND 2", "GROUP BY a, c", "ORDER BY total DESC", "LIMIT 5"));
});

test("CTEs and subqueries are indented, function arguments stay inline", () => {
  assert.equal(
    formatSql("WITH x AS (SELECT max(d) AS d FROM t), y AS (SELECT 1) SELECT extract(day FROM d), row_number() OVER (PARTITION BY a ORDER BY b) FROM x"),
    lines("WITH x AS (", "  SELECT max(d) AS d", "  FROM t", "),", "y AS (", "  SELECT 1", ")",
      "SELECT", "  extract(day FROM d),", "  row_number() OVER (PARTITION BY a ORDER BY b)", "FROM x"));
});

test("strings, quoted names and comments are left alone", () => {
  assert.equal(formatSql("SELECT 'a,  FROM ''b''' AS \"x  FROM\" -- keep, FROM\nFROM t"),
    lines("SELECT 'a,  FROM ''b''' AS \"x  FROM\" -- keep, FROM", "FROM t"));
  assert.equal(formatSql("SELECT CASE WHEN a = 1 AND b = 2 THEN 1 END FROM t WHERE a = 1 OR (b = 2 AND c = 3)"),
    lines("SELECT CASE WHEN a = 1 AND b = 2 THEN 1 END", "FROM t", "WHERE a = 1", "  OR (b = 2 AND c = 3)"));
});

test("formatting the bundled queries changes whitespace only, and is stable", () => {
  for (const file of ["recordings", "prices"]) {
    const url = new URL(`../agent_service/ui/demo-${file}.json`, import.meta.url);
    for (const { sql } of Object.values(JSON.parse(readFileSync(url)))) {
      const shown = formatSql(sql);
      assert.equal(shown.replace(/\s+/g, ""), sql.replace(/\s+/g, ""));
      assert.equal(formatSql(shown), shown);
      assert.ok(shown.split("\n").length > 3);
    }
  }
});
