// One Ask answer: figures, text, evidence, then the chart or table. Shared by the local Ask
// page and the public one, which replays recorded answers (D084).
//
// Text goes in with textContent and is never parsed as HTML.

import { el, figureText, sqlBlock } from "./dom.js";
import { renderHeadline, renderResult } from "./results.js";

// A service failure is an outage, not a verdict on the question, so it gets its own
// heading and a retry instead of "Not answered" (D065).
const FAILURE_TITLES = {
  model: "The model service failed",
  data: "The data service is unreachable",
  agent: "The agent hit an error",
};

// asked: { note, request, engine }. "note" is the line saying when it was asked and how long it took.
// "request" names the model and request, for matching an answer to its trace; the public
// page has none. "engine" is what ran the SQL: DuckDB for live answers on the public site.
export function renderEnvelope(container, data, asked, retry) {
  if (data.answer) {
    container.classList.add("answered");
    renderHeadline(container, data);
    container.append(figureText("answer", data.answer));
    if (data.result_truncated) {
      const count = (data.result_rows || []).length;
      container.appendChild(el("p", "partial-result", `Partial result. Only the first ${plural(count, "row")} shown.`));
    }
    if (asked.showEvidence !== false) container.appendChild(renderEvidence(data, asked.request, asked.engine));
    renderResult(container, data);
    container.appendChild(el("p", "meta", asked.note));
    return;
  } else if (data.service_failure) {
    const failure = data.service_failure;
    renderError(container, failure.message, retry, {
      title: FAILURE_TITLES[failure.service] || "Something went wrong",
      raw: data.refusal_reason,
    });
  } else {
    container.classList.add("refused");
    container.appendChild(el("p", "refusal-title", "Not answered"));
    container.appendChild(el("p", "refusal-reason", data.refusal_reason));
  }

  container.appendChild(el("p", "meta", asked.note));
  container.appendChild(renderEvidence(data, asked.request, asked.engine));
}

export function renderError(container, message, retry, { title = "Something went wrong", raw, again: label = "Try again" } = {}) {
  container.classList.add("failed");
  container.appendChild(el("p", "refusal-title", title));
  container.appendChild(el("p", "refusal-reason", message));
  if (raw && raw !== message) {
    // The unedited error is still one click away, for debugging and bug reports.
    const details = el("details", "raw-error");
    details.appendChild(el("summary", null, "Technical details"));
    details.appendChild(el("pre", "sql", raw));
    container.appendChild(details);
  }
  const again = el("button", "retry-question", label);
  again.type = "button";
  again.addEventListener("click", retry);
  container.appendChild(again);
}

function renderEvidence(data, request, engine) {
  const rows = data.result_rows || [];
  const caveats = data.caveats || [];

  const details = el("details", "evidence");
  const summaryParts = [];
  if (data.result_stats || rows.length) summaryParts.push(plural(rows.length, "row"));
  if (caveats.length) summaryParts.push(plural(caveats.length, "caveat"));
  if (data.sql) summaryParts.push("SQL");
  const summary = el("summary");
  summary.appendChild(el("span", null, summaryParts.length ? "Evidence" : "Request details"));
  if (summaryParts.length) {
    summary.appendChild(el("span", "evidence-counts", summaryParts.join(", ")));
  }
  details.appendChild(summary);

  const body = el("div", "evidence-body");

  if (caveats.length) {
    body.appendChild(el("h4", null, "Caveats"));
    const list = el("ul", "caveats");
    for (const caveat of caveats) list.appendChild(el("li", null, caveat));
    body.appendChild(list);
  }

  if ((data.confidence || []).length) {
    body.appendChild(el("h4", null, "Checks passed"));
    const list = el("ul", "checks");
    for (const check of data.confidence) list.appendChild(el("li", null, checkLabel(check, engine)));
    body.appendChild(list);
  }

  if (data.sql) {
    const heading = el("div", "heading-row");
    heading.appendChild(el("h4", null, "SQL query"));
    const query = sqlBlock(data.sql);
    heading.appendChild(copyButton(query.textContent));
    body.appendChild(heading);
    body.appendChild(query);
    if ((data.tables_used || []).length) {
      body.appendChild(el("p", "tables", `Tables: ${data.tables_used.join(", ")}`));
    }
    if (data.result_stats) body.appendChild(el("p", "stats", describeStats(data.result_stats, engine)));
  }

  if (data.result_stats || rows.length) {
    // A multi-row answer already shows a formatted table. Keep the raw values
    // available without filling the screen with a second copy.
    const raw = renderTable(data.result_columns || [], rows);
    if (data.answer && rows.length >= 2) {
      const original = el("details", "original-rows");
      original.append(el("summary", null, "Original rows and columns"), raw);
      body.appendChild(original);
    } else {
      body.append(el("h4", null, "Rows returned"), raw);
    }
    if (data.result_truncated && !data.answer) {
      body.appendChild(el("p", "note", `Only the first ${plural(rows.length, "row")} shown.`));
    }
  }

  if (request) body.append(el("h4", null, "Request"), el("p", "stats", request));

  details.appendChild(body);
  return details;
}

function renderTable(columns, rows) {
  if (rows.length === 0) return el("p", "note", "The query returned no rows.");

  const wrapper = el("div", "table-wrap");
  wrapper.tabIndex = 0; // scrollable region must be keyboard-reachable
  const table = el("table");
  const head = el("thead");
  // A column is numeric when its first non-null value is; its header aligns with it.
  const numericColumn = columns.map((_, index) => {
    const sample = rows.find((row) => row[index] !== null && row[index] !== undefined);
    return sample !== undefined && isNumeric(sample[index]);
  });
  const headRow = el("tr");
  columns.forEach((column, index) => {
    headRow.appendChild(el("th", numericColumn[index] ? "num" : null, column));
  });
  head.appendChild(headRow);
  table.appendChild(head);

  const tbody = el("tbody");
  for (const row of rows) {
    const tr = el("tr");
    for (const value of row) {
      if (value === null || value === undefined) {
        // Nulls are often meaningful here (no previous day after a gap, D025).
        tr.appendChild(el("td", "null", "null"));
      } else {
        tr.appendChild(el("td", isNumeric(value) ? "num" : null, value));
      }
    }
    tbody.appendChild(tr);
  }
  table.appendChild(tbody);
  wrapper.appendChild(table);
  return wrapper;
}

function copyButton(text) {
  const button = el("button", "copy", "Copy query");
  button.type = "button";
  button.addEventListener("click", async () => {
    try {
      await navigator.clipboard.writeText(text);
      button.textContent = "Copied";
    } catch {
      button.textContent = "Copy failed";
    }
    setTimeout(() => (button.textContent = "Copy query"), 1500);
  });
  return button;
}

// --- formatting -------------------------------------------------------------------

export function plural(count, noun) {
  return `${count} ${noun}${count === 1 ? "" : "s"}`;
}

// Plain-language names for the checks the loop reports in `confidence` (loop.py).
const CHECK_LABELS = {
  live_schema_loaded: "Read the live table schema",
  execution_succeeded: "Query ran",
  result_shape_matches_draft: "Columns match what was planned",
  execution_matches_planned_tables: "Used only the planned tables",
  result_nonempty: "Returned rows",
  empty_result_allowed: "An empty result was expected",
  truncation_disclosed: "Any truncation is disclosed",
  critic_passed: "Second model check passed",
};

export function checkLabel(check, engine = "Trino") {
  if (check === "sql_planned_by_trino") return `${engine} accepted the query plan`;
  if (CHECK_LABELS[check]) return CHECK_LABELS[check];
  const text = String(check).replaceAll("_", " ");
  return text.charAt(0).toUpperCase() + text.slice(1);
}

function isNumeric(value) {
  // Trino decimals arrive as strings, so test the text, not the JS type.
  return typeof value === "number" || /^-?\d+(\.\d+)?(e-?\d+)?$/i.test(String(value));
}

function formatBytes(bytes) {
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${(bytes / (1024 * 1024)).toFixed(1)} MB`;
}

export function describeStats(stats, engine = "Trino") {
  // DuckDB doesn't report how much it read, so there is only a time to show.
  if (engine !== "Trino") return `${engine} ran this in ${stats.elapsed_ms} ms.`;
  const rowsRead = Number(stats.rows_read).toLocaleString();
  return `Trino read ${rowsRead} rows (${formatBytes(stats.bytes_read)}) in ${stats.elapsed_ms} ms.`;
}
