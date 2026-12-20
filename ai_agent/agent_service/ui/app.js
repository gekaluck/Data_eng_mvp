// Local web UI for the owned analytics agent (D049).
//
// One page, no framework: it POSTs each question to /v1/questions on the same loopback
// origin and renders the typed envelope that comes back. Everything the model or the
// data produced is inserted with textContent and never parsed as HTML, so an answer or a
// cell value can't inject markup into the page (a test enforces this).

import { renderResult } from "./results.js";

const API_URL = "/v1/questions";
const HEALTH_URL = "/health";

const log = document.getElementById("log");
const empty = document.getElementById("empty");
const form = document.getElementById("composer");
const questionInput = document.getElementById("question");
// Not "ask": that id is the Ask view itself (main.js routes on it), see I36.
const askButton = document.getElementById("ask-button");
const serviceStatus = document.getElementById("service-status");
const entryTemplate = document.getElementById("entry-template");

let busy = false;

// --- small DOM helper -------------------------------------------------------------

function el(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined && text !== null) node.textContent = String(text);
  return node;
}

// --- service health ---------------------------------------------------------------

async function checkHealth() {
  try {
    const response = await fetch(HEALTH_URL, { cache: "no-store" });
    if (!response.ok) throw new Error(`HTTP ${response.status}`);
    serviceStatus.textContent = "Service online";
    serviceStatus.dataset.state = "ok";
  } catch {
    serviceStatus.textContent =
      "Can't reach the agent service. Start it with python -m ai_agent.agent_service, then reload.";
    serviceStatus.dataset.state = "down";
  }
}

// --- asking -----------------------------------------------------------------------

function newRequestId() {
  // Must match the MCP budget's request-id pattern: ^[A-Za-z0-9][A-Za-z0-9._:-]*$
  const random = Math.random().toString(36).slice(2, 8);
  return `ui-${Date.now()}-${random}`;
}

function selectedProfile() {
  return form.querySelector('input[name="profile"]:checked').value;
}

function setBusy(value) {
  busy = value;
  askButton.disabled = value;
  askButton.textContent = value ? "Asking" : "Ask";
}

async function ask(question, profile = selectedProfile()) {
  if (busy) return;
  const trimmed = question.trim();
  if (!trimmed) return;

  empty.hidden = true;
  setBusy(true);

  const requestId = newRequestId();
  // Retry re-asks the same question in the same mode; the failed entry makes way for it.
  const retry = () => {
    if (busy) return;
    entry.remove();
    ask(trimmed, profile);
  };
  const entry = entryTemplate.content.firstElementChild.cloneNode(true);
  entry.querySelector(".question").textContent = trimmed;
  const reply = entry.querySelector(".reply");
  const elapsed = entry.querySelector(".elapsed");
  log.appendChild(entry);
  entry.scrollIntoView({ block: "end" });

  const started = performance.now();
  const timer = setInterval(() => {
    elapsed.textContent = `${Math.round((performance.now() - started) / 1000)} s`;
  }, 1000);

  try {
    const response = await fetch(API_URL, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ question: trimmed, profile, request_id: requestId }),
    });
    const payload = await response.json().catch(() => null);
    const seconds = (performance.now() - started) / 1000;
    reply.replaceChildren();
    if (response.ok && payload) {
      renderEnvelope(reply, payload, seconds, retry);
    } else {
      renderError(reply, describeHttpError(response.status, payload), retry);
    }
  } catch {
    reply.replaceChildren();
    renderError(
      reply,
      "Couldn't reach the agent service. Check that python -m ai_agent.agent_service is still running.",
      retry
    );
  } finally {
    clearInterval(timer);
    setBusy(false);
    if (!form.closest(".view").hidden) {
      entry.scrollIntoView({ block: "nearest" });
      questionInput.focus({ preventScroll: true });
    }
  }
}

function describeHttpError(status, payload) {
  // 422 is FastAPI's request-validation error; detail is a list of problems.
  if (status === 422 && payload && Array.isArray(payload.detail)) {
    const messages = payload.detail.map((item) => item.msg).filter(Boolean);
    return `The service rejected the question: ${messages.join("; ")}.`;
  }
  return `The service returned HTTP ${status} instead of an answer.`;
}

// --- rendering one terminal envelope -----------------------------------------------

// A service failure is an outage, not a verdict on the question, so it gets its own
// heading and a retry instead of "Not answered" (D065).
const FAILURE_TITLES = {
  model: "The model service failed",
  data: "The data service is unreachable",
  agent: "The agent hit an error",
};

function renderEnvelope(container, data, seconds, retry) {
  if (data.answer) {
    container.classList.add("answered");
    container.appendChild(el("p", "answer", data.answer));
    renderResult(container, data);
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

  container.appendChild(renderMeta(data, seconds));

  const evidence = renderEvidence(data);
  if (evidence) container.appendChild(evidence);
}

function renderError(container, message, retry, { title = "Something went wrong", raw } = {}) {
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
  const again = el("button", "retry-question", "Try again");
  again.type = "button";
  again.addEventListener("click", retry);
  container.appendChild(again);
}

function renderMeta(data, seconds) {
  const meta = el("p", "meta");
  const parts = [
    data.profile === "thorough" ? "Thorough" : "Fast",
    data.model_id,
    `${seconds.toFixed(1)} s`,
    `request ${data.request_id}`,
  ];
  for (const part of parts) meta.appendChild(el("span", null, part));
  return meta;
}

function renderEvidence(data) {
  const rows = data.result_rows || [];
  const caveats = data.caveats || [];
  if (!data.sql && caveats.length === 0) return null;

  const details = el("details", "evidence");
  const summaryParts = [];
  if (data.sql) summaryParts.push("query");
  if (data.result_stats) summaryParts.push(plural(rows.length, "row"));
  if (caveats.length) summaryParts.push(plural(caveats.length, "caveat"));
  details.appendChild(el("summary", null, `Evidence: ${summaryParts.join(", ")}`));

  const body = el("div", "evidence-body");

  if ((data.confidence || []).length) {
    body.appendChild(el("h3", null, "Checks passed"));
    const list = el("ul", "checks");
    for (const check of data.confidence) list.appendChild(el("li", null, humanize(check)));
    body.appendChild(list);
  }

  if (data.sql) {
    const heading = el("div", "heading-row");
    heading.appendChild(el("h3", null, "Query"));
    heading.appendChild(copyButton(data.sql));
    body.appendChild(heading);
    body.appendChild(el("pre", "sql", data.sql));
    if ((data.tables_used || []).length) {
      body.appendChild(el("p", "tables", `Tables: ${data.tables_used.join(", ")}`));
    }
    if (data.result_stats) body.appendChild(el("p", "stats", describeStats(data.result_stats)));
  }

  if (data.result_stats) {
    body.appendChild(el("h3", null, "Rows returned"));
    body.appendChild(renderTable(data.result_columns || [], rows));
    if (data.result_truncated) {
      body.appendChild(
        el("p", "note", `Showing the first ${rows.length} rows; the query returned more.`)
      );
    }
  }

  if (caveats.length) {
    body.appendChild(el("h3", null, "Caveats"));
    const list = el("ul", "caveats");
    for (const caveat of caveats) list.appendChild(el("li", null, caveat));
    body.appendChild(list);
  }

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

function plural(count, noun) {
  return `${count} ${noun}${count === 1 ? "" : "s"}`;
}

// Plain-language names for the checks the loop reports in `confidence` (loop.py).
const CHECK_LABELS = {
  live_schema_loaded: "Read the live table schema",
  sql_planned_by_trino: "Trino accepted the query plan",
  execution_succeeded: "Query ran",
  result_shape_matches_draft: "Columns match what was planned",
  execution_matches_planned_tables: "Used only the planned tables",
  result_nonempty: "Returned rows",
  empty_result_allowed: "An empty result was expected",
  truncation_disclosed: "Any truncation is disclosed",
  critic_passed: "Second model check passed",
};

function humanize(check) {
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

function describeStats(stats) {
  const rowsRead = Number(stats.rows_read).toLocaleString();
  return `Trino read ${rowsRead} rows (${formatBytes(stats.bytes_read)}) in ${stats.elapsed_ms} ms.`;
}

// --- wiring -----------------------------------------------------------------------

form.addEventListener("submit", (event) => {
  event.preventDefault();
  const question = questionInput.value;
  if (!question.trim() || busy) return;
  questionInput.value = "";
  ask(question);
});

questionInput.addEventListener("keydown", (event) => {
  if (event.key === "Enter" && !event.shiftKey && !event.isComposing) {
    event.preventDefault();
    form.requestSubmit();
  }
});

for (const button of document.querySelectorAll(".example")) {
  button.addEventListener("click", () => {
    questionInput.value = button.querySelector("span").textContent;
    questionInput.focus();
  });
}

checkHealth();
if (!location.hash || location.hash === "#ask") questionInput.focus({ preventScroll: true });
