// Local web UI for the owned analytics agent (D049).
//
// One page, no framework: it POSTs each question to /v1/questions on the same loopback
// origin and renders the typed envelope that comes back. Everything the model or the
// data produced is inserted with textContent and never parsed as HTML, so an answer or a
// cell value can't inject markup into the page (a test enforces this).

import { clearHistory, loadHistory, saveAnswer } from "./history.js";
import { renderResult } from "./results.js";

const API_URL = "/v1/questions";
const HEALTH_URL = "/health";

const log = document.getElementById("log");
const examples = document.getElementById("examples");
const earlier = document.getElementById("earlier");
const earlierList = document.getElementById("earlier-list");
const clearButton = document.getElementById("clear-history");
const form = document.getElementById("composer");
const questionInput = document.getElementById("question");
// Not "ask": that id is the Ask view itself (main.js routes on it), see I36.
const askButton = document.getElementById("ask-button");
const serviceStatus = document.getElementById("service-status");
const entryTemplate = document.getElementById("entry-template");

// The agent's own time limit per mode (loop.py), shown while waiting.
const LIMIT_SECONDS = { fast: 30, thorough: 120 };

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

  // Once there is an answer to read, the examples shrink to one row of buttons.
  examples.classList.add("compact");
  setBusy(true);

  const requestId = newRequestId();
  const askedAt = new Date().toISOString();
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
  const controller = new AbortController();
  entry.querySelector(".cancel-question").addEventListener("click", () => controller.abort());
  log.prepend(entry);
  bringIntoView(entry);

  const started = performance.now();
  const secondsSoFar = () => (performance.now() - started) / 1000;
  const showElapsed = () => {
    const seconds = Math.round(secondsSoFar());
    const limit = LIMIT_SECONDS[profile];
    elapsed.textContent = seconds <= limit
      ? `${seconds} s of up to ${limit} s`
      : `${seconds} s · taking longer than usual`;
  };
  showElapsed();
  const timer = setInterval(showElapsed, 1000);

  try {
    const response = await fetch(API_URL, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ question: trimmed, profile, request_id: requestId }),
      signal: controller.signal,
    });
    const payload = await response.json().catch((error) => {
      if (error.name === "AbortError") throw error;
      return null;
    });
    const seconds = secondsSoFar();
    reply.replaceChildren();
    if (response.ok && payload) {
      // An outage isn't an answer worth keeping; it has Try again instead.
      const saved = payload.service_failure
        || saveAnswer({ question: trimmed, seconds, askedAt, data: payload });
      renderEnvelope(reply, payload, { seconds, askedAt, unsaved: !saved }, retry);
    } else {
      renderError(reply, describeHttpError(response.status, payload), retry);
    }
  } catch {
    reply.replaceChildren();
    if (controller.signal.aborted) {
      renderError(reply, "The page stopped waiting. The service may still finish this question in the background.",
        retry, { title: "Cancelled", again: "Ask again" });
      reply.classList.replace("failed", "cancelled");
    } else {
      renderError(
        reply,
        "Couldn't reach the agent service. Check that python -m ai_agent.agent_service is still running.",
        retry
      );
    }
  } finally {
    clearInterval(timer);
    setBusy(false);
    if (!form.closest(".view").hidden) {
      bringIntoView(entry);
      questionInput.focus({ preventScroll: true });
    }
  }
}

// Scroll only when the top of the entry can't be seen, so a short page stays still.
function bringIntoView(entry) {
  const { top } = entry.getBoundingClientRect();
  if (top < 0 || top > window.innerHeight * 0.7) entry.scrollIntoView({ block: "start" });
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

// asked: { seconds, askedAt, unsaved } for this answer.
function renderEnvelope(container, data, asked, retry) {
  if (data.answer) {
    container.classList.add("answered");
    const header = el("div", "answer-head");
    header.append(el("h3", null, "Answer"), renderMeta(data, asked));
    container.append(header, el("p", "answer", data.answer));
    if (data.result_truncated) {
      const count = (data.result_rows || []).length;
      container.appendChild(el("p", "partial-result", `Partial result · Only the first ${plural(count, "row")} shown.`));
    }
    container.appendChild(renderEvidence(data));
    renderResult(container, data);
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

  container.appendChild(renderMeta(data, asked));
  container.appendChild(renderEvidence(data));
}

function renderError(container, message, retry, { title = "Something went wrong", raw, again: label = "Try again" } = {}) {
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

function renderMeta(data, { seconds, askedAt, unsaved }) {
  const meta = el("p", "meta");
  const parts = [modeName(data), `${seconds.toFixed(1)} s`, `Asked ${askedTime(askedAt)}`];
  if (unsaved) parts.push("Not saved: this browser's storage is full or blocked");
  for (const part of parts) meta.appendChild(el("span", null, part));
  return meta;
}

const modeName = (data) => (data.profile === "thorough" ? "Thorough" : "Fast");

function askedTime(iso) {
  return new Date(iso).toLocaleString("en-US", {
    month: "short", day: "numeric", hour: "numeric", minute: "2-digit",
  });
}

function renderEvidence(data) {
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
    summary.appendChild(el("span", "evidence-counts", summaryParts.join(" · ")));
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
    for (const check of data.confidence) list.appendChild(el("li", null, humanize(check)));
    body.appendChild(list);
  }

  if (data.sql) {
    const heading = el("div", "heading-row");
    heading.appendChild(el("h4", null, "SQL query"));
    heading.appendChild(copyButton(data.sql));
    body.appendChild(heading);
    body.appendChild(el("pre", "sql", data.sql));
    if ((data.tables_used || []).length) {
      body.appendChild(el("p", "tables", `Tables: ${data.tables_used.join(", ")}`));
    }
    if (data.result_stats) body.appendChild(el("p", "stats", describeStats(data.result_stats)));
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

  // For matching an answer to its trace and audit records.
  body.appendChild(el("h4", null, "Request"));
  body.appendChild(el("p", "stats", `${data.model_id} · ${data.request_id}`));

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

// --- earlier answers -----------------------------------------------------------------

// Collapsed, and drawn on first open: a page of twenty charts would bury the question box.
function renderEarlier() {
  const entries = loadHistory();
  earlier.hidden = entries.length === 0;
  earlierList.replaceChildren(...entries.map((saved) => {
    const details = el("details", "earlier-entry");
    const summary = el("summary");
    const outcome = saved.data.answer ? "" : " · Not answered";
    summary.append(el("span", "earlier-question", saved.question),
      el("span", "earlier-time", `${askedTime(saved.askedAt)}${outcome}`));
    const reply = el("div", "reply");
    details.append(summary, reply);
    details.addEventListener("toggle", () => {
      if (details.open && !reply.childElementCount) renderEnvelope(reply, saved.data, saved);
    });
    return details;
  }));
}

// Two clicks to clear, because the answers can't be brought back.
function resetClear() {
  clearButton.textContent = "Clear";
  delete clearButton.dataset.confirm;
}

clearButton.addEventListener("click", () => {
  if (!clearButton.dataset.confirm) {
    clearButton.dataset.confirm = "true";
    clearButton.textContent = `Delete ${plural(loadHistory().length, "saved answer")}?`;
    return;
  }
  clearHistory();
  resetClear();
  renderEarlier();
  questionInput.focus();
});
clearButton.addEventListener("blur", resetClear);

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
  button.title = button.querySelector("span").textContent;
  button.addEventListener("click", () => {
    questionInput.value = button.querySelector("span").textContent;
    questionInput.focus();
  });
}

renderEarlier();
checkHealth();
if (!location.hash || location.hash === "#ask") questionInput.focus({ preventScroll: true });
