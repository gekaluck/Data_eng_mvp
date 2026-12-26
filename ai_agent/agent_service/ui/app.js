// Local web UI for the owned analytics agent (D049).
//
// One page, no framework: it POSTs each question to /v1/questions on the same loopback
// origin and renders the typed envelope that comes back. Everything the model or the
// data produced is inserted with textContent and never parsed as HTML, so an answer or a
// cell value can't inject markup into the page (a test enforces this).

import { plural, renderEnvelope, renderError } from "./answer.js";
import { el } from "./dom.js";
import { clearHistory, loadHistory, saveAnswer } from "./history.js";

const API_URL = "/v1/questions";
const HEALTH_URL = "/health";

const log = document.getElementById("log");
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
      : `${seconds} s, longer than usual`;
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
      renderEnvelope(reply, payload, details(payload, { seconds, askedAt, unsaved: !saved }), retry);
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

// --- when it was asked ------------------------------------------------------------------

function details(data, { seconds, askedAt, unsaved }) {
  const mode = data.profile === "thorough" ? "Thorough" : "Fast";
  return {
    note: `Asked ${askedTime(askedAt)}, answered in ${seconds.toFixed(1)} s (${mode}).`
      + (unsaved ? " Not saved: this browser's storage is full or blocked." : ""),
    request: `${data.model_id}, ${data.request_id}`,
  };
}

function askedTime(iso) {
  return new Date(iso).toLocaleString("en-US", {
    month: "short", day: "numeric", hour: "numeric", minute: "2-digit",
  });
}

// --- earlier answers -----------------------------------------------------------------

// Collapsed, and drawn on first open: a page of twenty charts would bury the question box.
function renderEarlier() {
  const entries = loadHistory();
  earlier.hidden = entries.length === 0;
  earlierList.replaceChildren(...entries.map((saved) => {
    const item = el("details", "earlier-entry");
    const summary = el("summary");
    const outcome = saved.data.answer ? "" : ", not answered";
    summary.append(el("span", "earlier-question", saved.question),
      el("span", "earlier-time", `${askedTime(saved.askedAt)}${outcome}`));
    const reply = el("div", "reply");
    item.append(summary, reply);
    item.addEventListener("toggle", () => {
      if (item.open && !reply.childElementCount) renderEnvelope(reply, saved.data, details(saved.data, saved));
    });
    return item;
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
  button.title = button.dataset.question;
  button.addEventListener("click", () => {
    questionInput.value = button.dataset.question;
    questionInput.focus();
  });
}

renderEarlier();
checkHealth();
if (!location.hash || location.hash === "#ask") questionInput.focus({ preventScroll: true });
