// The Ask tab of the public site: answers recorded from the real agent, then a visitor's own
// question (live-ask.js). Both are drawn by the same code as the local app (D084, D090).
import { renderEnvelope } from "./answer.js";
import { el, fetchJson } from "./dom.js";
import { longDate } from "./format.js";
import { setUpLiveAsk } from "./live-ask.js";

const ORDER = ["bitcoin", "caps", "ranks", "solana"];
const list = document.querySelector(".ask-questions");
const title = document.querySelector("#ask .question");
const reply = document.querySelector("#ask .reply");
const LIVE = "live"; // selected while the visitor's own question is on screen
let recordings;
let selected;
let updateLive;

function start(technical) {
  updateLive = setUpLiveAsk({
    show: (question, state) => showLive(question, state, technical),
    showing: () => selected === LIVE,
  });
  // The page works without it: recorded answers carry their own dates.
  fetchJson("v1/data").then(({ data_as_of }) => {
    document.querySelector(".data-date").textContent = `Data as of ${longDate(data_as_of)}`;
  }).catch(() => {});
}

function clearReply() {
  reply.className = "reply";
  reply.replaceChildren();
}

function showLive(question, state, technical) {
  selected = LIVE;
  for (const link of list.children) link.removeAttribute("aria-current");
  title.textContent = question;
  clearReply();
  if (state.kind === "working") {
    const line = el("p", "note", "Working on it…");
    line.prepend(el("span", "pulse"));
    reply.append(line);
  } else if (state.kind === "answered") {
    renderEnvelope(reply, state.answer, {
      showEvidence: technical,
      engine: "DuckDB",
      note: `Live answer, data as of ${longDate(state.dataAsOf)}`,
    });
  } else {
    if (state.kind === "declined") {
      reply.classList.add("refused");
      reply.append(el("p", "refusal-title", "Not answered"));
    }
    reply.append(el("p", "refusal-reason", state.message));
  }
  // The box sits below the answer, so bring the start of a tall answer into view.
  title.scrollIntoView({ block: "nearest" });
}

export async function showAsk(params, technical) {
  if (!updateLive) start(technical);
  const asked = params.get("question");
  const key = ORDER.includes(asked) ? asked : selected ?? ORDER[0];
  if (key === LIVE || (key === selected && reply.matches(".answered"))) return;
  selected = key;
  updateLive();
  try {
    recordings ??= fetchJson("ask-recordings.json");
    const saved = await recordings;
    if (selected !== key) return;
    drawList(saved, key, technical);
    const { question, data, recorded, seconds } = saved[key];
    title.textContent = question;
    clearReply();
    renderEnvelope(reply, data, {
      showEvidence: technical,
      note: technical ? `Recorded ${longDate(recorded)}, answered in ${seconds.toFixed(1)} s.` : `Recorded ${longDate(recorded)}`,
    });
    if (!technical && key === "solana") {
      reply.append(el("p", "note", "The volume average uses only days with recorded volume."));
    }
  } catch {
    recordings = null;
    if (selected !== key) return;
    clearReply();
    reply.append(el("p", "note", "Couldn’t load the recorded answers. Reload the page to try again."));
  }
}

function drawList(saved, key, technical) {
  if (!list.childElementCount) {
    for (const id of ORDER) {
      const link = el("a", null, saved[id].question);
      link.href = `#ask?question=${id}`;
      // After a live answer the address may still name this question, so following the link
      // would change nothing.
      link.addEventListener("click", () => showAsk(new URLSearchParams({ question: id }), technical));
      list.append(link);
    }
  }
  ORDER.forEach((id, i) => {
    if (id === key) list.children[i].setAttribute("aria-current", "true");
    else list.children[i].removeAttribute("aria-current");
  });
}
