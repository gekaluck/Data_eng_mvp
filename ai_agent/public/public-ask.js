// The Ask tab of the public site: a visitor's own question (live-ask.js), example cards
// (example-cards.js) and one answer area for both. Answers are drawn by the same code as the
// local app (D084, D090, D092).
import { renderEnvelope } from "./answer.js";
import { el, fetchJson } from "./dom.js";
import { answerLabel, CARDS, drawCards, shownCards } from "./example-cards.js";
import { longDate } from "./format.js";
import { setUpLiveAsk } from "./live-ask.js";

const examples = document.querySelector(".try-examples");
const list = examples.querySelector(".example-cards");
const entry = document.querySelector("#ask .entry");
const label = entry.querySelector(".answer-kind");
const title = entry.querySelector(".question");
const reply = entry.querySelector(".reply");
const LIVE = "live"; // selected while the visitor's own question is on screen
let recordings;
let selected;
let updateLive;

function start(technical) {
  updateLive = setUpLiveAsk({
    show: (question, state, scroll) => showLive(question, state, scroll, technical),
    showing: () => selected === LIVE,
  });
  // The page works without it: examples carry their own dates.
  fetchJson("v1/data").then(({ data_as_of }) => {
    document.querySelector(".data-date").textContent = `Data as of ${longDate(data_as_of)}`;
  }).catch(() => {});
}

function setHeading(question, kind) {
  title.textContent = question;
  label.textContent = kind;
  reply.className = "reply";
  reply.replaceChildren();
}

function markCard(id) {
  for (const card of list.children) {
    if (card.dataset.example === id) card.setAttribute("aria-current", "true");
    else card.removeAttribute("aria-current");
  }
}

// The answer sits below the box and the cards, so opening one has to bring it into view.
function scrollToAnswer() {
  const still = matchMedia("(prefers-reduced-motion: reduce)").matches;
  entry.scrollIntoView({ block: "start", behavior: still ? "auto" : "smooth" });
}

function showLive(question, state, scroll, technical) {
  selected = LIVE;
  markCard(null);
  if (state.kind === "answered") {
    setHeading(question, answerLabel({ dataAsOf: state.dataAsOf }));
    renderEnvelope(reply, state.answer, { showEvidence: technical, engine: "DuckDB" });
  } else {
    setHeading(question, "Your question");
    if (state.kind === "working") {
      const line = el("p", "note", "Working on it…");
      line.prepend(el("span", "pulse"));
      reply.append(line);
    } else {
      if (state.kind === "declined") {
        reply.classList.add("refused");
        reply.append(el("p", "refusal-title", "Not answered"));
      }
      reply.append(el("p", "refusal-reason", state.message));
    }
  }
  if (scroll) scrollToAnswer();
}

export async function showAsk(params, technical) {
  if (!updateLive) start(technical);
  const asked = params.get("question");
  const known = CARDS.some((card) => card.id === asked);
  const key = known ? asked : selected ?? CARDS[0].id;
  if (key === LIVE || (key === selected && reply.matches(".answered"))) return;
  selected = key;
  updateLive();
  try {
    recordings ??= fetchJson("ask-recordings.json");
    const saved = await recordings;
    // Draw the cards even if the visitor has already asked their own question.
    if (!list.childElementCount) {
      drawCards(list, saved, async (id) => {
        // After a live answer the address may still name this example, so following the link
        // would change nothing.
        await showAsk(new URLSearchParams({ question: id }), technical);
        if (selected === id) scrollToAnswer();
      });
      examples.hidden = false; // an earlier load may have failed
    }
    if (selected !== key) return;
    // An old link can name an example this version of the site left out.
    const id = saved[key] ? key : shownCards(saved)[0].id;
    selected = id;
    markCard(id);
    const { question, data, recorded, seconds } = saved[id];
    setHeading(question, answerLabel({ recorded, seconds: technical ? seconds : undefined }));
    renderEnvelope(reply, data, { showEvidence: technical });
    if (!technical && id === "solana") {
      reply.append(el("p", "note", "The volume average uses only days with recorded volume."));
    }
  } catch {
    recordings = null;
    if (!list.childElementCount) examples.hidden = true;
    if (selected !== key) return;
    setHeading("Examples", "");
    reply.append(el("p", "note", "Couldn’t load the examples. You can still ask a question above."));
  }
}
