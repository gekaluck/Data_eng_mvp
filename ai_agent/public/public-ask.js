// The Ask tab of the public demo. It replays answers recorded from the real agent, drawn by
// the same code as the local app (D084). Nothing here can send a question.
import { renderEnvelope } from "./answer.js";
import { el, fetchJson } from "./dom.js";
import { longDate } from "./format.js";

const ORDER = ["bitcoin", "caps", "ranks", "solana"];
const list = document.querySelector(".ask-questions");
const title = document.querySelector("#ask .question");
const reply = document.querySelector("#ask .reply");
let recordings;
let selected;

export async function showAsk(params, technical) {
  const asked = params.get("question");
  const key = ORDER.includes(asked) ? asked : selected ?? ORDER[0];
  if (key === selected && reply.matches(".answered")) return;
  selected = key;
  try {
    recordings ??= fetchJson("ask-recordings.json");
    const saved = await recordings;
    if (selected !== key) return;
    drawList(saved, key);
    const { question, data, recorded, seconds } = saved[key];
    title.textContent = question;
    reply.replaceChildren();
    renderEnvelope(reply, data, {
      showEvidence: technical,
      note: technical ? `Recorded ${longDate(recorded)}, answered in ${seconds.toFixed(1)} s.` : `Recorded ${longDate(recorded)}`,
    });
    if (!technical && key === "solana") {
      reply.append(el("p", "note", "The volume average uses only days with recorded volume."));
    }
  } catch {
    recordings = null;
    reply.classList.remove("answered");
    reply.replaceChildren(el("p", "note", "Couldn’t load the recorded answers. Reload the page to try again."));
  }
}

function drawList(saved, key) {
  if (!list.childElementCount) {
    for (const id of ORDER) {
      const link = el("a", null, saved[id].question);
      link.href = `#ask?question=${id}`;
      list.append(link);
    }
  }
  ORDER.forEach((id, i) => {
    if (id === key) list.children[i].setAttribute("aria-current", "true");
    else list.children[i].removeAttribute("aria-current");
  });
}
