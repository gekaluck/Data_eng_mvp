// A visitor's own question: the box, the request and what the reply means. public-ask.js
// draws the result. This is the only file on the site that posts anything.

const FAILED = "Couldn't answer that one. Try rewording it or asking something simpler.";
const UNAVAILABLE = "Live questions aren't available right now. The recorded answers still work.";
const LIMITED = "You've asked a lot of questions in a short time. Try again in 10 minutes.";
const GIVE_UP_MS = 65_000; // just past the service's own limit

/**
 * One state for any reply, including pages written by the host rather than the service:
 * its firewall and its timeouts send HTML, which arrives here as null.
 */
export function readReply(status, payload) {
  if (status === 429) return { kind: "limited", message: LIMITED };
  if (status === 422) return { kind: "failed", message: FAILED };
  if (status === 200) {
    if (payload?.outcome === "answered" && payload.answer) {
      return { kind: "answered", answer: payload.answer, dataAsOf: payload.data_as_of };
    }
    if (payload?.outcome === "declined" && payload.reason) return { kind: "declined", message: payload.reason };
    if (payload?.outcome === "failed") return { kind: "failed", message: FAILED };
  }
  return { kind: "unavailable", message: UNAVAILABLE };
}

async function send(question) {
  try {
    const response = await fetch("v1/questions", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ question }),
      signal: AbortSignal.timeout(GIVE_UP_MS),
    });
    return readReply(response.status, await response.json().catch(() => null));
  } catch {
    return readReply(0, null);
  }
}

/**
 * show(question, state, scroll): draw this question and its state, and bring it into view if asked
 * showing(): whether the visitor is still looking at their own question
 * Returns update(), to call after the answer area changes for another reason.
 */
export function setUpLiveAsk({ show, showing }) {
  const form = document.querySelector("#ask .composer");
  const box = form.querySelector("input");
  const button = form.querySelector("button");
  const back = document.querySelector(".back-to-live");
  let latest; // the last question asked and its state

  function update() {
    back.hidden = !latest || showing();
    back.textContent = latest?.state.kind === "working" ? "Your question is still running" : "Show your answer";
  }

  function draw(scroll = true) {
    show(latest.question, latest.state, scroll);
    update();
  }

  back.addEventListener("click", () => draw());
  form.addEventListener("submit", async (event) => {
    event.preventDefault();
    const question = box.value.trim();
    if (!question) return box.focus();
    if (latest?.state.kind === "working") return; // a second Enter would cost a second answer
    latest = { question, state: { kind: "working" } };
    // Not "disabled": that would drop keyboard focus back to the top of the page.
    button.setAttribute("aria-disabled", "true");
    draw();
    latest.state = await send(question);
    button.removeAttribute("aria-disabled");
    // A visitor who opened an example keeps it, with a button to come back.
    // One who is typing the next question keeps the box in view.
    const typing = document.activeElement === box && box.value.trim() !== question;
    if (showing()) draw(!typing);
    else update();
  });
  return update;
}
