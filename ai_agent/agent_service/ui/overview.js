// The written commentary on the Market page (D061). The server saves one per set of
// figures, so reading is free. Nothing is written until the reader asks for it (D068).
import { el, fetchJson, figureText, panel } from "./dom.js";
import { shortDate } from "./format.js";

function windowTitle(days) {
  return days === 1 ? "Latest day" : `Last ${days} days`;
}

async function call(method, days, retry = false) {
  const query = `window=${days}${retry ? "&retry=true" : ""}`;
  if (method === "GET") return fetchJson(`/v1/views/overview?${query}`);
  const response = await fetch(`/v1/views/overview?${query}`, { method: "POST", cache: "no-store" });
  const payload = await response.json().catch(() => null);
  if (!response.ok) throw new Error(payload?.detail || `The service returned HTTP ${response.status}.`);
  return payload;
}

function block(days) {
  const part = el("div", "written-block");
  const heading = el("h3", null, windowTitle(days));
  const body = el("div", "written-body");
  part.append(heading, body);

  // A window change replaces this block; drop answers for one no longer on the page.
  let placed = false;
  const show = (...nodes) => {
    if (part.isConnected) placed = true;
    else if (placed) return;
    body.replaceChildren(...nodes);
  };
  const action = (label, run) => {
    const button = el("button", "write-overview", label);
    button.type = "button";
    button.onclick = run;
    return button;
  };

  async function write(retry) {
    show(el("p", "panel-note", "Writing the overview…"));
    try {
      present(await call("POST", days, retry));
    } catch (error) {
      show(el("p", "panel-note", `Couldn't write the overview. ${error.message}`),
        action("Try again", () => write(retry)));
    }
  }

  function present(overview) {
    if (overview.status === "ready") {
      // written_at is UTC; show the reader's own calendar day.
      const day = overview.written_at && new Date(overview.written_at).toLocaleDateString("en-CA");
      const written = day ? `Written ${shortDate(day)}` : "Written";
      show(figureText("answer written-text", overview.text ?? ""),
        el("p", "panel-note", `${written} for data through ${shortDate(overview.anchor_date)}, by ${overview.model_id}`));
    } else if (overview.status === "rejected") {
      show(el("p", "panel-note", `The overview wasn't shown: it quoted ${overview.reason.replace(/^figures not on the page/, "figures that aren't on this page")}.`),
        action("Try again", () => write(true)));
    } else {
      show(action(days === 1 ? "Write the latest-day overview" : `Write the ${days}-day overview`, () => write(false)),
        el("p", "panel-note", "One model call, under a cent. It's saved for this data, so it's written once."));
    }
  }

  async function read() {
    show(el("p", "panel-note", "Loading…"));
    try {
      present(await call("GET", days));
    } catch (error) {
      show(el("p", "panel-note", `Couldn't load the overview. ${error.message}`), action("Retry", read));
    }
  }

  read();
  return part;
}

// One block per section of the page. They are drawn separately, so switching windows
// doesn't interrupt a latest-day overview that is being written.
export const commentary = {
  renderLatest(host) {
    const section = panel("Commentary",
      "Written by Claude from the figures on this page, only when you ask. Each quoted number is checked first.");
    section.classList.add("written-overview");
    section.append(block(1));
    host.replaceChildren(section);
  },
  renderWindow(host, days) {
    const section = host.querySelector(".written-overview");
    section.querySelector(".written-block + .written-block")?.remove();
    if (days > 1) section.append(block(days));
  },
};
