// The About page. Its text is in index.html; only the coverage figures are loaded, so the
// page still explains the project when the data service is down.

import { coverageFacts } from "./about-facts.js";
import { el, fetchJson } from "./dom.js";
import { dateRange, longDate, shortDate } from "./format.js";

const details = document.querySelector("#about .coverage-details");
const figures = details.querySelector(".about-figures");

function tile(label, value, note) {
  const box = el("div", "metric");
  box.append(el("div", "metric-label", label), el("strong", null, value), el("div", "metric-note", note));
  return box;
}

let loaded = false;
details.addEventListener("toggle", async () => {
  if (!details.open || loaded) return;
  loaded = true;
  figures.replaceChildren(el("p", "figures-note", "Loading live figures…"));
  try {
    const view = await fetchJson("/v1/views/health");
    const facts = coverageFacts(view);
    if (!facts) {
      figures.replaceChildren(el("p", "figures-note", "No data has been collected yet."));
      return;
    }
    figures.replaceChildren(
      tile("Latest data", facts.latest ? shortDate(facts.latest) : "None", "Collected once a day, UTC"),
      tile("Days collected", `${facts.withData} of ${facts.total}`, `Since ${longDate(facts.first)}`),
      tile("Longest gap", facts.gap ? `${facts.gap.days} days` : "None",
        facts.gap ? dateRange(facts.gap.start, facts.gap.end) : "Every day has data")
    );
  } catch (error) {
    loaded = false; // try again when the reader reopens the figures
    figures.replaceChildren(el("p", "figures-note", `Live figures are unavailable. ${error.message}`));
  }
});
