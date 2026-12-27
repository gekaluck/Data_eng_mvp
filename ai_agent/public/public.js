// The public site's tabs. Relative asset URLs
// and hash links work even under a portfolio subdirectory.
import { showMarket } from "./market.js";
import { showAsk } from "./public-ask.js";
import { setUpPublicTour } from "./public-tour.js";
import { setUpTabs } from "./tabs.js";
import { dataTable, el } from "./dom.js";
import { dateRange, longDate } from "./format.js";
import { loadMarket } from "./market-source.js";
import { periodCoverage } from "./coverage.js";

// A presentation preference only. All visitors receive the same reviewed files.
const technical = new URLSearchParams(location.search).get("view") === "technical";
document.body.classList.toggle("technical", technical);
if (!technical) {
  for (const node of document.querySelectorAll("[data-technical], #market .source-note")) node.remove();
}

function load(name, params) {
  if (name === "market") showMarket(params);
  if (name === "ask") showAsk(params, technical);
  if (name === "health" && technical) showCoverage();
}

const tabs = setUpTabs({
  first: "ask", load,
  filled: (name) => name === "ask" && Boolean(document.querySelector("#ask .answered")),
});
setUpPublicTour({ openView: tabs.openView, home: tabs.home, reroute: tabs.route, technical });

async function showCoverage() {
  const host = document.querySelector(".saved-coverage");
  if (host.querySelector("table")) return;
  host.textContent = "Reading dates…";
  try {
    const markets = await Promise.all([14, 60, 180].map(loadMarket));
    const rows = markets.map(periodCoverage);
    const table = dataTable([
      { label: "Period", value: row => dateRange(row.start, row.end) },
      { label: "Days shown", num: true, value: row => `${row.count} of ${row.days}` },
      { label: "First date with data", value: row => row.first ? longDate(row.first) : "None" },
    ], rows);
    host.replaceChildren(table, el("p", "panel-note",
      "Each date counts once, even if only some coins have prices. Charts leave missing dates blank."));
  } catch {
    host.textContent = "Couldn’t read the dates. Reopen Data health to try again.";
  }
}
