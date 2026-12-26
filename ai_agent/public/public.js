// The saved demo's tabs. Relative asset URLs
// and hash links work even under a portfolio subdirectory.
import { showDemo } from "./demo.js";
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

const share = document.getElementById("share");
const caption = share.querySelector("span");
let reset;
function showExample(params) {
  caption.textContent = "Copy example link";
  showDemo(params, technical);
}

share.hidden = !navigator.clipboard?.writeText;
share.addEventListener("click", async () => {
  // Copy only the selected example and the known view, never unrelated query parameters.
  const active = document.querySelector(".demo-dates [aria-current]")
    ?? document.querySelector(".demo-list [aria-current]");
  if (!active) return;
  try {
    const url = new URL(active.hash, location.href);
    url.search = technical ? "?view=technical" : "";
    await navigator.clipboard.writeText(url.href);
    caption.textContent = "Link copied";
  } catch {
    caption.textContent = "Copy the address bar URL";
  }
  clearTimeout(reset);
  reset = setTimeout(() => { caption.textContent = "Copy example link"; }, 2500);
});
// Moving between examples keeps the new question in view after a long table on a phone.
function load(name, params) {
  if (name === "demo") {
    showExample(params);
    const layout = document.querySelector(".demo-layout");
    if (layout.getBoundingClientRect().top < 0) layout.scrollIntoView({ block: "start" });
  }
  if (name === "market") showMarket(params);
  if (name === "ask") showAsk(params, technical);
  if (name === "health" && technical) showCoverage();
}

const FILLED = { demo: ".demo-lead", ask: "#ask .answered" };
const tabs = setUpTabs({
  first: "demo", load,
  filled: (name) => name in FILLED && Boolean(document.querySelector(FILLED[name])),
});
setUpPublicTour({ openView: tabs.openView, home: tabs.home, reroute: tabs.route, technical });

async function showCoverage() {
  const host = document.querySelector(".saved-coverage");
  if (host.querySelector("table")) return;
  host.textContent = "Reading saved dates…";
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
    host.textContent = "Couldn’t read the saved dates. Reopen Data health to try again.";
  }
}
