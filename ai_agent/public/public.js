// The public demo's tabs: #demo (default), #market, #ask and #about. Relative asset URLs
// and hash links work even under a portfolio subdirectory.
import { showDemo } from "./demo.js";
import { showMarket } from "./market.js";
import { showAsk } from "./public-ask.js";
import { setUpPublicTour } from "./public-tour.js";
import { setUpTabs } from "./tabs.js";

const share = document.getElementById("share");
const caption = share.querySelector("span");
let reset;
function showExample(params) {
  caption.textContent = "Copy example link";
  showDemo(params);
}

share.hidden = !navigator.clipboard?.writeText;
share.addEventListener("click", async () => {
  // Only copy the selected example, never query parameters from the incoming URL.
  const active = document.querySelector(".demo-dates [aria-current]")
    ?? document.querySelector(".demo-list [aria-current]");
  if (!active) return;
  try {
    const url = new URL(active.hash, location.href);
    url.search = "";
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
  if (name === "ask") showAsk(params);
}

const FILLED = { demo: ".demo-lead", ask: "#ask .answered" };
const tabs = setUpTabs({
  first: "demo", load,
  filled: (name) => name in FILLED && Boolean(document.querySelector(FILLED[name])),
});
setUpPublicTour({ openView: tabs.openView, home: tabs.home, reroute: tabs.route });
