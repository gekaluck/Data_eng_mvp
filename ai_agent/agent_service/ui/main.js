// Tab routing for the web UI: #ask (default), #market and #health. Each view keeps its own
// state while hidden, so switching back to Ask keeps the conversation on screen.

import { showHealth } from "./health.js";
import { showMarket } from "./market.js";

const page = document.getElementById("page");
const views = {
  ask: document.getElementById("ask"),
  market: document.getElementById("market"),
  health: document.getElementById("health"),
};

function route() {
  const name = location.hash.slice(1) in views ? location.hash.slice(1) : "ask";
  page.dataset.view = name;
  for (const [key, view] of Object.entries(views)) view.hidden = key !== name;
  for (const tab of document.querySelectorAll("[data-tab]")) {
    if (tab.dataset.tab === name) tab.setAttribute("aria-current", "page");
    else tab.removeAttribute("aria-current");
  }
  if (name === "market") showMarket();
  if (name === "health") showHealth();
}

window.addEventListener("hashchange", route);
route();
