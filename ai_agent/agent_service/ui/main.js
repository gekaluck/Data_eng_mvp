// Tab routing for the web UI: #ask (default), #demo, #market, #health and #about. Each view keeps its own
// state while hidden, so switching back to Ask keeps the conversation on screen.
//
// A view may keep its place after a "?" in the hash, e.g. #market?window=60&coin=bitcoin,
// so a reload or Back returns to the same window and coin (D065).

import { showAbout } from "./about.js";
import { showDemo } from "./demo.js";
import { showHealth } from "./health.js";
import { setUpLocalTour } from "./local-tour.js";
import { showMarket } from "./market.js";

const page = document.getElementById("page");
const views = {
  ask: document.getElementById("ask"),
  demo: document.getElementById("demo"),
  market: document.getElementById("market"),
  health: document.getElementById("health"),
  about: document.getElementById("about"),
};

function parseHash() {
  const [name, query = ""] = location.hash.slice(1).split("?");
  return { name: name in views ? name : "ask", params: new URLSearchParams(query) };
}

function activate(name) {
  page.dataset.view = name;
  for (const [key, view] of Object.entries(views)) view.hidden = key !== name;
  for (const tab of document.querySelectorAll("[data-tab]")) {
    if (tab.dataset.tab === name) tab.setAttribute("aria-current", "page");
    else tab.removeAttribute("aria-current");
  }
  measureStickyBars();
}

function load(name, params) {
  if (name === "demo") showDemo(params);
  if (name === "market") showMarket(params);
  if (name === "health") showHealth();
  if (name === "about") showAbout();
}

function route() {
  const { name, params } = parseHash();
  activate(name);
  load(name, params);
}

// For the tour: show a tab without touching the address, so Back and copied links never
// hold a tour step. Explore keeps an example that is already open.
function openView(name) {
  activate(name);
  if (name !== "demo" || !views.demo.querySelector(".demo-lead")) load(name, new URLSearchParams());
}

// --- sticky bars ---------------------------------------------------------------------
// The masthead sticks on every view; on wide screens the head of Market's "Change over
// time" section, which holds the window picker, sticks under it while that section shows.
// Their heights go into CSS variables, which place that head and keep
// anything scrolled into view clear of both bars.

const root = document.documentElement;
const masthead = document.querySelector(".masthead");
const toolbar = views.market.querySelector(".window-head");

const isPinned = (node) => getComputedStyle(node).position === "sticky";

function toolbarIsPinned() {
  return !views.market.hidden && isPinned(toolbar);
}

// Height of the masthead while it is pinned; 0 on short screens, which unpin it.
const pinnedMastheadHeight = () => (isPinned(masthead) ? masthead.offsetHeight : 0);

function measureStickyBars() {
  root.style.setProperty("--masthead-pinned-h", `${pinnedMastheadHeight()}px`);
  root.style.setProperty("--toolbar-h", toolbarIsPinned() ? `${toolbar.offsetHeight}px` : "0px");
  markStuck();
}

// "stuck" draws the head's bottom rule only while content scrolls beneath it.
function markStuck() {
  const stuck = toolbarIsPinned() && window.scrollY > 0
    && toolbar.getBoundingClientRect().top <= pinnedMastheadHeight() + 1;
  toolbar.classList.toggle("stuck", stuck);
}

new ResizeObserver(measureStickyBars).observe(masthead);
new ResizeObserver(measureStickyBars).observe(toolbar);
// A height-only change (rotating a phone) can flip the media query without resizing either bar.
window.addEventListener("resize", measureStickyBars);
window.addEventListener("scroll", markStuck, { passive: true });

window.addEventListener("hashchange", route);
route();
setUpLocalTour({ openView, home: () => activate(parseHash().name), reroute: route });
