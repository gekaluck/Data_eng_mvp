// Tabs named by the hash, e.g. #market?window=60&coin=bitcoin. A view may keep its place
// after the "?", so a reload or Back returns there (D065). Each view keeps its own state
// while hidden. Shared by the local app and the public demo, which have different tabs.

const page = document.getElementById("page");
const views = Object.fromEntries([...document.querySelectorAll(".view")].map((view) => [view.id, view]));

/**
 * first: the view shown when the hash names none
 * load(name, params): fill a view that is being opened
 * filled(name): true when the tour can show a view as it is, without loading it again
 */
export function setUpTabs({ first, load, filled }) {
  function parseHash() {
    const [name, query = ""] = location.hash.slice(1).split("?");
    return { name: views[name]?.isConnected ? name : first, params: new URLSearchParams(query) };
  }

  function route() {
    const { name, params } = parseHash();
    activate(name);
    load(name, params);
  }

  window.addEventListener("hashchange", route);
  route();
  return {
    route,
    home: () => activate(parseHash().name),
    // For the tour: show a tab without touching the address, so Back and copied links
    // never hold a tour step.
    openView(name) {
      activate(name);
      if (!filled(name)) load(name, new URLSearchParams());
    },
  };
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
