// The local app's five steps, one per tab. They open tabs and point; they never send a
// question, write commentary or refresh anything.

import { rememberTour, tourHandled } from "./tour-memory.js";
import { setUpTour, startTour, visible } from "./tour.js";

// The loaded control, or the tab's heading with a sentence that is true without data.
function loadedOr(selector, heading, text, waiting) {
  const node = visible(selector);
  return node ? { node, text } : { node: visible(heading), text: waiting };
}

const steps = (openView) => [
  {
    kicker: "Ask", icon: "ask",
    title: "Ask a question", next: "Next: Explore",
    enter: () => openView("ask"),
    find: () => ({
      node: visible("#composer"),
      text: "Ask about prices, market caps, volume or ranks. Choose an example to fill the box, then edit it before submitting.",
    }),
  },
  {
    kicker: "Explore", icon: "list",
    title: "Explore saved answers", next: "Next: Market",
    enter: () => openView("demo"),
    find: () => loadedOr("#demo .demo-lead", "#demo h2",
      "These saved answers open instantly. Inspect the chart, rows and SQL below without running a new question.",
      "Saved answers appear here, each with its chart or rows and the SQL behind it."),
  },
  {
    kicker: "Market", icon: "bars",
    title: "Compare coins", next: "Next: Data health", sides: ["below", "left", "above"],
    enter: () => openView("market"),
    find: () => loadedOr("#market .window-head .segmented", "#market h2",
      "Compare coins over different periods. Changing this window leaves the latest snapshot above it alone.",
      "When data is available, this page compares coins on the latest day and over a period you choose."),
  },
  {
    kicker: "Data health", icon: "calendar",
    title: "Check for missing days", next: "Next: About", sides: ["right", "below", "above", "left"],
    enter: () => openView("health"),
    find: () => loadedOr("#health .calendar-panel", "#health h2",
      "Select a day to see what was collected. A blank outlined cell marks a missing day.",
      "When data is available, a calendar here shows missing days."),
  },
  {
    kicker: "About", icon: "story",
    title: "Why it works this way",
    enter: () => openView("about"),
    find: () => ({
      node: visible("#about .story table"),
      text: "See why I moved collection off my laptop and what happened the next time I took a break.",
    }),
  },
];

export function setUpLocalTour({ openView, home, reroute }) {
  setUpTour({
    invitation: "See where to ask questions, compare coins and check the data.",
    handled: tourHandled, remember: rememberTour,
    start: (opener) => startTour({ steps: steps(openView), opener, home, reroute }),
  });
}
