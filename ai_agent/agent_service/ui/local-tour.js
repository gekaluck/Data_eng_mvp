// Three introductory steps and an optional look at Data health. They never send a
// question, write commentary or refresh anything.

import { rememberTour, tourHandled } from "./tour-memory.js";
import { setUpTour, startTour, visible } from "./tour.js";

// The loaded control, or the tab's heading with a sentence that is true without data.
function loadedOr(selector, heading, text, waiting) {
  const node = visible(selector);
  return node ? { node, text } : { node: visible(heading), text: waiting };
}

export const steps = (openView) => [
  {
    kicker: "Ask", icon: "ask",
    title: "Ask a question", next: "Next: Market",
    enter: () => openView("ask"),
    find: () => ({
      node: visible("#composer"),
      text: "Choose an example or type a question. Ask adds a chart when the data fits. Open Evidence to check the rows and SQL.",
    }),
  },
  {
    kicker: "Market", icon: "bars",
    title: "Compare coins", next: "Next: About", sides: ["below", "left", "above"],
    enter: () => openView("market"),
    find: () => loadedOr("#market .window-head .segmented", "#market h2",
      "Compare coins over different periods. Changing this window leaves the latest snapshot above it alone.",
      "When data is available, this page compares coins on the latest day and over a period you choose."),
  },
  {
    kicker: "About", icon: "story",
    title: "See how it’s built", next: "Next: Data health",
    enter: () => openView("about"),
    find: () => ({
      node: visible("#about .story-text"),
      text: "This is what the project is. How the data gets here, and why it uses so many tools, is just below. Want to check which dates have data?",
    }),
  },
];

const healthSteps = (openView) => [
  {
    kicker: "Data health", icon: "calendar",
    title: "Check for missing days", next: "Check row counts", sides: ["right", "below", "above", "left"],
    enter: () => openView("health"),
    find: () => loadedOr("#health .calendar-panel", "#health h2",
      "Select a day to see what was collected. A missing price can leave a gap in a trend or prevent a daily comparison.",
      "When data is available, a calendar here shows missing days."),
  },
  {
    kicker: "Data health", icon: "list",
    title: "Follow the latest snapshot",
    enter: () => openView("health"),
    find: () => loadedOr("#health .coverage-layout .table-wrap", "#health h2",
      "Compare the cleaned prices in Silver with the rows in each Gold table. A lower count can help explain why a coin is missing.",
      "When data is available, the row counts show how many coins reached each table."),
  },
];

export function setUpLocalTour({ openView, home, reroute }) {
  setUpTour({
    invitation: "See how to ask questions and compare coins.",
    handled: tourHandled, remember: rememberTour,
    start: (opener) => startTour({
      steps: steps(openView), opener, home, reroute,
      extension: { label: "Explore Data health", steps: healthSteps(openView) },
    }),
  });
}
