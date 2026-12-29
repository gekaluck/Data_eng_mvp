// The public tour. The technical link also covers SQL and data health. Steps open tabs and point; nothing is sent anywhere.

import { rememberTour, tourHandled } from "./tour-memory.js";
import { setUpTour, startTour, visible } from "./tour.js";

function openEvidence(query) {
  const evidence = query.closest("details");
  if (evidence.open) return null;
  evidence.open = true;
  return () => { evidence.open = false; };
}

export const steps = (openView, technical) => [
  {
    kicker: "Ask", icon: "ask",
    title: "Ask your own question", next: "Next: examples",
    enter: () => openView("ask"),
    find: () => ({
      node: visible("#ask .composer"),
      text: "Type a question about prices, market caps, volume or ranks. Nothing is sent until you press Ask.",
    }),
  },
  {
    kicker: "Ask", icon: "answer",
    title: "See what you can get back", next: technical ? "Show SQL" : "Next: Market",
    enter: () => openView("ask"),
    find: () => ({
      node: visible(".example-cards a") ? visible(".try-examples") : visible("#ask .entry"),
      text: "Pick a card to open a recorded answer. Ask adds a chart when the data fits, and shows the rows behind the answer.",
    }),
  },
  ...(technical ? [{
    kicker: "Ask", icon: "code",
    title: "Check the SQL", next: "Next: Market",
    enter: () => openView("ask"),
    find() {
      // Evidence is closed at first, so the query has no size until openEvidence runs.
      const query = document.querySelector("#ask .evidence .query");
      return query
        ? { node: query, show: openEvidence, text: "This is the SQL that ran. The checks it passed are above it, and the rows it returned are below." }
        : { node: visible("#ask .entry"), text: "Every answer comes with its SQL and the rows it returned." };
    },
  }] : []),
  {
    kicker: "Market", icon: "bars",
    title: "Compare coins", next: technical ? "Next: Data health" : "Next: About", sides: ["below", "left", "above"],
    enter: () => openView("market"),
    find() {
      const node = visible("#market .window-head .segmented");
      return node
        ? { node, text: "Switch the period and the charts below follow. Select any coin to see its price history." }
        : { node: visible("#market h2"), text: "This page compares coins on the latest day and over a period you choose." };
    },
  },
  ...(technical ? [{
    kicker: "Data health", icon: "calendar",
    title: "Check the dates", next: "Next: About",
    enter: () => openView("health"),
    find: () => ({
      node: visible(".saved-coverage table") ?? visible("#health h2"),
      text: "Compare the number of dates in each chart with the length of the period. The first observation shows where the data begins.",
    }),
  }] : []),
  {
    kicker: "About", icon: "story",
    title: "See how it’s built",
    enter: () => openView("about"),
    find: () => ({
      node: visible("#about .story-text"),
      text: "This is what the project is. How the data gets here, and why it uses so many tools, is just below.",
    }),
  },
];

export function setUpPublicTour({ openView, home, reroute }) {
  setUpTour({
    invitation: "See how to ask a question, what you get back and how to compare coins.",
    handled: tourHandled, remember: rememberTour,
    start: (opener) => startTour({
      steps: steps(openView, document.body.classList.contains("technical")), opener, home, reroute,
      keeps: ".example-cards a",
    }),
  });
}
