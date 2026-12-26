// The public tour. The technical link also covers SQL and data health. Explore follows whichever
// example is selected. Steps open tabs and point; nothing is sent anywhere.

import { rememberTour, tourHandled } from "./tour-memory.js";
import { setUpTour, startTour, visible } from "./tour.js";

// Keep one real value's readout open until the step ends.
function pin(chart) {
  chart.dataset.pinned = chart.dataset.point;
  chart.showPinned?.();
  return () => {
    delete chart.dataset.pinned;
    chart.showPinned?.();
  };
}

function openEvidence(query) {
  const evidence = query.closest("details");
  if (evidence.open) return null;
  evidence.open = true;
  return () => { evidence.open = false; };
}

const CHART_TEXT = {
  missing: "The dash marks missing volume.",
  line: "This readout shows one saved day. Point at the chart or use the arrow keys to check another.",
  bars: "The longest bar is the biggest drop. Point at any bar to see which coin it is.",
};

const steps = (openView, technical) => [
  {
    kicker: "Ask", icon: "ask",
    title: "See how Ask answers", next: technical ? "Show SQL" : "Next: your own question",
    enter: () => openView("ask"),
    find: () => ({
      node: visible(".ask-questions a") ? visible(".ask-questions") : visible("#ask h2"),
      text: "Pick a recorded question. Ask adds a chart when the data fits, and you can inspect the rows behind the answer.",
    }),
  },
  ...(technical ? [{
    kicker: "Ask", icon: "code",
    title: "Check the SQL", next: "Next: your own question",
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
    kicker: "Ask", icon: "ask",
    title: "Ask your own question", next: "Next: Explore",
    enter: () => openView("ask"),
    find: () => ({
      node: visible(".try-invite") ?? visible(".try-form"),
      text: "Open the box to ask something of your own. Nothing is sent until you press Ask.",
    }),
  },
  {
    kicker: "Explore", icon: "list",
    title: "Start with a saved question", sides: ["right", "below"], end: true,
    enter: () => openView("demo"),
    // The list on a wide screen, the picker on a phone.
    find: () => ({
      anchor: visible(".demo-list"), // beside the list's lower end, clear of the question
      node: visible(".demo-list [aria-current]") ?? visible(".demo-picker") ?? visible(".demo-answer"),
      text: "Pick any saved question to see what happened over the dates shown.",
    }),
  },
  {
    kicker: "Explore", icon: "chart",
    title: "Inspect a value", next: "Next: Market",
    enter: () => openView("demo"),
    find() {
      const chart = visible(".demo-chart");
      if (chart) return { node: chart, text: CHART_TEXT[chart.dataset.kind], show: pin, corner: "left" };
      const row = visible(".demo-body tbody tr");
      if (row) return { node: row, text: "Compare this row with the answer above." };
      return { node: visible(".demo-answer"), text: "When the saved examples load, the answer and its data appear here." };
    },
  },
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
    title: "How it started",
    enter: () => openView("about"),
    find: () => ({
      node: visible("#about .story-text"),
      text: "This is the short story of the project and why the data has a gap.",
    }),
  },
];

export function setUpPublicTour({ openView, home, reroute, technical }) {
  setUpTour({
    invitation: "See how Ask answers, how to ask your own question and how to compare coins.",
    handled: tourHandled, remember: rememberTour,
    start: (opener) => startTour({
      steps: steps(openView, technical), opener, home, reroute,
      keeps: ".demo-list a, .demo-picker select, .ask-questions a",
    }),
  });
}
