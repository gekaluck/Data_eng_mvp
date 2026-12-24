// The public demo's six steps: every tab, then the SQL. The Explore steps follow whichever
// example is selected. They open tabs and point; nothing is sent anywhere.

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
  missing: "Bitcoin has a price here, but no volume was recorded. The dash means missing data, not zero.",
  line: "This readout shows one saved day. Point at the chart or use the arrow keys to check another.",
  bars: "The longest bar is the biggest drop. Point at any bar to see which coin it is.",
};

const steps = (openView) => [
  {
    kicker: "Explore", icon: "list",
    title: "Start with a saved question", sides: ["right", "below"], end: true,
    enter: () => openView("demo"),
    // The list on a wide screen, the picker on a phone.
    find: () => ({
      anchor: visible(".demo-list"), // beside the list's lower end, clear of the question
      node: visible(".demo-list [aria-current]") ?? visible(".demo-picker") ?? visible(".demo-answer"),
      text: "Each example keeps the dates, chart and SQL from the original analysis. Pick any of them.",
    }),
  },
  {
    kicker: "Explore", icon: "chart",
    title: "Inspect a value", next: "Next: Market",
    enter: () => openView("demo"),
    find() {
      const dates = visible(".demo-dates");
      if (dates) {
        return {
          node: dates, anchor: visible(".demo-lead"), // keep the count in view while it changes
          text: "Switch between Dec 21 and Dec 22. Moving the 45-day window by one day changes the count.",
        };
      }
      const chart = visible(".demo-chart");
      if (chart) return { node: chart, text: CHART_TEXT[chart.dataset.kind], show: pin, corner: "left" };
      const row = visible(".demo-body tbody tr");
      if (row) return { node: row, text: "Each row came back from the query. Compare this one with the answer above." };
      return { node: visible(".demo-answer"), text: "When the saved examples load, the answer and its data appear here." };
    },
  },
  {
    kicker: "Market", icon: "bars",
    title: "Compare coins", next: "Next: Ask", sides: ["below", "left", "above"],
    enter: () => openView("market"),
    find() {
      const node = visible("#market .window-head .segmented");
      return node
        ? { node, text: "Switch the period and the charts below follow. Select any coin to see its price history." }
        : { node: visible("#market h2"), text: "This page compares 20 coins on the latest day and over a period you choose." };
    },
  },
  {
    kicker: "Ask", icon: "ask",
    title: "See how Ask answers", next: "Show SQL",
    enter: () => openView("ask"),
    find: () => ({
      node: visible(".ask-questions a") ? visible(".ask-questions") : visible("#ask h2"),
      text: "The full app takes any question in plain English. Pick one of these to see the answer it gave.",
    }),
  },
  {
    kicker: "Ask", icon: "code",
    title: "Check the SQL", next: "Next: About",
    enter: () => openView("ask"),
    find() {
      // Evidence is closed at first, so the query has no size until openEvidence runs.
      const query = document.querySelector("#ask .evidence .query");
      return query
        ? { node: query, show: openEvidence, text: "This is the SQL that ran. The checks it passed are above it, and the rows it returned are below." }
        : { node: visible("#ask .entry"), text: "Every answer comes with its SQL and the rows it returned." };
    },
  },
  {
    kicker: "About", icon: "story",
    title: "Why I built it",
    enter: () => openView("about"),
    find: () => ({
      node: visible("#about .story table"),
      text: "See why I moved collection off my laptop and what happened the next time I took a break.",
    }),
  },
];

export function setUpPublicTour({ openView, home, reroute }) {
  setUpTour({
    invitation: "See the charts, how Ask answers and how to check the numbers.",
    handled: tourHandled, remember: rememberTour,
    start: (opener) => startTour({
      steps: steps(openView), opener, home, reroute,
      keeps: ".demo-list a, .demo-dates a, .demo-picker select, .ask-questions a",
    }),
  });
}
