// The standalone page's four steps. They follow whichever example is selected.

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

function openSql(evidence) {
  if (evidence.open) return null;
  evidence.open = true;
  return () => { evidence.open = false; };
}

const CHART_TEXT = {
  missing: "Bitcoin has a price here, but no volume was recorded. The dash means missing data, not zero.",
  line: "This readout shows one saved day. Point at the chart or use the arrow keys to check another.",
  bars: "The longest bar is the biggest drop. Point at any bar to see which coin it is.",
};

const unloaded = () => ({
  node: visible(".demo-answer"),
  text: "When the saved examples load, the answer and its data appear here.",
});

const steps = [
  {
    kicker: "The questions", icon: "list",
    title: "Choose a question", sides: ["right", "below"], end: true,
    // The list on a wide screen, the picker on a phone.
    find: () => ({
      anchor: visible(".demo-list"), // beside the list's lower end, clear of the question
      node: visible(".demo-list [aria-current]") ?? visible(".demo-picker") ?? visible(".demo-answer"),
      text: "Pick a saved question. Each example keeps the dates and results from the original analysis.",
    }),
  },
  {
    kicker: "The answer", icon: "answer",
    title: "Read the answer",
    find() {
      const node = visible(".demo-lead");
      if (!node) return unloaded();
      const dated = "Check the dates first. These numbers describe that period, even if you open the link later.";
      const counted = "Check the end date first. The count describes the 45 days before it, even if you open the link later.";
      const recorded = "This is the answer as it was first given. The line under it says when it was recorded.";
      return { node, text: visible(".demo-dates") ? counted : visible(".demo-period") ? dated : recorded };
    },
  },
  {
    kicker: "The data", icon: "chart",
    title: "Inspect a value", next: "Show SQL",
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
      return unloaded();
    },
  },
  {
    kicker: "The SQL", icon: "code",
    title: "Check the evidence",
    find() {
      const node = visible(".demo-answer .evidence");
      if (!node) return unloaded();
      return {
        node, show: openSql, from: visible(".demo-body .table-twin"),
        text: visible(".demo-body .table-twin")
          ? "“Show table” above lists the values behind the answer. This is the SQL used to retrieve the data."
          : "The table above shows the values behind the answer. This is the SQL used to retrieve the data.",
      };
    },
  },
];

setUpTour({
  invitation: "See how to read a chart and check the numbers behind it.",
  handled: tourHandled, remember: rememberTour,
  start: (opener) => startTour({
    steps, opener, keeps: ".demo-list a, .demo-dates a, .demo-picker select",
  }),
});
