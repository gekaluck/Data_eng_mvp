// The local app's tabs: #ask (default), #demo, #market, #health and #about.

import "./about.js";
import { showDemo } from "./demo.js";
import { showHealth } from "./health.js";
import { setUpLocalTour } from "./local-tour.js";
import { showMarket } from "./market.js";
import { setUpTabs } from "./tabs.js";

const show = { ask() {}, demo: showDemo, market: showMarket, health: showHealth, about() {} };

const tabs = setUpTabs({
  first: "ask",
  load: (name, params) => show[name](params),
  // Explore keeps an example that is already open.
  filled: (name) => name === "demo" && Boolean(document.querySelector("#demo .demo-lead")),
});
setUpLocalTour({ openView: tabs.openView, home: tabs.home, reroute: tabs.route });
