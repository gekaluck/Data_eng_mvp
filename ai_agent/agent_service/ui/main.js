// The local app's tabs: #ask (default), #market, #health and #about.

import "./about.js";
import { showHealth } from "./health.js";
import { setUpLocalTour } from "./local-tour.js";
import { showMarket } from "./market.js";
import { setUpTabs } from "./tabs.js";

const show = { ask() {}, market: showMarket, health: showHealth, about() {} };

const tabs = setUpTabs({
  first: "ask",
  load: (name, params) => show[name](params),
  filled: () => false,
});
setUpLocalTour({ openView: tabs.openView, home: tabs.home, reroute: tabs.route });
