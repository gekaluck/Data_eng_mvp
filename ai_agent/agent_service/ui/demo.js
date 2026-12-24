// Only bundled, curated examples. Never post questions or read personal history.
import { dataTable, el, fetchJson, figureText, sqlBlock } from "./dom.js";
import { dateRange, longDate, money } from "./format.js";
import { divergingBars, lineChart } from "./charts.js";
import { dollars, percent, priceStudy } from "./demo-data.js";

const examples = [
  ["compare", "ETH vs BTC", "60-day returns"],
  ["bitcoin", "Bitcoin", "45-day price and volume"],
  ["solana", "Solana", "30-day price trend"],
  ["drops", "Seven biggest drops", "Ask session"],
  ["rank", "Rank movers", "45-day comparison"],
  ["count21", "One day apart", "Two counting trials"],
  ["coverage", "Data coverage", "Ask session"],
];
const root = document.getElementById("demo");
const list = root.querySelector(".demo-list");
const picker = root.querySelector("select");
const answer = root.querySelector("article");
const link = key => `#demo?example=${key}`;
let bundle, observer, selected;

for (const [key, title, subtitle] of examples) {
  const item = el("a");
  item.href = link(key);
  item.append(el("strong", null, title), el("span", null, subtitle));
  list.append(item);
  const option = el("option", null, `${title}, ${subtitle}`);
  option.value = key;
  picker.append(option);
}
picker.addEventListener("change", () => { location.hash = link(picker.value); });

export async function showDemo(params) {
  const requested = params.get("example");
  const key = requested === "count22" || examples.some(([id]) => id === requested)
    ? requested : "compare";
  selected = key;
  picker.value = key === "count22" ? "count21" : key;
  for (const item of list.children) {
    if (item.hash === link(picker.value)) item.setAttribute("aria-current", "true");
    else item.removeAttribute("aria-current");
  }
  try {
    bundle ??= Promise.all([fetchJson("demo-prices.json"), fetchJson("demo-recordings.json")]);
    const [prices, recordings] = await bundle;
    if (selected !== key) return;
    render(key, prices[key] ?? recordings[key]);
  } catch {
    bundle = null;
    answer.replaceChildren(el("p", "note", "Couldn’t load the saved examples. Reload the page to try again."));
  }
}

function chart(body, title, draw) {
  const plot = el("div", "demo-chart");
  body.append(el("h4", null, title), plot);
  let lastWidth;
  observer = new ResizeObserver(() => {
    if (!plot.clientWidth || lastWidth === plot.clientWidth) return;
    lastWidth = plot.clientWidth;
    draw(plot);
  });
  observer.observe(plot);
}

function render(key, data) {
  observer?.disconnect();
  answer.replaceChildren();
  const study = data.recorded ? null : priceStudy(key, data);
  const period = study?.period ?? data.dates;
  const source = study ? "Calculated from Gold" : `Recorded ${longDate(data.recorded)}, ${data.source.toLowerCase() === "ask session" ? "Ask session" : "evaluation run"}`;
  const lead = el("div", "demo-lead");
  const body = el("div", "demo-body");
  answer.append(lead, body);
  lead.append(el("div", "demo-source", source));
  const counting = key === "count21" || key === "count22";
  if (counting) {
    const switcher = el("div", "demo-dates");
    switcher.append(el("span", null, "45 days ending"));
    for (const day of [21, 22]) {
      const date = el("a", null, `Dec ${day}`);
      date.href = link("count" + day);
      if (key === "count" + day) date.setAttribute("aria-current", "true");
      switcher.append(date);
    }
    lead.append(switcher);
  }
  const title = counting ? "How many coins kept the same market cap rank?" : study?.question ?? data.question;
  lead.append(el("h3", null, title));
  if (period.length > 1) lead.append(el("p", "demo-period", dateRange(...period)));
  lead.append(figureText("answer", study?.answer ?? data.answer));

  if (study) {
    const [label, second] = study.labels;
    chart(body, study.title, plot => lineChart(plot, {
      points: study.points, domain: period, label, averageLabel: second,
      format: second ? percent : key === "bitcoin" ? money : dollars,
      volumeFormat: key === "bitcoin" ? money : undefined,
    }));
    if (second) {
      const legend = el("div", "chart-key");
      legend.append(el("span", "daily", label), el("span", "rolling", second));
      body.append(legend);
    }
  } else if (data.view?.kind === "bar") {
    chart(body, "Price change over the window", plot => divergingBars(plot, {
      items: data.rows.map(row => ({ key: row[0], label: row[0], value: row[4], detail: row[1] })),
      format: percent, label: "Price change by coin", labelWidth: 54,
    }));
  }

  const headers = study?.headers ?? data.columns;
  const columns = headers.map((label, index) => ({
    label, num: index > 0 && label !== "Coin",
    value: row => {
      if (key === "bitcoin" && index === 2) return money(row[index]);
      if (study && index) return dollars(row[index]);
      if (key === "drops" && index >= 2) return index === 4 ? percent(row[index]) : dollars(row[index]);
      return row[index];
    },
  }));
  const table = dataTable(columns, data.rows);
  if (study || data.view) {
    const rows = el("details", "table-twin");
    rows.append(el("summary", null, `Show table (${data.rows.length} rows)`), table);
    body.append(rows);
  } else {
    if (counting) {
      const unchanged = data.rows.filter(([, before, after]) => before === after);
      body.append(el("p", "demo-count", `${unchanged.length} unchanged: ${unchanged.map(row => row[0]).join(", ")}`));
    }
    body.append(table);
  }
  body.append(el("p", "note", study?.note ?? data.note));
  const evidence = el("details", "evidence");
  evidence.append(el("summary", null, study ? "DuckDB query" : counting ? "Original question and SQL" : "Recorded SQL"));
  if (counting) evidence.append(el("p", "panel-note", data.question));
  evidence.append(sqlBlock(data.sql));
  answer.append(evidence);
}
