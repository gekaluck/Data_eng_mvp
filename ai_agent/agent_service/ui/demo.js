// Only bundled, curated examples. Never post questions or read personal history.
import { dataTable, el, fetchJson, figureText, headlineList, sqlBlock } from "./dom.js";
import { dateRange, longDate, money } from "./format.js";
import { divergingBars, lineChart } from "./charts.js";
import { dollars, percent, priceStudy, rankCount } from "./demo-data.js";

const examples = [
  ["bitcoin", "Bitcoin", "45-day price and volume"],
  ["compare", "ETH vs BTC", "60-day returns"],
  ["count21", "How much does one day matter?", "Compare two 45-day windows"],
  ["solana", "Solana", "30-day price trend"],
  ["drops", "Seven biggest drops", "Recorded answer"],
  ["rank", "Rank movers", "45-day comparison"],
  ["coverage", "Data coverage", "Recorded answer"],
];
const root = document.getElementById("demo");
const list = root.querySelector(".demo-list");
const picker = root.querySelector("select");
const answer = root.querySelector("article");
const link = key => `#demo?example=${key}`;
let bundle, observer, selected;

function fillPicker(choices) {
  for (const [key, title, subtitle] of choices) {
    const item = el("a");
    item.href = link(key);
    item.append(el("strong", null, title), el("span", null, subtitle));
    list.append(item);
    const option = el("option", null, `${title}, ${subtitle}`);
    option.value = key;
    picker.append(option);
  }
}
picker.addEventListener("change", () => { location.hash = link(picker.value); });

export async function showDemo(params, technical = true) {
  const choices = technical ? examples : examples.filter(([id]) => id !== "coverage");
  if (!list.childElementCount) fillPicker(choices);
  const requested = params.get("example");
  const key = requested === "count22" || choices.some(([id]) => id === requested)
    ? requested : choices[0][0];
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
    render(key, prices[key] ?? recordings[key], technical);
  } catch {
    bundle = null;
    answer.replaceChildren(el("p", "note", "Couldn’t load the saved examples. Reload the page to try again."));
  }
}

// kind and point tell the tour what the chart shows and which real value to open.
function chart(body, title, kind, point, draw) {
  const plot = el("div", "demo-chart");
  plot.dataset.kind = kind;
  plot.dataset.point = point;
  body.append(el("h4", null, title), plot);
  let lastWidth;
  observer = new ResizeObserver(() => {
    if (!plot.clientWidth || lastWidth === plot.clientWidth) return;
    lastWidth = plot.clientWidth;
    draw(plot);
  });
  observer.observe(plot);
}

// Start price, change, end price. A list, so it reads in that order without the line.
function journeyList({ from, change, to }) {
  const list = el("dl", "journey");
  for (const [className, { label, value, tone }] of [["stop", from], ["change", change], ["stop", to]]) {
    const item = el("div", className);
    item.append(el("dt", null, label), el("dd", tone, value));
    list.append(item);
  }
  return list;
}

function render(key, data, technical) {
  const keepFocus = !!document.activeElement?.closest(".demo-dates");
  observer?.disconnect();
  answer.replaceChildren();
  const study = data.recorded ? null : priceStudy(key, data);
  const period = study?.period ?? data.dates;
  const source = study ? "Calculated from saved daily prices" : `Recorded ${longDate(data.recorded)}, ${data.source.toLowerCase() === "ask session" ? "Ask session" : "evaluation run"}`;
  const lead = el("div", "demo-lead");
  const body = el("div", "demo-body");
  answer.append(lead, body);
  const counting = key === "count21" || key === "count22";
  const title = counting ? "How many coins kept the same market cap rank?" : study?.question ?? data.question;
  lead.append(el("h3", null, title));
  // A journey already carries both dates.
  if (period.length > 1 && !study?.journey) lead.append(el("p", "demo-period", dateRange(...period)));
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
  const count = counting ? rankCount(data) : null;
  const figures = study?.figures ?? (count ? [count.figure] : null);
  if (study?.journey) lead.append(journeyList(study.journey));
  if (figures) lead.append(headlineList(figures));
  lead.append(figureText("answer", study?.answer ?? data.answer));
  lead.append(el("p", "demo-source", technical || study ? source : `Recorded ${longDate(data.recorded)}`));

  if (study) {
    const [label, second] = study.labels;
    const missing = technical && key === "bitcoin" ? study.points.find(p => p.volume == null) : null;
    const middle = study.points[Math.floor(study.points.length / 2)];
    chart(body, study.title, missing ? "missing" : "line", (missing ?? middle).date, plot => lineChart(plot, {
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
    chart(body, "Price change over the window", "bars", data.rows[0][0], plot => divergingBars(plot, {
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
      body.append(el("p", "demo-count", `Kept their rank: ${count.kept.join(", ")}`));
    }
    body.append(table);
  }
  const note = study?.note ?? data.note;
  body.append(el("p", "note", counting
    ? `${note} Switching the date moves both ends of the 45-day window by one day.` : note));
  if (technical) answer.append(queryDetails(data, counting, study));
  // Switching the date redraws the switcher, so put keyboard focus back on it.
  if (keepFocus) lead.querySelector(".demo-dates [aria-current]")?.focus({ preventScroll: true });
}

function queryDetails(data, counting, study) {
  const evidence = el("details", "evidence");
  const summary = el("summary");
  summary.append(el("span", null, counting ? "Original question and SQL" : "View SQL"),
    el("span", "evidence-counts", study ? "DuckDB" : `Trino, recorded ${longDate(data.recorded)}`));
  evidence.append(summary);
  if (counting) evidence.append(el("p", "panel-note", data.question));
  evidence.append(sqlBlock(data.sql));
  return evidence;
}
