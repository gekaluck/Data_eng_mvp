// The result rows under an agent answer (D057).
//
// Whenever an answer comes with two or more rows, they appear as a readable table right
// under it, so the answer text can stay a short summary. The model may also send a
// `result_view`: a column order for that table, or one line or bar chart. The loop has
// already checked it against the rows (check_result_view in loop.py); this file only
// draws it, from the rows themselves, never from numbers in the answer text.

import { divergingBars, lineChart } from "./charts.js";
import { dataTable, el, headlineList } from "./dom.js";
import { longDate, money, pct } from "./format.js";

const MAX_LABEL_WIDTH = 180;

export function renderResult(container, data) {
  const columns = data.result_columns || [];
  const rows = data.result_rows || [];
  if (!data.answer || rows.length < 2) return;

  const view = data.result_view;
  const section = el("section", "result-view");
  // Attach first: the charts size themselves from the width they are given.
  container.appendChild(section);

  if (view && (view.kind === "line" || view.kind === "bar")) {
    const chart = el("div", "result-chart");
    section.appendChild(chart);
    const draw = view.kind === "line" ? drawLine : drawBars;
    if (draw(chart, columns, rows, view)) {
      // An answer can arrive while another tab is open, when the chart has no width yet.
      let width = chart.clientWidth;
      new ResizeObserver(() => {
        if (!chart.clientWidth || chart.clientWidth === width) return;
        width = chart.clientWidth;
        draw(chart, columns, rows, view);
      }).observe(chart);
    } else chart.remove();
  }

  // The view's column order applies under a chart too; empty means every column.
  const shown = view && view.columns.length ? view.columns : columns;
  const layout = resultTable(columns, rows, shown);
  const table = dataTable(layout.columns, rows);
  if (layout.caption) table.querySelector("table").prepend(el("caption", null, layout.caption));
  section.appendChild(table);
}

// Keep a coin and its ticker together. A single snapshot can label the whole
// ranking, but a time series still needs the date on each row.
export function resultTable(columns, rows, shown) {
  const coin = shown.includes("coin_name") ? "coin_name" : "name";
  const coins = shown.includes(coin) && shown.includes("symbol");
  const symbol = columns.indexOf("symbol");
  const date = columns.indexOf("snapshot_date");
  const day = rows[0]?.[date];
  const singleDay = shown.includes("current_mc_rank") && shown.includes("snapshot_date")
    && /^\d{4}-\d{2}-\d{2}$/.test(day) && rows.every(row => row[date] === day);
  const visible = shown.filter(name =>
    !(coins && name === "symbol") && !(singleDay && name === "snapshot_date")
  );
  const tableColumns = visible.map((name) => {
    const index = columns.indexOf(name);
    const format = columnFormat(name, rows.map((row) => row[index]));
    if (coins && name === coin) {
      const value = (row) => {
        const label = el("span", null, format(row[index]));
        if (row[symbol] && row[symbol] !== row[index]) label.append(" ", el("span", "ticker", row[symbol]));
        return label;
      };
      return { label: "Coin", className: "result-coin", value };
    }
    if (name === "rank_improvement_30d" && format.numeric) {
      const value = (row) => (Number(row[index]) > 0 ? "+" : "") + format(row[index]);
      return { label: "30d change", num: true, value };
    }
    const label = singleDay && name === "current_mc_rank" ? "Rank" : header(name);
    return { label, num: format.numeric, value: (row) => format(row[index]) };
  });
  return { columns: tableColumns, caption: singleDay ? `Market cap ranks on ${longDate(day)}` : null };
}

// --- one-row answers ------------------------------------------------------------------

const MAX_HEADLINES = 4;
const NOT_A_FIGURE = /(^|_)(id|flag|year|month|day)$/i;
const STARTING_VALUE = /(^|_)(start|prior|previous|first|begin)(_|$)/i;
const CHANGE = /change|return|delta|diff|growth/i;

// The values of a one-row result, shown large above the answer (D079). They come from the
// row itself, never from numbers in the answer text. The current value leads; a starting
// value is context. Every value is still in Evidence when there are more than four.
export function headlineFigures(columns, rows, view) {
  if (rows.length !== 1) return [];
  const [row] = rows;
  const shown = view?.columns?.length ? view.columns : columns;
  const names = shown.filter((name) => {
    const value = row[columns.indexOf(name)];
    return value !== null && value !== undefined && isNumeric(value) && !NOT_A_FIGURE.test(name);
  });
  const lead = names.findIndex((name) => !STARTING_VALUE.test(name));
  if (lead > 0) names.unshift(...names.splice(lead, 1));
  return names.slice(0, MAX_HEADLINES)
    .map((name) => headline(name, Number(row[columns.indexOf(name)])));
}

function headline(name, value) {
  const label = header(name.replace(/_(usd|pct|percent)(?=_|$)/gi, ""));
  const plain = RANK_OR_COUNT.test(name);
  if (!plain && /pct|percent/i.test(name)) {
    const size = `${Math.abs(value).toFixed(2)}%`;
    const flat = Number(Math.abs(value).toFixed(2)) === 0;
    const signed = CHANGE.test(name) && !flat;
    const sign = value < 0 && !flat ? "\u2212" : signed ? "+" : "";
    return { label, value: sign + size, tone: signed ? (value < 0 ? "loss" : "gain") : null };
  }
  // A single price keeps its cents; tables round it to fit.
  if (!plain && /price/i.test(name) && Math.abs(value) >= 1000 && Math.abs(value) < 1e6) {
    const cents = Math.abs(value).toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
    return { label, value: `${value < 0 ? "\u2212" : ""}$${cents}`, tone: null };
  }
  return { label, value: columnFormat(name, [value])(value), tone: null };
}

export function renderHeadline(container, data) {
  const figures = headlineFigures(data.result_columns || [], data.result_rows || [], data.result_view);
  if (figures.length) container.append(headlineList(figures));
}

// Match the Gold names or a shared asset prefix, e.g. btc_price_usd and
// btc_volume_usd_24hr. Never pair different assets or plot a rank or change.
export function volumeColumn(columns, rows, view) {
  const price = /^(?:([a-z0-9]+)_)?price(?:_usd)?$/i.exec(view.y);
  if (!price) return -1;
  const prefix = price[1] ? price[1].toLowerCase() + "_" : "";
  const name = prefix + "volume_usd_24hr";
  const index = columns.findIndex(c => c.toLowerCase() === name);
  if (index < 0 || columns.filter(c => c.toLowerCase() === name).length !== 1) return -1;
  if (view.columns?.length && !view.columns.includes(columns[index])) return -1;
  const values = rows.map(row => row[index]).filter(v => v != null);
  return values.length && values.every(v => isNumeric(v) && Number.isFinite(Number(v)) && Number(v) >= 0)
    ? index : -1;
}

function drawLine(container, columns, rows, view) {
  const xi = columns.indexOf(view.x);
  const yi = columns.indexOf(view.y);
  const sorted = [...rows].sort((a, b) => String(a[xi]).localeCompare(String(b[xi])));
  const vi = volumeColumn(columns, sorted, view);
  const points = sorted
    .filter((row) => row[yi] !== null && row[yi] !== undefined)
    .map((row) => ({
      date: String(row[xi]).slice(0, 10), value: Number(row[yi]),
      volume: vi < 0 ? null : toNumber(row[vi]),
    }));
  if (points.length < 2) return false;
  lineChart(container, {
    points,
    domain: [String(sorted[0][xi]).slice(0, 10), String(sorted.at(-1)[xi]).slice(0, 10)],
    format: columnFormat(view.y, points.map((p) => p.value)),
    label: header(view.y),
    volumeFormat: vi >= 0 && points.length === rows.length ? money : undefined,
  });
  return true;
}

function drawBars(container, columns, rows, view) {
  const xi = columns.indexOf(view.x);
  const yi = columns.indexOf(view.y);
  // Query order: the model's ORDER BY is the ranking the reader asked for.
  const items = rows
    .filter((row) => row[yi] !== null && row[yi] !== undefined)
    .map((row, index) => ({ key: index, label: String(row[xi]), value: Number(row[yi]) }));
  if (items.length < 2) return false;
  const longest = Math.max(...items.map((item) => item.label.length));
  divergingBars(container, {
    items,
    format: columnFormat(view.y, items.map((item) => item.value)),
    label: `${header(view.y)} by ${header(view.x).toLowerCase()}`,
    labelWidth: Math.min(MAX_LABEL_WIDTH, Math.max(48, 12 + longest * 7)),
  });
  return true;
}

// --- formatting ---------------------------------------------------------------------

function isNumeric(value) {
  // Trino decimals arrive as strings, so test the text, not the JS type.
  return typeof value === "number" || /^-?\d+(\.\d+)?(e-?\d+)?$/i.test(String(value));
}

// The column name decides the unit, as the Gold models name them: *_pct, *_usd,
// price, market cap, volume. A rank or a count is never money, even when its name
// mentions price or volume (price_change_rank, volume_row_count). Anything else numeric
// is a plain number.
const RANK_OR_COUNT = /(^|_)(rank|count)(_|$)/i;

export function columnFormat(name, values) {
  const present = values.filter((value) => value !== null && value !== undefined);
  const numeric = present.length > 0 && present.every(isNumeric);
  let format;
  if (!numeric) format = (value) => (value === null || value === undefined ? "n/a" : String(value));
  else if (RANK_OR_COUNT.test(name)) format = (value) => plainNumber(toNumber(value));
  else if (/share/i.test(name) && /pct|percent/i.test(name) && !CHANGE.test(name)) {
    format = (value) => (toNumber(value) === null ? "n/a" : `${toNumber(value).toFixed(2)}%`);
  }
  else if (/pct|percent/i.test(name)) format = (value) => pct(toNumber(value));
  else if (/usd|price|market_cap|volume/i.test(name)) {
    format = (value, options) => money(toNumber(value), options);
  } else format = (value) => plainNumber(toNumber(value));
  format.numeric = numeric;
  return format;
}

function toNumber(value) {
  return value === null || value === undefined ? null : Number(value);
}

function plainNumber(value) {
  if (value === null) return "n/a";
  if (Number.isInteger(value)) return value.toLocaleString("en-US");
  return value.toLocaleString("en-US", { maximumFractionDigits: Math.abs(value) < 1 ? 6 : 2 });
}

// The rolling average has several names, because the model may rename the column.
const ROLLING = /(?:wkly|weekly).*roll.*avg|roll.*avg.*7_snapshot|7_snapshot.*avg/i;

function header(name) {
  if (name === "window_price_change_pct") return "Price change (%)";
  const average = ROLLING.test(name) && /price|volume/i.exec(name);
  if (average) return `7-snapshot average ${average[0].toLowerCase()}`;
  const words = String(name)
    .split("_")
    .map((word) => (word === "pct" ? "%" : word === "usd" ? "(USD)" : word));
  const text = words.join(" ");
  return text.charAt(0).toUpperCase() + text.slice(1);
}
