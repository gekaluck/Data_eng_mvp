// Data health page (D055): how fresh the data is and which days are thin or missing.
//
// The server sends runs of consecutive days in one state (see health.py); this file
// expands them into one cell per day, one row per month. Narrow layouts keep all
// month labels visible and let the reader step a day at a time.
//
// Colour encodes how much data a day has. Filled blue is data (lighter blue: price and
// market cap only), an empty outline is a gap we know about, and the status colours
// are kept for what needs a look: amber for a partial day, red for an unexplained gap.
// Every state is also named in the legend, the readout and the table below.

import { makeTooltip, shortDate } from "./charts.js";
import { dataTable, el, fetchJson, panel } from "./dom.js";

const SVG_NS = "http://www.w3.org/2000/svg";
const DAY_MS = 86_400_000;

// Fills validated with the dataviz palette checker (blue pair, warning, critical).
const STATES = {
  complete: { label: "Full detail", fill: "#257de0" },
  reduced: { label: "Price and market cap only", fill: "#7aaeed" },
  partial: { label: "Partial", fill: "#fbb315", attention: true },
  missing: { label: "Missing, reason known", fill: "#ffffff", stroke: "#9aa6b4" },
  unexplained: { label: "Missing, no reason recorded", fill: "#dc3c3d", attention: true },
  pending: { label: "Not processed yet", fill: "#ffffff", stroke: "#5b6675", dash: "3 2" },
};

const FRESHNESS = {
  current: { icon: "✓", tone: "good" },
  behind: { icon: "!", tone: "warning" },
  stale: { icon: "✕", tone: "critical" },
  empty: { icon: "✕", tone: "critical" },
};

const LAYERS = [
  ["Silver", "Price snapshots", "silver"],
  ["Silver", "With 24h volume", "with_volume"],
  ["Gold", "Daily snapshot", "daily_snapshot"],
  ["Gold", "Rank change", "rank_change"],
  ["Gold", "Weekly average", "weekly_average"],
];

const state = { view: null, loading: false, selectedDate: null };
const root = document.getElementById("health");
const panels = root.querySelector(".panels");
const statusLine = root.querySelector(".view-status");
const refresh = root.querySelector("[data-refresh]");

// --- dates -------------------------------------------------------------------------

const dayNumber = (iso) => Math.round(Date.parse(`${iso}T00:00:00Z`) / DAY_MS);
const isoFromDay = (day) => new Date(day * DAY_MS).toISOString().slice(0, 10);

function longDate(iso) {
  return `${shortDate(iso)} ${iso.slice(0, 4)}`;
}

function dateRange(start, end) {
  if (start === end) return longDate(start);
  if (start.slice(0, 4) === end.slice(0, 4)) return `${shortDate(start)} – ${longDate(end)}`;
  return `${longDate(start)} – ${longDate(end)}`;
}

function plural(count, word) {
  return `${count} ${word}${count === 1 ? "" : "s"}`;
}

// --- runs -> days ------------------------------------------------------------------

function stateOf(run) {
  return run.kind === "missing" && !run.explained ? "unexplained" : run.kind;
}

function needsLook(run) {
  return STATES[stateOf(run)].attention === true;
}

// Every date from the first row of the table to today, each with its run. Days after
// the table was last built have no run yet, so they read as not processed.
function expandDays(view) {
  const days = new Map();
  for (const run of view.runs) {
    for (let d = dayNumber(run.start); d <= dayNumber(run.end); d += 1) days.set(isoFromDay(d), run);
  }
  if (view.runs.length) {
    const after = { kind: "pending", note: "The coverage table hasn't been rebuilt since this day began.", ref: null, explained: true };
    for (let d = dayNumber(view.runs.at(-1).end) + 1; d <= dayNumber(view.today); d += 1) {
      days.set(isoFromDay(d), after);
    }
  }
  return days;
}

// --- data --------------------------------------------------------------------------

async function load() {
  if (state.loading) return;
  state.loading = true;
  refresh.disabled = true;
  panels.classList.add("refreshing");
  statusLine.textContent = "Loading…";
  delete statusLine.dataset.state;
  try {
    state.view = await fetchJson("/v1/views/health");
    render();
    const view = state.view;
    statusLine.textContent = view.built_through
      ? `Coverage through ${longDate(view.built_through)} · UTC capture dates`
      : "The coverage table is empty.";
  } catch (error) {
    statusLine.textContent = `Couldn't load the data health view. ${error.message}`;
    statusLine.dataset.state = "error";
  } finally {
    state.loading = false;
    refresh.disabled = false;
    panels.classList.remove("refreshing");
  }
}

// --- rendering ---------------------------------------------------------------------

function render() {
  const view = state.view;
  panels.replaceChildren();
  panels.appendChild(renderTiles(view));
  if (!view.runs.length) return;
  const coverage = el("div", "coverage-layout");
  coverage.append(renderCalendar(view));
  if (view.latest_day) coverage.append(renderLayers(view.latest_day));
  panels.append(coverage);
  panels.appendChild(renderNotes(view));
}

function statusMark(tone, icon, text) {
  const line = el("p", "tile-delta status-line");
  const mark = el("span", `status-icon ${tone}`, icon);
  mark.setAttribute("aria-hidden", "true");
  line.append(mark, document.createTextNode(text));
  return line;
}

function freshnessText(view) {
  if (view.freshness === "empty") return "No data yet";
  if (view.lag_days === 0) return "Up to date";
  if (view.freshness === "current") return "Up to date. Today's capture isn't in yet.";
  const behind = `${plural(view.lag_days, "day")} behind`;
  return view.freshness === "stale" ? `${behind}. Check the capture and the orchestrator.` : behind;
}

function renderTiles(view) {
  const tiles = el("div", "metrics");
  const tile = (label, value, ...below) => {
    const box = el("div", "metric");
    box.append(el("div", "metric-label", label), el("strong", null, value), ...below);
    tiles.appendChild(box);
  };

  const fresh = FRESHNESS[view.freshness];
  tile("Latest data", view.latest_date ? shortDate(view.latest_date) : "None",
    statusMark(fresh.tone, fresh.icon, freshnessText(view)));

  const day = view.latest_day;
  if (day) {
    const gold = [day.daily_snapshot, day.rank_change, day.weekly_average];
    const whole = day.silver >= day.expected_coins && gold.every((n) => n === day.silver);
    tile("Coins in Silver", `${day.silver} of ${day.expected_coins}`,
      whole
        ? statusMark("good", "✓", "All three Gold counts match")
        : statusMark("warning", "!", "Check the latest row counts"));
  }

  const totals = view.totals;
  const total = Object.values(totals).reduce((a, b) => a + b, 0);
  const withData = (totals.complete || 0) + (totals.reduced || 0) + (totals.partial || 0);
  if (view.first_date) {
    tile("Days with data", `${withData} of ${total}`,
      el("p", "tile-delta", `Since ${longDate(view.first_date)}. ${totals.reduced || 0} have price and market cap only.`));
  }

  const flagged = view.runs.filter(needsLook);
  tile("Needs attention", plural(flagged.reduce((sum, run) => sum + run.days, 0), "day"),
    flagged.length
      ? statusMark("critical", "!", "Partial or unexplained days below")
      : statusMark("good", "✓", "No unexplained gaps"));
  return tiles;
}

function stateLabel(spec) {
  const label = el("span", "coverage-state");
  const swatch = el("span", "swatch");
  swatch.style.background = spec.fill;
  if (spec.stroke) swatch.style.border = `1px ${spec.dash ? "dashed" : "solid"} ${spec.stroke}`;
  label.append(swatch, spec.label);
  return label;
}

function legend(present) {
  const list = el("ul", "legend");
  for (const [key, spec] of Object.entries(STATES)) {
    if (!present.has(key)) continue;
    const item = el("li");
    item.append(stateLabel(spec));
    list.appendChild(item);
  }
  return list;
}

function svgEl(tag, attrs = {}, text) {
  const node = document.createElementNS(SVG_NS, tag);
  for (const [key, value] of Object.entries(attrs)) node.setAttribute(key, String(value));
  if (text !== undefined) node.textContent = String(text);
  return node;
}

function renderCalendar(view) {
  const section = panel(
    "Coverage by day",
    "Select a day or use the arrow keys to inspect its coverage."
  );
  const days = expandDays(view);
  section.appendChild(legend(new Set([...days.values()].map(stateOf))));
  const chart = el("div", "chart calendar");
  const controls = el("div", "day-controls");
  const readout = el("div", "day-readout");
  readout.setAttribute("role", "status");
  const previous = el("button", null, "‹");
  const next = el("button", null, "›");
  previous.setAttribute("aria-label", "Previous day");
  next.setAttribute("aria-label", "Next day");
  controls.append(previous, readout, next);
  section.append(chart, controls);
  requestAnimationFrame(() => drawCalendar(chart, view, days, readout, previous, next));
  return section;
}

function drawCalendar(container, view, days, readout, previous, next) {
  container.replaceChildren();
  const width = container.clientWidth;
  const narrow = width < 520;
  const labelW = narrow ? 48 : 64;
  if (!width || !days.size) return;
  const pitch = Math.min(22, (width - labelW) / 31);
  const rowHeight = Math.max(19, pitch);
  const cell = pitch - (pitch < 13 ? 1.5 : 3);
  const top = 18;

  const first = new Date(`${view.first_date}T00:00:00Z`);
  const last = new Date(`${view.today}T00:00:00Z`);
  const months = [];
  for (let y = first.getUTCFullYear(), m = first.getUTCMonth(); y < last.getUTCFullYear() || (y === last.getUTCFullYear() && m <= last.getUTCMonth()); m === 11 ? (y += 1, m = 0) : (m += 1)) {
    months.push([y, m]);
  }
  const height = top + months.length * rowHeight;
  const svg = svgEl("svg", {
    width: labelW + 31 * pitch,
    height,
    viewBox: `0 0 ${labelW + 31 * pitch} ${height}`,
    role: "img",
    "aria-label": `Coverage calendar, ${dateRange(view.first_date, view.today)}. The table below lists every day that isn't full detail.`,
  });

  for (const dayOfMonth of [1, 10, 20, 31]) {
    svg.appendChild(svgEl("text", {
      x: labelW + (dayOfMonth - 1) * pitch + cell / 2,
      y: 11,
      "text-anchor": "middle",
      class: "cal-axis",
    }, dayOfMonth));
  }

  const order = [];
  months.forEach(([year, month], row) => {
    const y = top + row * rowHeight;
    const name = new Date(Date.UTC(year, month, 1)).toLocaleDateString("en-US", { month: "short", timeZone: "UTC" });
    svg.appendChild(svgEl("text", { x: 0, y: y + rowHeight - 5, class: "cal-axis" }, narrow ? `${name} ’${String(year).slice(2)}` : `${name} ${year}`));
    const inMonth = new Date(Date.UTC(year, month + 1, 0)).getUTCDate();
    for (let d = 1; d <= inMonth; d += 1) {
      const iso = isoFromDay(Math.round(Date.UTC(year, month, d) / DAY_MS));
      const run = days.get(iso);
      if (!run) continue; // before the first date, or after today
      const spec = STATES[stateOf(run)];
      const rect = svgEl("rect", {
        x: labelW + (d - 1) * pitch + (spec.stroke ? 0.5 : 0),
        y: y + (spec.stroke ? 0.5 : 0),
        width: cell - (spec.stroke ? 1 : 0),
        height: rowHeight - 3 - (spec.stroke ? 1 : 0),
        rx: narrow ? 1.5 : 3,
        fill: spec.fill,
        "data-date": iso,
      });
      if (spec.stroke) rect.setAttribute("stroke", spec.stroke);
      if (spec.dash) rect.setAttribute("stroke-dasharray", spec.dash);
      svg.appendChild(rect);
      order.push(iso);
    }
  });

  const ring = svgEl("rect", { width: cell + 4, height: rowHeight + 1, rx: 4, class: "cal-ring", visibility: "hidden" });
  svg.appendChild(ring);
  container.appendChild(svg);
  const tip = makeTooltip(container);

  function show(iso, hover = false) {
    const rect = svg.querySelector(`rect[data-date="${iso}"]`);
    if (!rect) return;
    const run = days.get(iso);
    const x = Number(rect.getAttribute("x"));
    const y = Number(rect.getAttribute("y"));
    ring.setAttribute("x", x - 2);
    ring.setAttribute("y", y - 2);
    ring.setAttribute("visibility", "visible");
    const rows = [{ text: longDate(iso), strong: true }, { text: STATES[stateOf(run)].label }];
    if (run.note) rows.push({ text: run.ref ? `${run.note} (${run.ref})` : run.note });
    if (hover) tip.show(rows, x, y);
    else {
      tip.hide();
      readout.textContent = rows.map((r) => r.text).join(" · ");
      previous.disabled = active === 0;
      next.disabled = active === order.length - 1;
    }
  }

  svg.addEventListener("mouseover", (event) => {
    const iso = event.target.getAttribute?.("data-date");
    if (iso && !narrow) show(iso, true);
  });
  svg.addEventListener("mouseleave", () => show(order[active]));

  // Keyboard: left/right step a day, up/down a week, Home/End jump to the ends.
  let active = days.has(state.selectedDate) ? order.indexOf(state.selectedDate) : order.length - 1;
  function selectDay(index) {
    active = Math.min(Math.max(index, 0), order.length - 1);
    state.selectedDate = order[active];
    show(state.selectedDate);
  }
  previous.onclick = () => selectDay(active - 1);
  next.onclick = () => selectDay(active + 1);
  svg.addEventListener("click", (event) => {
    const index = order.indexOf(event.target.getAttribute("data-date"));
    if (index < 0) return;
    selectDay(index);
  });
  show(order[active]);
  container.tabIndex = 0;
  container.onfocus = () => show(order[active]);
  container.onblur = () => show(order[active]);
  container.onkeydown = (event) => {
    const step = { ArrowLeft: -1, ArrowRight: 1, ArrowUp: -7, ArrowDown: 7 }[event.key];
    if (step) selectDay(active + step);
    else if (event.key === "Home") selectDay(0);
    else if (event.key === "End") selectDay(order.length - 1);
    else return;
    event.preventDefault();
  };
}

function renderNotes(view) {
  const notable = view.runs.filter((r) => r.kind !== "complete").reverse(); // newest first
  const section = panel(
    "Days without full detail",
    notable.length
      ? "Newest first. Known gaps cite the decision or incident that explains them."
      : "Every day since the first capture has full detail."
  );
  if (!notable.length) return section;
  section.appendChild(
    dataTable(
      [
        { label: "Dates", value: (r) => dateRange(r.start, r.end) },
        { label: "Days", value: (r) => r.days, num: true },
        { label: "State", value: (r) => stateLabel(STATES[stateOf(r)]) },
        { label: "Why", wrap: true, value: (r) => (r.ref ? `${r.note} (${r.ref})` : r.note || r.reason || "") },
      ],
      notable
    )
  );
  if (view.runs_truncated) {
    section.appendChild(el("p", "panel-note", "The list was cut off at the row cap, so the oldest stretches are missing from it."));
  }
  return section;
}

function renderLayers(day) {
  const section = panel(
    "Latest row counts",
    `${longDate(day.snapshot_date)} · At least ${day.expected_coins} coins expected`
  );
  section.appendChild(
    dataTable(
      [
        { label: "Layer", value: ([layer]) => el("span", `layer ${layer.toLowerCase()}`, layer) },
        { label: "Measure", value: ([, label]) => label },
        { label: "Rows", value: ([, , key]) => el("strong", null, day[key]), num: true },
      ],
      LAYERS
    )
  );
  return section;
}

// --- wiring ------------------------------------------------------------------------

refresh.addEventListener("click", load);

let lastWidth = 0;
new ResizeObserver(() => {
  const width = panels.clientWidth;
  if (state.view && !state.loading && Math.abs(width - lastWidth) > 24) {
    lastWidth = width;
    render();
  }
}).observe(panels);

let loaded = false;
export function showHealth() {
  if (!loaded) {
    loaded = true;
    load();
  }
}
