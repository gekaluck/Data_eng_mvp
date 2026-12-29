// Market (D052). The page has two kinds of figures, kept in separate sections (D068):
// "Latest day" never changes with the window, and "Change over time" holds the window
// picker and everything that follows it.
import { lineChart } from "./charts.js";
import { dataTable, el, panel, records, skeleton, tableTwin } from "./dom.js";
import { longDate, money, shortDate } from "./format.js";
import {
  assetColor, assetIcon, breakdown, capChange, changeLabel, changes, dayMove, isStable, matchingCoins, periodStart, priceSummary, sortRows, stableParts,
  totalVolumeChange, volumeChange,
} from "./market-data.js";
import { commentary, loadCoin, loadMarket } from "./market-source.js";

const root = document.getElementById("market");
const panels = root.querySelector(".panels");
const part = (name) => root.querySelector(`[data-part="${name}"]`);
const sectionNote = (name) => root.querySelector(`[data-note="${name}"]`);
const statusLine = root.querySelector(".market-status");
const drawer = root.querySelector(".coin-detail");
const select = drawer.querySelector("#coin");
const findCoin = root.querySelector(".find-coin");
const body = drawer.querySelector(".coin-body");
const loading = root.querySelector(".market-loading");
const retryButton = root.querySelector(".market-retry");
// window: the days asked for. coin: the open drawer's coin_id. Both live in the URL hash.
// search and stableOnly: the coin table's filters, kept when a new window redraws it.
const state = {
  market: null, share: "market_cap_usd", window: 14, coin: null, pendingCoin: null,
  search: "", stableOnly: false, sort: { key: "rank", descending: false },
  // The open coin panel's own period. Starts at the page's window each time it opens.
  coinDays: 14,
};
const WINDOWS = [1, 14, 60, 180];
const COIN_PERIODS = [14, 60, 180]; // one day has no line to draw
let marketRequest = 0;
let coinRequest = 0;

const share = (value, total) => total > 0 && value != null ? `${(100 * value / total).toFixed(1)}%` : "n/a";
const price = (coin, value) => isStable(coin) && value != null ? `$${value.toFixed(5)}` : money(value);
const signed = (value) => el("span", value > 0 ? "gain" : value < 0 ? "loss" : "", changeLabel(value));
const averageLabel = "7-snapshot avg";
// The volume chart draws this many; its table has them all. The rest barely register.
const VOLUME_LEADERS = 8;

function rankMove(value) {
  if (value == null) return "n/a";
  if (value === 0) return "0";
  return value > 0 ? `↑ ${value}` : `↓ ${Math.abs(value)}`;
}

function coinLogo(coin) {
  const initial = (coin.symbol || coin.name || coin.coin_id).slice(0, 1).toUpperCase();
  const fallback = el("span", "coin-logo monogram", initial);
  fallback.setAttribute("aria-hidden", "true");
  const icon = assetIcon(coin);
  if (!icon) return fallback;
  const logo = el("img", "coin-logo");
  logo.alt = "";
  logo.onerror = () => logo.replaceWith(fallback);
  logo.src = `./coins/${icon}.svg`;
  return logo;
}

function coinName(coin) {
  const displayName = coin.name || coin.symbol || coin.coin_id;
  const name = el("span", "asset-name");
  name.style.setProperty("--asset", assetColor(coin));
  name.append(coinLogo(coin));
  const label = el("span", "coin-label", displayName);
  if (coin.symbol && displayName.split(" ").at(-1).toUpperCase() !== coin.symbol.toUpperCase()) {
    label.append(" ", el("span", "ticker", coin.symbol));
  }
  name.append(label);
  if (isStable(coin)) name.append(el("span", "stable-tag", "Stablecoin"));
  return name;
}

function windowLabel(days) {
  return days === 1 ? "1 day" : `${days} days`;
}

// Write the window and open coin into the hash, replacing the current history entry, so a
// reload or Back returns here (D065). Only while Market is the view in the address bar.
function remember() {
  if (!location.hash.startsWith("#market")) return;
  const params = new URLSearchParams({ window: String(state.window) });
  if (state.coin) params.set("coin", state.coin);
  const hash = `#market?${params}`;
  if (location.hash !== hash) history.replaceState(history.state, "", hash);
}

// Open a coin named by the URL. An id that isn't in the latest snapshot is dropped.
function openCoin(id) {
  const coin = state.latest?.find((c) => c.coin_id === id);
  if (coin) state.pick(coin);
  else remember();
}

function setWindow(days) {
  for (const b of root.querySelectorAll("[data-window]")) {
    b.setAttribute("aria-pressed", String(Number(b.dataset.window) === days));
  }
}

async function load(days) {
  const request = ++marketRequest;
  state.window = days;
  remember();
  setWindow(days);
  // Only what follows the window dims; the latest day stays as it is.
  const windowBody = part("window");
  windowBody.classList.add("refreshing");
  windowBody.setAttribute("aria-busy", "true");
  retryButton.hidden = true;
  if (!state.market) {
    loading.replaceChildren(skeleton(104, 360, 420));
    loading.hidden = false;
  }
  statusLine.textContent = "Loading snapshots…";
  delete statusLine.dataset.state;
  try {
    const market = await loadMarket(days);
    if (request !== marketRequest) return;
    state.market = market;
    const latest = records(market.latest);
    findCoin.disabled = !latest.length;
    panels.hidden = !latest.length;
    if (!latest.length) {
      statusLine.textContent = "No snapshot data yet.";
      return;
    }
    statusLine.textContent = `Data as of ${longDate(market.anchor_date)}, the ${latest.length} largest coins by market cap, in USD`;
    render(market, latest);
    if (state.pendingCoin) openCoin(state.pendingCoin);
    state.pendingCoin = null;
  } catch (error) {
    if (request !== marketRequest) return;
    const previous = state.market;
    if (previous) {
      state.window = previous.window_days;
      remember();
      setWindow(previous.window_days);
    }
    const retained = previous?.anchor_date ? ` Showing the previous view through ${longDate(previous.anchor_date)}.` : "";
    statusLine.textContent = `Couldn't load the market data. ${error.message}${retained}`;
    statusLine.dataset.state = "error";
    retryButton.hidden = false;
    retryButton.onclick = () => load(days);
  } finally {
    if (request === marketRequest) {
      loading.hidden = true;
      windowBody.classList.remove("refreshing");
      windowBody.setAttribute("aria-busy", "false");
    }
  }
}

function render(market, latest) {
  const moves = changes(market, latest);
  state.latest = latest;
  state.pick = (coin) => {
    state.coin = coin.coin_id;
    remember();
    select.value = coin.coin_id;
    if (!drawer.open) {
      state.coinDays = Math.max(market.window_days, COIN_PERIODS[0]);
      drawer.showModal();
    }
    renderCoin(body, market, coin);
    drawer.scrollTop = 0;
  };
  // Rows call through state, so ones that outlive a window change open the current window.
  const pick = (coin) => state.pick(coin);

  // A window change brings the same latest day back, so leave that part alone: open tables
  // and commentary in progress survive. It is redrawn only when the data itself is new.
  const latestKey = JSON.stringify(market.latest);
  if (latestKey !== state.latestKey) {
    state.latestKey = latestKey;
    renderLatest(market, latest, pick);
  }
  renderWindow(market, latest, moves, pick);
  part("coins").replaceChildren(snapshotTable(latest, moves, market.window_days, pick));
}

function renderLatest(market, latest, pick) {
  select.replaceChildren();
  for (const coin of latest) {
    const name = coin.symbol === coin.name ? coin.symbol : `${coin.symbol}, ${coin.name}`;
    const option = el("option", null, name + (isStable(coin) ? ", stablecoin" : ""));
    option.value = coin.coin_id;
    select.append(option);
  }
  select.onchange = () => state.pick(state.latest.find((c) => c.coin_id === select.value));

  const cap = breakdown(latest, "market_cap_usd");
  const volume = breakdown(latest, "volume_usd_24hr");
  // Full coverage is said once, in the section note. A count returns beside each figure as
  // soon as either is missing a coin.
  const complete = cap.count === latest.length && volume.count === latest.length;
  sectionNote("latest").textContent = `${longDate(market.anchor_date)}, the same for every window.`
    + (complete ? ` All ${latest.length} coins report market cap and volume.` : "");
  const reporting = (count) => complete ? null : `${count} of ${latest.length} coins reporting`;
  const strip = el("div", "metrics latest-strip");
  strip.append(
    capTile(latest, cap, reporting(cap.count)),
    volumeTile(latest, volume, reporting(volume.count)),
    stableTile(latest, cap)
  );
  const pair = el("div", "latest-pair");
  pair.append(composition(latest), volumeLeaders(latest, pick));
  part("latest").replaceChildren(strip, pair);
  commentary.renderLatest(part("commentary"));
}

function renderWindow(market, latest, moves, pick) {
  const days = market.window_days;
  const trend = market.market_trend ? records(market.market_trend) : [];
  sectionNote("window").textContent = days === 1
    ? `Previous day to ${shortDate(market.anchor_date)}. Everything here follows the window.`
    : `${shortDate(market.window_start)} to ${shortDate(market.anchor_date)}. Everything here follows the window.`;

  const strip = el("div", "metrics");
  if (days > 1) strip.append(capMetric(market, latest, trend));
  strip.append(breadthMetric(moves, latest));
  const lead = el("div", "window-lead");
  lead.append(strip);
  if (days > 1) lead.append(marketTrend(market, trend, latest.length));
  const layout = el("div", days > 1 ? "window-pair" : "window-single");
  layout.append(lead, performanceChart(market, moves, latest, pick));
  const target = part("window");
  clearCharts(target);
  target.append(layout);
  commentary.renderWindow(part("commentary"), days);
}

function metric(label, value, note) {
  const tile = el("div", "metric");
  tile.append(el("div", "metric-label", label), el("strong", null, value));
  if (note) {
    const caption = el("div", "metric-note");
    caption.append(note);
    tile.append(caption);
  }
  return tile;
}

// The three latest-day tiles share one shape: a figure, a bar that puts it in context, and
// a line that says what the bar shows (D088). A tile with nothing to compare keeps its figure.
const covered = (count, latest) => count < latest.length ? ` (${count} of ${latest.length} coins)` : "";

function segments(parts) {
  const bar = el("div", "context-bar");
  bar.setAttribute("aria-hidden", "true"); // the line below says the same in words
  for (const { size, className, color } of parts) {
    if (!size) continue;
    const mark = el("span", className);
    mark.style.flex = size;
    if (color) mark.style.background = color;
    bar.append(mark);
  }
  return bar;
}

function contextLine(...content) {
  const line = el("p", "context-line");
  line.append(...content);
  return line;
}

function capTile(latest, cap, note) {
  const tile = metric("Market cap", money(cap.total), note);
  const move = dayMove(latest);
  if (!move) return tile;
  const counts = [`${move.up} up`, `${move.down} down`];
  if (move.flat) counts.push(`${move.flat} flat`);
  tile.append(
    segments([{ size: move.up, className: "up" }, { size: move.flat, className: "flat" }, { size: move.down, className: "down" }]),
    contextLine("Prices ", signed(move.delta), ` in a day, ${counts.join(", ")}${covered(move.count, latest)}`)
  );
  return tile;
}

function volumeTile(latest, volume, note) {
  const tile = metric("24h volume", money(volume.total), note);
  const total = totalVolumeChange(latest);
  if (!total) return tile;
  // The bar runs to the larger of the two, and a tick marks the average.
  const top = Math.max(total.current, total.average);
  const bar = el("div", "context-bar against-average");
  bar.setAttribute("aria-hidden", "true");
  const fill = el("span", "fill");
  fill.style.width = `${100 * total.current / top}%`;
  const tick = el("span", "tick-mark");
  tick.style.left = `${100 * total.average / top}%`;
  bar.append(fill, tick);
  tile.append(bar, contextLine(signed(total.delta),
    ` vs. ${averageLabel} of ${money(total.average)}${covered(total.count, latest)}`));
  return tile;
}

function stableTile(latest, cap) {
  const tile = metric("Stablecoin cap share", share(cap.stableValue, cap.total));
  if (cap.stableValue) tile.querySelector("strong").append(el("span", "beside", money(cap.stableValue)));
  const parts = stableParts(latest);
  if (!parts.length) return tile;
  const line = contextLine();
  for (const part of parts) {
    const key = el("span", "context-key");
    const dot = el("span", "context-dot");
    dot.style.background = part.color;
    key.append(dot, `${part.label} ${part.share < 1 ? "<1" : Math.round(part.share)}%`);
    line.append(key);
  }
  tile.append(segments(parts.map((p) => ({ size: p.share, color: p.color }))), line);
  return tile;
}

function capMetric(market, latest, trend) {
  // Every coin needs a latest cap, or the two ends would cover different coins.
  const complete = latest.every((c) => Number.isFinite(c.market_cap_usd));
  const change = complete ? capChange(trend, market.anchor_date) : null;
  if (!change) return metric("Market cap change", "n/a", "No comparable day");
  const coins = change.coins < latest.length ? `, same ${change.coins} coins` : "";
  const tile = metric("Market cap change", changeLabel(change.delta), `since ${shortDate(change.date)}${coins}`);
  tile.querySelector("strong").className = change.delta > 0 ? "gain" : change.delta < 0 ? "loss" : "";
  return tile;
}

function breadthMetric(moves, latest) {
  const up = moves.filter((m) => m.change > 0).length;
  const down = moves.filter((m) => m.change < 0).length;
  const flat = moves.length - up - down;
  const tile = metric("Prices up and down", moves.length ? `${up} up, ${down} down` : "n/a",
    moves.length ? `${flat} flat, ${latest.length - moves.length} unavailable` : "No comparable prices");
  const track = el("div", "breadth");
  for (const [name, count] of [["up", up], ["flat", flat], ["down", down]]) {
    if (!count) continue;
    const mark = el("span", name);
    mark.style.flex = count;
    track.append(mark);
  }
  tile.append(track);
  return tile;
}

function composition(latest) {
  const section = panel("Market share", null, "h3");
  section.classList.add("composition");
  const toggle = el("div", "segmented");
  toggle.setAttribute("role", "group");
  toggle.setAttribute("aria-label", "Market share metric");
  const content = el("div");
  const fields = [["market_cap_usd", "Cap"], ["volume_usd_24hr", "24h volume"]];
  for (const [key, label] of fields) {
    const button = el("button", null, label);
    button.onclick = () => draw(key);
    toggle.append(button);
  }
  section.append(toggle, content);

  function draw(key) {
    state.share = key;
    fields.forEach(([field], i) => toggle.children[i].setAttribute("aria-pressed", String(field === key)));
    const { parts, total, count } = breakdown(latest, key);
    content.replaceChildren();
    if (count < latest.length) {
      content.append(el("p", "panel-note", `${count} of ${latest.length} coins reporting`));
    }
    if (!total) {
      content.append(el("p", null, "No positive total to divide into shares."));
      return;
    }
    const chart = el("div", "allocation");
    const ring = el("div", "ring");
    ring.setAttribute("aria-hidden", "true");
    const center = el("div", "ring-center");
    ring.append(center);
    const legend = el("div", "share-legend");
    const show = (part) => center.replaceChildren(
      el("strong", null, part ? share(part.value, total) : money(total)),
      el("span", null, part ? part.label : key === "market_cap_usd" ? "Market cap" : "24h volume")
    );
    show();
    let start = 0;
    const stops = [];
    for (const part of parts) {
      const end = start + 100 * part.value / total;
      stops.push(`${part.color} ${start}% ${end}%`);
      start = end;
      const item = el("div", "legend-item");
      item.tabIndex = 0;
      const swatch = el("span", "share-swatch");
      swatch.style.background = part.color;
      item.append(swatch, el("span", null, part.label), el("strong", null, share(part.value, total)));
      item.onpointerenter = item.onfocus = () => show(part);
      item.onpointerleave = item.onblur = () => show();
      legend.append(item);
    }
    ring.style.background = `conic-gradient(${stops.join(",")})`;
    chart.append(ring, legend);
    const labels = latest.filter(isStable).map((c) => c.symbol).join(", ");
    content.append(chart, el("p", "panel-note", labels ? `Labeled stablecoins: ${labels}` : "No labeled stablecoins"),
      tableTwin([
        { label: "Group", value: (p) => p.label },
        { label: "USD", value: (p) => money(p.value), num: true },
        { label: "Share", value: (p) => share(p.value, total), num: true },
      ], parts));
  }
  draw(state.share);
  return section;
}

// Observe only the plot, so a resize keeps the active coin and open tables.
function plot(parent, market, points, label, format, areaId) {
  const chart = el("div", "chart");
  parent.append(chart);
  if (!points.length) {
    chart.append(el("p", "panel-note", "No observations in this window."));
    return;
  }
  const observer = new ResizeObserver(() => {
    if (!chart.clientWidth) return;
    lineChart(chart, {
      points, label, format, areaId,
      // Beside the 20 price rows the trend has room to be tall; on a phone it doesn't.
      height: areaId === "cap-fill" ? (chart.clientWidth >= 410 ? 470 : 225) : 196,
      averageLabel: areaId === "coin-fill" ? averageLabel : undefined,
      tagLast: areaId === "cap-fill",
      domain: [market.window_start, market.anchor_date],
    });
  });
  observer.observe(chart);
  chart.stopObserving = () => observer.disconnect();
}

function clearCharts(parent) {
  for (const chart of parent.querySelectorAll(".chart")) chart.stopObserving?.();
  parent.replaceChildren();
}

function marketTrend(market, trend, size) {
  const points = trend.filter((r) => Number.isFinite(r.market_cap_usd)).map((r) => ({
    date: r.snapshot_date, value: r.market_cap_usd, count: r.coins,
    note: r.coins < size ? `${r.coins} of ${size} coins that day` : undefined,
  }));
  // A day short of a coin or two says so in its readout and in the table, not on the chart.
  const section = panel("Market cap trend",
    `Today's top ${size} coins, ${points.length} of ${market.window_days} days have data`, "h3");
  if (points.length < market.window_days) {
    const key = el("div", "chart-key");
    key.append(el("span", "missing", "No data"));
    section.append(key);
  }
  plot(section, market, points, "Market cap", (v) => money(v), "cap-fill");
  section.append(tableTwin([
    { label: "Date", value: (p) => longDate(p.date) },
    { label: "Market cap", value: (p) => money(p.value), num: true },
    { label: "Coins", value: (p) => `${p.count} of ${size}`, num: true },
  ], points));
  return section;
}

function volumeComparison(coin) {
  const section = el("section", "volume-comparison");
  const header = el("div", "volume-heading");
  const change = volumeChange(coin);
  header.append(el("h4", null, "Volume vs. average"), signed(change));
  section.append(header);
  const current = coin.volume_usd_24hr;
  const average = coin.wkly_roll_avg_volume;
  const max = Math.max(current ?? 0, average ?? 0);
  for (const [label, value] of [["24h volume", current], [averageLabel, average]]) {
    const row = el("div", "comparison-row");
    const track = el("span", "volume-track");
    if (Number.isFinite(value) && max > 0) {
      const bar = el("span");
      bar.style.width = `${value / max * 100}%`;
      track.append(bar);
    }
    row.append(el("span", null, label), track, el("strong", null, money(value)));
    section.append(row);
  }
  if (change === null) {
    section.append(el("p", "panel-note", average === 0
      ? "The average is zero, so a percentage comparison is unavailable."
      : "A volume reading is missing for this comparison."));
  }
  return section;
}

function renderCoin(body, market, coin) {
  clearCharts(body);
  body.style.setProperty("--asset", assetColor(coin));
  const identity = el("h3");
  identity.append(coinName(coin));
  const headline = el("div", "quote");
  headline.append(el("strong", null, price(coin, coin.price_usd)), signed(coin.price_change_pct), el("span", "period", "1 day"));
  const facts = el("dl", "facts");
  facts.append(
    fact("Market cap", money(coin.market_cap_usd)),
    fact("Market cap rank", `#${coin.coin_rank}`),
    fact("Rank move, 14 days", rankMove(coin.mc_rank_diff_14d)),
    fact("Rank move, 30 days", rankMove(coin.mc_rank_diff_30d))
  );
  body.append(identity, el("p", "panel-note", `Snapshot of ${longDate(market.anchor_date)}, in USD`), headline,
    priceHistory(market, coin), volumeComparison(coin), facts,
    el("p", "panel-note average-note",
      "Averages use up to 7 snapshots through this date. The volume average uses recorded values only."));
}

function fact(label, value) {
  const field = el("div");
  field.append(el("dt", null, label), el("dd", null, value));
  return field;
}

// Everything in the coin panel that depends on a period, with the picker that sets it.
// The period belongs to the panel: the page behind keeps its own window (D069).
function priceHistory(market, coin) {
  const section = el("section", "price-history");
  const head = el("div", "history-head");
  const picker = el("div", "segmented");
  picker.setAttribute("role", "group");
  picker.setAttribute("aria-label", "Price history period");
  const content = el("div", "section-body");
  for (const days of COIN_PERIODS) {
    const button = el("button", null, windowLabel(days));
    button.type = "button";
    button.dataset.period = days;
    button.onclick = () => show(days);
    picker.append(button);
  }
  head.append(el("h4", null, "Price history"), picker);
  section.append(head, content);

  async function show(days) {
    const request = ++coinRequest;
    state.coinDays = days;
    for (const b of picker.children) b.setAttribute("aria-pressed", String(Number(b.dataset.period) === days));
    // The first load has nothing to keep; later ones dim the old chart until the new one is in.
    if (!content.childElementCount) content.append(el("p", "panel-note", "Loading prices…"));
    content.classList.add("refreshing");
    content.setAttribute("aria-busy", "true");
    try {
      const view = await loadCoin(coin.coin_id, days);
      if (request !== coinRequest) return;
      drawHistory(content, market, coin, days, records(view.trend));
    } catch (error) {
      if (request !== coinRequest) return;
      clearCharts(content);
      const message = el("p", "panel-note", `Couldn't load prices. ${error.message}`);
      const retry = el("button", "retry", "Retry");
      retry.onclick = () => show(days);
      message.append(" ", retry);
      content.append(message);
    }
    content.classList.remove("refreshing");
    content.setAttribute("aria-busy", "false");
  }
  show(state.coinDays);
  return section;
}

function drawHistory(content, market, coin, days, rows) {
  const format = (v) => price(coin, v);
  const points = rows.filter((r) => Number.isFinite(r.price_usd))
    .map((r) => ({ date: r.snapshot_date, value: r.price_usd, average: r.wkly_roll_avg_price }));
  clearCharts(content);
  if (!points.length) {
    content.append(el("p", "panel-note", "No prices for this coin in this period."));
    return;
  }
  const summary = priceSummary(points);
  const change = el("div", "quote period-change");
  change.append(signed(summary.change), el("span", "period",
    summary.change === null ? "Only one day of prices in this period" : `since ${shortDate(summary.since)}`));
  const key = el("div", "chart-key");
  key.append(el("span", "daily", "Price"), el("span", "rolling", `${averageLabel}: ${format(points.at(-1).average)}`));
  if (points.length < days) key.append(el("span", "missing", "No data"));
  content.append(change, key);
  // The page's own window can be shorter or longer, so work the start out from this period.
  plot(content, { window_start: periodStart(market.anchor_date, days), anchor_date: market.anchor_date },
    points, `${coin.symbol} price`, format, "coin-fill");
  const range = el("dl", "facts");
  range.append(fact("Low", format(summary.low)), fact("High", format(summary.high)));
  content.append(range, tableTwin([
    { label: "Date", value: (p) => longDate(p.date) },
    { label: "Price", value: (p) => format(p.value), num: true },
    { label: averageLabel, value: (p) => format(p.average), num: true },
  ], points));
}

function symbol(coin) {
  const label = el("span", "symbol");
  label.style.setProperty("--asset", assetColor(coin));
  label.append(coinLogo(coin), coin.symbol);
  if (isStable(coin)) {
    const marker = el("span", "stable-mark");
    marker.setAttribute("aria-label", "Stablecoin");
    marker.setAttribute("role", "img");
    marker.title = "Stablecoin";
    label.append(marker);
  }
  return label;
}

function volumeLeaders(latest, pick) {
  const rows = latest.filter((c) => Number.isFinite(c.volume_usd_24hr))
    .sort((a, b) => b.volume_usd_24hr - a.volume_usd_24hr);
  const leaders = rows.slice(0, VOLUME_LEADERS);
  const section = panel("24h volume leaders",
    `Top ${leaders.length} of ${rows.length}. Select a coin for details.`, "h3");
  if (!rows.length) {
    section.append(el("p", "panel-note", "No reported volume."));
    return section;
  }
  const key = el("div", "chart-key");
  key.append(el("span", "stable", "Stablecoin"));
  const list = el("div", "volume-list");
  section.append(key, list);
  for (const coin of leaders) {
    const row = el("button", "volume-row");
    row.style.setProperty("--asset", assetColor(coin));
    row.setAttribute("aria-haspopup", "dialog");
    row.onclick = () => pick(coin);
    const track = el("span", "volume-track");
    const bar = el("span");
    const max = rows[0].volume_usd_24hr;
    bar.style.width = max ? `${coin.volume_usd_24hr / max * 100}%` : "0%";
    track.append(bar);
    row.append(symbol(coin), track, el("span", null, money(coin.volume_usd_24hr)));
    list.append(row);
  }
  section.append(tableTwin([
    { label: "Coin", value: coinName },
    { label: "24h volume", value: (c) => money(c.volume_usd_24hr), num: true },
  ], rows));
  return section;
}

function performanceChart(market, moves, latest, pick) {
  const days = market.window_days;
  const section = panel("Price change by coin",
    days === 1 ? "Previous day to latest. Select a coin for details." : "First available price to latest. Select a coin for details.", "h3");
  const key = el("div", "chart-key");
  key.append(el("span", "positive", "Up"), el("span", "negative", "Down"), el("span", "stable", "Stablecoin"));
  section.append(key);
  if (!moves.length) {
    section.append(el("p", "panel-note", "No comparable prices in this window."));
    return section;
  }
  const values = moves.map((m) => m.change);
  const low = Math.min(0, ...values);
  const span = Math.max(0, ...values) - low || 1;
  const chart = el("div", "returns");
  chart.style.setProperty("--zero", `${-low / span * 100}%`);
  for (const coin of moves) {
    const row = el("button", "move-row");
    row.setAttribute("aria-haspopup", "dialog");
    const track = el("span", "move-track");
    const bar = el("span", coin.change > 0 ? "up" : "down");
    bar.style.left = `${(Math.min(0, coin.change) - low) / span * 100}%`;
    bar.style.width = `${Math.abs(coin.change) / span * 100}%`;
    track.append(bar);
    row.append(symbol(coin), track, signed(coin.change));
    row.title = market.change
      ? `${coin.name}, ${shortDate(coin.first_date)} ${price(coin, coin.first_price)} to ${shortDate(coin.last_date)} ${price(coin, coin.last_price)}`
      : coin.name;
    row.onclick = () => pick(latest.find((c) => c.coin_id === coin.coin_id));
    chart.append(row);
  }
  section.append(chart);
  const columns = [{ label: "Coin", value: coinName }];
  if (market.change) columns.push(
    { label: "From", value: (c) => `${shortDate(c.first_date)}, ${price(c, c.first_price)}` },
    { label: "To", value: (c) => `${shortDate(c.last_date)}, ${price(c, c.last_price)}` }
  );
  columns.push({ label: "Change", value: (c) => signed(c.change), num: true });
  section.append(tableTwin(columns, moves));
  return section;
}

function snapshotTable(latest, moves, days, pick) {
  const section = panel("All coins", days > 1
    ? `Latest values, plus the change over ${windowLabel(days)} (shaded). Select a coin for details.`
    : "Latest values. Select a coin for details.");
  section.classList.add("snapshot");
  const tools = el("div", "snapshot-tools");
  const search = el("input");
  search.type = "search";
  search.placeholder = "Name or ticker";
  search.value = state.search;
  search.setAttribute("aria-label", "Find a coin by name or ticker");
  const stable = el("button", null, "Stablecoins");
  stable.type = "button";
  stable.setAttribute("aria-pressed", String(state.stableOnly));
  const count = el("span", "match-count");
  count.setAttribute("role", "status");
  tools.append(search, stable, count);
  const results = el("div", "snapshot-rows");
  section.append(tools, results);
  const columns = [
    // "sort" is the raw figure behind the text in "value". Names and ranks start ascending.
    { key: "rank", label: "Rank", value: (c) => c.coin_rank, sort: (c) => c.coin_rank, up: true, num: true },
    { key: "coin", label: "Coin", value: coinName, sort: (c) => c.name || c.symbol || c.coin_id, up: true },
    { key: "price", label: "Price", value: (c) => price(c, c.price_usd), sort: (c) => c.price_usd, num: true },
    { key: "day", label: "1 day", value: (c) => signed(c.price_change_pct), sort: (c) => c.price_change_pct, num: true },
  ];
  const moveOf = (c) => moves.find((m) => m.coin_id === c.coin_id)?.change;
  if (days > 1) columns.push({
    key: "window", label: windowLabel(days), num: true, className: "window-column",
    value: (c) => signed(moveOf(c)), sort: moveOf,
  });
  columns.push(
    { key: "cap", label: "Market cap", value: (c) => money(c.market_cap_usd), sort: (c) => c.market_cap_usd, num: true },
    { key: "volume", label: "24h volume", value: (c) => money(c.volume_usd_24hr), sort: (c) => c.volume_usd_24hr, num: true },
    { key: "average", label: "Vol vs. avg", value: (c) => signed(volumeChange(c)), sort: volumeChange, num: true },
    { key: "rank14", label: "Rank 14d", value: (c) => rankMove(c.mc_rank_diff_14d), sort: (c) => c.mc_rank_diff_14d, num: true },
    { key: "rank30", label: "Rank 30d", value: (c) => rankMove(c.mc_rank_diff_30d), sort: (c) => c.mc_rank_diff_30d, num: true }
  );
  function onSort(key) {
    const column = columns.find((c) => c.key === key);
    state.sort = state.sort.key === key
      ? { key, descending: !state.sort.descending }
      : { key, descending: !column.up };
    update();
    // The header was redrawn, so give the keyboard its place back.
    results.querySelector(`[data-sort="${key}"]`)?.focus({ preventScroll: true });
  }
  function update() {
    state.search = search.value;
    state.stableOnly = stable.getAttribute("aria-pressed") === "true";
    // The one-day window has no window column to sort by, so it falls back to rank.
    const by = columns.find((c) => c.key === state.sort.key) || columns[0];
    const descending = by.key === state.sort.key && state.sort.descending;
    const rows = sortRows(matchingCoins(latest, state.search, state.stableOnly), by.sort, descending);
    count.textContent = `${rows.length} of ${latest.length}`;
    results.replaceChildren(rows.length ? dataTable(columns, rows, pick, { key: by.key, descending, onSort })
      : el("p", "no-matches", "No matches. Try a different name or clear the filters."));
  }
  search.oninput = update;
  stable.onclick = () => {
    stable.setAttribute("aria-pressed", String(stable.getAttribute("aria-pressed") !== "true"));
    update();
  };
  findCoin.onclick = () => {
    section.scrollIntoView({ block: "start" });
    search.focus({ preventScroll: true });
    search.select();
  };
  update();
  section.append(el("p", "panel-note", "Vol vs. avg compares 24h volume with its 7-snapshot average. Rank changes use exact dates."));
  return section;
}

drawer.querySelector(".close-detail").onclick = () => drawer.close();
window.addEventListener("hashchange", () => {
  if (drawer.open && !location.hash.startsWith("#market")) drawer.close();
});
drawer.addEventListener("click", (event) => {
  if (event.target === drawer && event.clientX < drawer.getBoundingClientRect().left) drawer.close();
});
drawer.addEventListener("close", () => {
  state.coin = null;
  remember();
  ++coinRequest;
  clearCharts(body);
});

for (const button of root.querySelectorAll("[data-window]")) {
  button.addEventListener("click", () => load(Number(button.dataset.window)));
}

// Called on every visit to the tab. Without a window in the URL (the tab link itself),
// the page keeps whatever window it already shows.
export function showMarket(params = new URLSearchParams()) {
  const asked = Number(params.get("window"));
  const days = WINDOWS.includes(asked) ? asked : state.window;
  const coin = params.get("coin");
  if (!state.market || state.market.window_days !== days) {
    state.pendingCoin = coin;
    load(days);
    return;
  }
  if (coin && coin !== state.coin) openCoin(coin);
  else remember();
}
