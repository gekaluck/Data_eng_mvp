// Market (D052). Only a window change reloads the full snapshot.
import { lineChart } from "./charts.js";
import { dataTable, el, fetchJson, panel, records, tableTwin } from "./dom.js";
import { longDate, money, shortDate } from "./format.js";
import {
  assetColor, assetIcon, breakdown, capComparison, changeLabel, changes, isStable, matchingCoins, volumeChange,
} from "./market-data.js";
import { writtenOverview } from "./overview.js";

const root = document.getElementById("market");
const panels = root.querySelector(".panels");
const statusLine = root.querySelector(".market-status");
const drawer = root.querySelector(".coin-detail");
const select = drawer.querySelector("#coin");
const findCoin = root.querySelector(".find-coin");
const body = drawer.querySelector(".coin-body");
// window: the days asked for. coin: the open drawer's coin_id. Both live in the URL hash.
const state = { market: null, share: "market_cap_usd", window: 14, coin: null, pendingCoin: null };
const WINDOWS = [1, 14, 60, 180];
let marketRequest = 0;
let coinRequest = 0;

const share = (value, total) => total > 0 && value != null ? `${(100 * value / total).toFixed(1)}%` : "n/a";
const price = (coin, value) => isStable(coin) && value != null ? `$${value.toFixed(5)}` : money(value);
const signed = (value) => el("span", value > 0 ? "gain" : value < 0 ? "loss" : "", changeLabel(value));
const averageLabel = "7-snapshot avg";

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
  panels.classList.add("refreshing");
  panels.setAttribute("aria-busy", "true");
  statusLine.textContent = "Loading snapshots…";
  delete statusLine.dataset.state;
  try {
    const market = await fetchJson(`/v1/views/market?window=${days}`);
    if (request !== marketRequest) return;
    state.market = market;
    const latest = records(market.latest);
    clearCharts(panels);
    findCoin.disabled = !latest.length;
    if (!latest.length) {
      statusLine.textContent = "No snapshot data yet.";
      return;
    }
    statusLine.textContent = `Data through ${longDate(market.anchor_date)} · ${latest.length} coins · USD`;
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
  } finally {
    if (request === marketRequest) {
      panels.classList.remove("refreshing");
      panels.setAttribute("aria-busy", "false");
    }
  }
}

function render(market, latest) {
  const moves = changes(market, latest);
  const trend = market.market_trend ? records(market.market_trend) : [];
  const cap = breakdown(latest, "market_cap_usd");
  const volume = breakdown(latest, "volume_usd_24hr");
  const showTrend = market.window_days > 1;
  select.replaceChildren();
  for (const coin of latest) {
    const name = coin.symbol === coin.name ? coin.symbol : `${coin.symbol} · ${coin.name}`;
    const option = el("option", null, name + (isStable(coin) ? " · Stablecoin" : ""));
    option.value = coin.coin_id;
    select.append(option);
  }

  function pick(coin) {
    state.coin = coin.coin_id;
    remember();
    select.value = coin.coin_id;
    if (!drawer.open) drawer.showModal();
    renderCoin(body, market, coin, moves.find((m) => m.coin_id === coin.coin_id));
    drawer.scrollTop = 0;
  }
  select.onchange = () => pick(latest.find((c) => c.coin_id === select.value));
  state.latest = latest;
  state.pick = pick;

  panels.append(summary(market, latest, moves, cap, volume, trend));
  const overview = el("div", "overview");
  const rankings = el("div", "rankings");
  if (showTrend) overview.append(marketTrend(market, trend, latest.length));
  overview.append(composition(latest));
  rankings.append(performanceChart(market, moves, latest, pick), volumeLeaders(latest, pick));
  panels.append(overview, writtenOverview(market), rankings, snapshotTable(latest, moves, market.window_days, pick));
}

function summary(market, latest, moves, cap, volume, trend) {
  const strip = el("div", "metrics");
  function metric(label, value, note) {
    const tile = el("div", "metric");
    const caption = el("div", "metric-note");
    caption.append(note);
    tile.append(el("div", "metric-label", label), el("strong", null, value), caption);
    strip.append(tile);
    return tile;
  }
  const coverage = (count) => `${count} of ${latest.length} reporting`;
  const comparison = cap.count === latest.length && capComparison(trend, latest.length, cap.total, market.anchor_date);
  const delta = el("span");
  if (comparison) delta.append(signed(comparison.delta), ` since ${shortDate(comparison.date)}`);
  else delta.textContent = coverage(cap.count);
  metric("Market cap", money(cap.total), delta);
  metric("24h volume", money(volume.total), coverage(volume.count));
  const stable = latest.filter(isStable);
  const amount = cap.stableValue;
  metric("Stablecoin cap share", share(amount, cap.total), `${money(amount)} · ${stable.length} labeled`);
  const up = moves.filter((m) => m.change > 0).length;
  const down = moves.filter((m) => m.change < 0).length;
  const flat = moves.length - up - down;
  const breadth = metric(`Breadth · ${windowLabel(market.window_days)}`,
    moves.length ? `${up} up · ${down} down` : "n/a", moves.length ? `${flat} flat · ${latest.length - moves.length} unavailable` : "No comparable prices");
  const track = el("div", "breadth");
  for (const [name, count] of [["up", up], ["flat", flat], ["down", down]]) {
    if (!count) continue;
    const mark = el("span", name);
    mark.style.flex = count;
    track.append(mark);
  }
  breadth.append(track);
  return strip;
}

function composition(latest) {
  const section = panel("Market share");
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
    content.replaceChildren(el("p", "panel-note", `Latest snapshot · ${count} of ${latest.length} reporting`));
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
    content.append(chart, el("p", "panel-note", labels ? `Labeled stablecoins · ${labels}` : "No labeled stablecoins"),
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
      height: areaId === "cap-fill" ? 225 : 196,
      averageLabel: areaId === "coin-fill" ? averageLabel : undefined,
      coverage: areaId === "cap-fill",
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
  const section = panel("Market cap trend", `Latest ${size} coins · ${points.length} of ${market.window_days} days covered`);
  const key = el("div", "chart-key");
  key.append(el("span", "complete", "All coins"));
  if (points.some((p) => p.note)) key.append(el("span", "partial", "Partial"));
  if (points.length < market.window_days) key.append(el("span", "missing", "No data"));
  section.append(key);
  plot(section, market, points, "Market cap", (v) => money(v), "cap-fill");
  section.append(tableTwin([
    { label: "Date", value: (p) => longDate(p.date) },
    { label: "Market cap", value: (p) => money(p.value), num: true },
    { label: "Coins", value: (p) => p.count, num: true },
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

async function renderCoin(body, market, coin, move) {
  const request = ++coinRequest;
  clearCharts(body);
  body.style.setProperty("--asset", assetColor(coin));
  const format = (v) => price(coin, v);
  const identity = el("h3");
  identity.append(coinName(coin));
  body.append(identity, el("p", "panel-note", `Snapshot · ${longDate(market.anchor_date)} · USD`));
  const headline = el("div", "quote");
  headline.append(el("strong", null, format(coin.price_usd)), signed(move?.change),
    el("span", "period", move?.first_date ? `since ${shortDate(move.first_date)}` : windowLabel(market.window_days)));
  body.append(headline);
  const facts = el("dl", "facts");
  function fact(label, value) {
    const field = el("div");
    field.append(el("dt", null, label), el("dd", null, value));
    facts.append(field);
  }
  fact("Market cap", money(coin.market_cap_usd));
  fact("Market cap rank", `#${coin.coin_rank}`);
  fact("Rank move · 14d", rankMove(coin.mc_rank_diff_14d));
  fact("Rank move · 30d", rankMove(coin.mc_rank_diff_30d));
  const comparison = volumeComparison(coin);
  const note = el("p", "panel-note average-note",
    "Gold averages up to 7 snapshots including this date. Gaps can extend the time span. Missing volume is skipped.");
  body.append(comparison, facts, note);
  if (market.window_days === 1) {
    body.append(el("p", "panel-note", "Choose a longer market window to see price history."));
    return;
  }
  const message = el("p", "panel-note", "Loading prices…");
  const history = el("section", "price-history");
  history.append(message);
  body.insertBefore(history, comparison);
  try {
    const view = await fetchJson(`/v1/views/coin?coin=${encodeURIComponent(coin.coin_id)}&window=${market.window_days}`);
    if (request !== coinRequest || state.market !== market) return;
    const points = records(view.trend).filter((r) => Number.isFinite(r.price_usd))
      .map((r) => ({ date: r.snapshot_date, value: r.price_usd, average: r.wkly_roll_avg_price }));
    if (!points.length) {
      message.textContent = "No prices for this coin in the window.";
      return;
    }
    const values = points.map((p) => p.value);
    const missing = market.window_days - points.length;
    const last = points.at(-1);
    const key = el("div", "chart-key");
    key.append(el("span", "daily", `Price · ${windowLabel(market.window_days)}`),
      el("span", "rolling", `${averageLabel} · ${format(last.average)}`));
    history.replaceChildren(key);
    if (missing) key.append(el("span", "missing", "No data"));
    plot(history, market, points, `${coin.symbol} price`, format, "coin-fill");
    fact("Low", format(Math.min(...values)));
    fact("High", format(Math.max(...values)));
    history.append(tableTwin([
      { label: "Date", value: (p) => longDate(p.date) },
      { label: "Price", value: (p) => format(p.value), num: true },
      { label: averageLabel, value: (p) => format(p.average), num: true },
    ], points));
  } catch (error) {
    if (request !== coinRequest) return;
    message.textContent = `Couldn't load prices. ${error.message}`;
    const retry = el("button", "retry", "Retry");
    retry.onclick = () => renderCoin(body, market, coin, move);
    message.append(" ", retry);
  }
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
  const section = panel("24h volume leaders", "Latest snapshot · Select a coin for details.");
  if (!rows.length) {
    section.append(el("p", "panel-note", "No reported volume."));
    return section;
  }
  const key = el("div", "chart-key");
  key.append(el("span", "stable", "Stablecoin"));
  const list = el("div", "volume-list");
  section.append(key, list);
  for (const coin of rows) {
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
  const section = panel(`Price change · ${windowLabel(days)}`,
    days === 1 ? "Previous day to latest · Select a coin for details." : "First available price to latest · Select a coin for details.");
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
      ? `${coin.name} · ${shortDate(coin.first_date)} ${price(coin, coin.first_price)} → ${shortDate(coin.last_date)} ${price(coin, coin.last_price)}`
      : coin.name;
    row.onclick = () => pick(latest.find((c) => c.coin_id === coin.coin_id));
    chart.append(row);
  }
  section.append(chart);
  const columns = [{ label: "Coin", value: coinName }];
  if (market.change) columns.push(
    { label: "From", value: (c) => `${shortDate(c.first_date)} · ${price(c, c.first_price)}` },
    { label: "To", value: (c) => `${shortDate(c.last_date)} · ${price(c, c.last_price)}` }
  );
  columns.push({ label: "Change", value: (c) => signed(c.change), num: true });
  section.append(tableTwin(columns, moves));
  return section;
}

function snapshotTable(latest, moves, days, pick) {
  const section = panel("Latest snapshot", "Select a coin for details. Filters apply only to this table.");
  section.classList.add("snapshot");
  const tools = el("div", "snapshot-tools");
  const search = el("input");
  search.type = "search";
  search.placeholder = "Name or ticker";
  search.setAttribute("aria-label", "Find a coin by name or ticker");
  const stable = el("button", null, "Stablecoins");
  stable.type = "button";
  stable.setAttribute("aria-pressed", "false");
  const count = el("span", "match-count");
  count.setAttribute("role", "status");
  tools.append(search, stable, count);
  const results = el("div", "snapshot-rows");
  section.append(tools, results);
  const columns = [
    { label: "Rank", value: (c) => c.coin_rank, num: true },
    { label: "Coin", value: coinName },
    { label: "Price", value: (c) => price(c, c.price_usd), num: true },
    { label: "1 day", value: (c) => signed(c.price_change_pct), num: true },
  ];
  if (days > 1) columns.push({
    label: windowLabel(days), num: true,
    value: (c) => signed(moves.find((m) => m.coin_id === c.coin_id)?.change),
  });
  columns.push(
    { label: "Market cap", value: (c) => money(c.market_cap_usd), num: true },
    { label: "24h volume", value: (c) => money(c.volume_usd_24hr), num: true },
    { label: "Vol vs. avg", value: (c) => signed(volumeChange(c)), num: true },
    { label: "Rank 14d", value: (c) => rankMove(c.mc_rank_diff_14d), num: true },
    { label: "Rank 30d", value: (c) => rankMove(c.mc_rank_diff_30d), num: true }
  );
  function update() {
    const rows = matchingCoins(latest, search.value, stable.getAttribute("aria-pressed") === "true");
    count.textContent = `${rows.length} of ${latest.length}`;
    results.replaceChildren(rows.length ? dataTable(columns, rows, pick)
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
