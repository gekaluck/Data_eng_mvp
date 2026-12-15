// Market page (D052): fixed views over Gold, drawn without a model.
//
// One filter row scopes the page: the window (latest day, 14, 60 or 180 days, counted
// back from the latest snapshot date) and the coin for the price-trend panel. Clicking
// a bar or a table row also picks that coin. Every chart has a table twin.

import { divergingBars, lineChart, shortDate } from "./charts.js";

const state = { window: 14, coin: "bitcoin", market: null, coinTrend: null, loading: false };

const root = document.getElementById("market");
const panels = root.querySelector(".panels");
const statusLine = root.querySelector(".market-status");
const coinSelect = root.querySelector("#coin");

// --- formatting --------------------------------------------------------------------

const MINUS = "−";

export function money(value, { axis = false } = {}) {
  if (value === null || value === undefined) return "n/a";
  const abs = Math.abs(value);
  const sign = value < 0 ? MINUS : "";
  if (abs >= 1e12) return `${sign}$${(abs / 1e12).toFixed(axis ? 1 : 2)}T`;
  if (abs >= 1e9) return `${sign}$${(abs / 1e9).toFixed(axis ? 0 : 1)}B`;
  if (abs >= 1e6) return `${sign}$${(abs / 1e6).toFixed(1)}M`;
  if (abs >= 1000) return `${sign}$${Math.round(abs).toLocaleString("en-US")}`;
  if (abs >= 1) return `${sign}$${abs.toFixed(2)}`;
  return `${sign}$${abs.toPrecision(axis ? 2 : 4)}`;
}

export function pct(value) {
  if (value === null || value === undefined) return "n/a";
  const digits = Math.abs(value) < 10 ? 2 : 1;
  const shown = Math.abs(value).toFixed(digits);
  // No sign on a value that rounds to zero, so it never reads "-0.00%".
  const sign = Number(shown) === 0 ? "" : value > 0 ? "+" : MINUS;
  return `${sign}${shown}%`;
}

function rankMove(value) {
  if (value === null || value === undefined) return "n/a";
  if (value === 0) return "0";
  // Positive means the coin moved up the table (its rank number got smaller).
  return value > 0 ? `↑ ${value}` : `↓ ${Math.abs(value)}`;
}

function el(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined && text !== null) node.textContent = String(text);
  return node;
}

function records(table) {
  return table.rows.map((row) => Object.fromEntries(table.columns.map((c, i) => [c, row[i]])));
}

function windowName(days) {
  return days === 1 ? "latest day" : `${days} days`;
}

// --- data --------------------------------------------------------------------------

async function fetchJson(url) {
  const response = await fetch(url, { cache: "no-store" });
  const payload = await response.json().catch(() => null);
  if (!response.ok) {
    throw new Error(payload?.detail || `The service returned HTTP ${response.status}.`);
  }
  return payload;
}

async function load() {
  state.loading = true;
  panels.classList.add("refreshing"); // keep the previous render, dimmed
  statusLine.textContent = "Loading…";
  try {
    const [market, coinTrend] = await Promise.all([
      fetchJson(`/v1/views/market?window=${state.window}`),
      state.window > 1
        ? fetchJson(`/v1/views/coin?coin=${encodeURIComponent(state.coin)}&window=${state.window}`)
        : Promise.resolve(null),
    ]);
    state.market = market;
    state.coinTrend = coinTrend;
    render();
    statusLine.textContent = market.anchor_date
      ? `Data through ${shortDate(market.anchor_date)} ${market.anchor_date.slice(0, 4)}.`
      : "No snapshot data yet.";
  } catch (error) {
    statusLine.textContent = `Couldn't load the market data. ${error.message}`;
    statusLine.dataset.state = "error";
  } finally {
    state.loading = false;
    panels.classList.remove("refreshing");
  }
}

// --- rendering ---------------------------------------------------------------------

function panel(title, note) {
  const section = el("section", "panel");
  section.appendChild(el("h2", null, title));
  if (note) section.appendChild(el("p", "panel-note", note));
  return section;
}

function tableTwin(columns, rows) {
  const details = el("details", "table-twin");
  details.appendChild(el("summary", null, "Show as table"));
  details.appendChild(dataTable(columns, rows));
  return details;
}

function dataTable(columns, rows, onRow) {
  const wrap = el("div", "table-wrap");
  wrap.tabIndex = 0;
  const table = el("table");
  const head = el("tr");
  for (const column of columns) head.appendChild(el("th", column.num ? "num" : null, column.label));
  table.appendChild(el("thead")).appendChild(head);
  const body = el("tbody");
  for (const row of rows) {
    const tr = el("tr");
    if (onRow) {
      tr.classList.add("clickable");
      tr.tabIndex = 0;
      tr.addEventListener("click", () => onRow(row));
      tr.addEventListener("keydown", (event) => {
        if (event.key === "Enter") onRow(row);
      });
    }
    columns.forEach((column) => {
      const value = column.value(row);
      tr.appendChild(el("td", column.num ? "num" : null, value));
    });
    body.appendChild(tr);
  }
  table.appendChild(body);
  wrap.appendChild(table);
  return wrap;
}

function selectCoin(coinId) {
  if (!coinId || coinId === state.coin) return;
  state.coin = coinId;
  coinSelect.value = coinId;
  if (state.window > 1) load();
}

function render() {
  const { market, coinTrend } = state;
  const latest = records(market.latest);
  panels.replaceChildren();

  // Coin picker options follow the latest snapshot's coins, in rank order.
  coinSelect.replaceChildren();
  for (const coin of latest) {
    const option = el("option", null, `${coin.name} (${coin.symbol})`);
    option.value = coin.coin_id;
    coinSelect.appendChild(option);
  }
  if (!latest.some((c) => c.coin_id === state.coin) && latest.length) state.coin = latest[0].coin_id;
  coinSelect.value = state.coin;

  panels.appendChild(renderTiles(market, latest));
  panels.appendChild(renderChange(market, latest));
  if (market.market_trend) panels.appendChild(renderMarketTrend(market));
  panels.appendChild(renderCoinTrend(coinTrend, latest));
  panels.appendChild(renderLatestTable(latest));
  // The MCP's caveats are written for the agent; the panel notes say the same things
  // to a reader, next to the chart they apply to.
}

function renderTiles(market, latest) {
  const tiles = el("div", "tiles");
  const tile = (label, value, delta) => {
    const box = el("div", "tile");
    box.appendChild(el("p", "tile-label", label));
    box.appendChild(el("p", "tile-value", value));
    if (delta) box.appendChild(el("p", "tile-delta", delta));
    tiles.appendChild(box);
  };

  tile("Data through", market.anchor_date ? shortDate(market.anchor_date) : "n/a",
    market.window_days > 1 ? `Window from ${shortDate(market.window_start)}` : "Latest snapshot");

  const total = latest.reduce((sum, c) => sum + (c.market_cap_usd || 0), 0);
  let delta = `${latest.length} coins`;
  if (market.market_trend && market.market_trend.rows.length > 1) {
    // Compare like with like: the first day on which every one of today's coins has a
    // row. A day missing a coin would make the change look bigger than it was.
    const first = records(market.market_trend).find((r) => r.coins === latest.length);
    if (first && first.snapshot_date !== market.anchor_date) {
      delta = `${pct((total / first.market_cap_usd - 1) * 100)} since ${shortDate(first.snapshot_date)}`;
    }
  }
  tile("Market cap, top coins", money(total), delta);

  const changes = changeItems(market, latest).map((i) => i.value);
  const up = changes.filter((v) => v > 0).length;
  tile(`Coins up over ${windowName(market.window_days)}`, `${up} of ${changes.length}`,
    `${changes.length - up} down or flat`);
  return tiles;
}

function changeItems(market, latest) {
  if (market.change) {
    return records(market.change).map((c) => ({
      key: c.coin_id,
      label: c.symbol,
      value: c.change_pct,
      detail: `${c.name}: ${money(c.first_price)} on ${shortDate(c.first_date)} to ${money(c.last_price)} on ${shortDate(c.last_date)}`,
    }));
  }
  // Latest day: the stored day-over-day change. Null means the previous day is missing.
  return latest
    .filter((c) => c.price_change_pct !== null)
    .map((c) => ({ key: c.coin_id, label: c.symbol, value: c.price_change_pct, detail: c.name }))
    .sort((a, b) => b.value - a.value);
}

function renderChange(market, latest) {
  const items = changeItems(market, latest);
  const days = market.window_days;
  const section = panel(
    days === 1 ? "Price change on the latest day" : `Price change over ${days} days`,
    days === 1
      ? "Versus the previous day. Click a coin to see its price trend."
      : "From each coin's first day with data in the window to the latest day. Click a coin to see its price trend."
  );
  section.classList.add("panel-tall"); // 20 bars sit beside the two line charts
  const chart = el("div");
  section.appendChild(chart);
  requestAnimationFrame(() =>
    divergingBars(chart, {
      items,
      format: pct,
      label: section.querySelector("h2").textContent,
      onSelect: (item) => selectCoin(item.key),
      selectedKey: state.coin,
    })
  );
  section.appendChild(
    tableTwin(
      [
        { label: "Coin", value: (i) => i.detail || i.label },
        { label: "Change", value: (i) => pct(i.value), num: true },
      ],
      items
    )
  );
  return section;
}

function renderMarketTrend(market) {
  const trend = records(market.market_trend);
  const total = market.latest.rows.length;
  const section = panel(
    "Total market cap",
    `Sum of the ${total} coins in the latest snapshot. Shaded spans have no data. A day with fewer of those coins says so in its readout.`
  );
  const chart = el("div");
  section.appendChild(chart);
  const points = trend.map((r) => ({
    date: r.snapshot_date,
    value: r.market_cap_usd,
    note: r.coins < total ? `${r.coins} of ${total} coins that day` : undefined,
  }));
  requestAnimationFrame(() =>
    lineChart(chart, {
      points,
      domain: [market.window_start, market.anchor_date],
      format: money,
      label: "Total market cap",
    })
  );
  section.appendChild(
    tableTwin(
      [
        { label: "Date", value: (p) => p.date },
        { label: "Market cap", value: (p) => money(p.value), num: true },
        { label: "Coins", value: (p) => trend.find((r) => r.snapshot_date === p.date).coins, num: true },
      ],
      points
    )
  );
  return section;
}

function renderCoinTrend(coinTrend, latest) {
  const coin = latest.find((c) => c.coin_id === state.coin);
  const name = coin ? `${coin.name} (${coin.symbol})` : state.coin;
  const section = panel(`${name} price`, state.window === 1 ? "Choose a longer window to see a trend." : null);
  if (!coinTrend) return section;
  const trend = records(coinTrend.trend);
  if (!trend.length) {
    section.appendChild(el("p", "panel-note", "No prices for this coin in the window."));
    return section;
  }
  const chart = el("div");
  section.appendChild(chart);
  const points = trend.map((r) => ({ date: r.snapshot_date, value: r.price_usd }));
  requestAnimationFrame(() =>
    lineChart(chart, {
      points,
      domain: [state.market.window_start, state.market.anchor_date],
      format: money,
      label: `${coin ? coin.symbol : state.coin} price`,
    })
  );
  section.appendChild(
    tableTwin(
      [
        { label: "Date", value: (p) => p.date },
        { label: "Price", value: (p) => money(p.value), num: true },
      ],
      points
    )
  );
  return section;
}

function renderLatestTable(latest) {
  const section = panel("Latest day", "Rank moves compare with exactly 14 and 30 days earlier; n/a means that day is missing. Click a row to plot the coin.");
  section.appendChild(
    dataTable(
      [
        { label: "Rank", value: (c) => c.coin_rank, num: true },
        { label: "Coin", value: (c) => `${c.name} (${c.symbol})` },
        { label: "Price", value: (c) => money(c.price_usd), num: true },
        { label: "1 day", value: (c) => pct(c.price_change_pct), num: true },
        { label: "Market cap", value: (c) => money(c.market_cap_usd), num: true },
        { label: "24h volume", value: (c) => money(c.volume_usd_24hr), num: true },
        { label: "Rank 14d", value: (c) => rankMove(c.mc_rank_diff_14d), num: true },
        { label: "Rank 30d", value: (c) => rankMove(c.mc_rank_diff_30d), num: true },
      ],
      latest,
      (coin) => selectCoin(coin.coin_id)
    )
  );
  return section;
}

// --- wiring ------------------------------------------------------------------------

for (const button of root.querySelectorAll("[data-window]")) {
  button.addEventListener("click", () => {
    state.window = Number(button.dataset.window);
    for (const b of root.querySelectorAll("[data-window]")) {
      b.setAttribute("aria-pressed", String(b === button));
    }
    load();
  });
}

coinSelect.addEventListener("change", () => selectCoin(coinSelect.value));

// Charts size themselves to their container; redraw when the width changes.
let lastWidth = 0;
new ResizeObserver(() => {
  const width = panels.clientWidth;
  if (state.market && !state.loading && Math.abs(width - lastWidth) > 24) {
    lastWidth = width;
    render();
  }
}).observe(panels);

let loaded = false;
export function showMarket() {
  if (!loaded) {
    loaded = true;
    load();
  }
}
