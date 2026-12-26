// Display labels only. Match Gold's coin_id, never price or a reused ticker.
import { records } from "./dom.js";
import { pct } from "./format.js";

const stableIds = new Set(["tether", "usd-coin", "usds", "ethena-usde", "multi-collateral-dai"]);

export function isStable(coin) {
  return stableIds.has(coin.coin_id);
}

// Filter only the snapshot rows. Charts and comparisons keep the full universe.
export function matchingCoins(latest, query, stableOnly) {
  const term = query.trim().toLowerCase();
  return latest.filter((coin) =>
    (!stableOnly || isStable(coin)) &&
    [coin.name, coin.symbol, coin.coin_id].some((s) => s?.toLowerCase().includes(term))
  );
}

// A sorted copy. Rows without a value go last in both directions, so they never look like
// the lowest or the highest.
export function sortRows(rows, value, descending) {
  const present = rows.filter((row) => value(row) != null);
  const absent = rows.filter((row) => value(row) == null);
  present.sort((a, b) => {
    const [x, y] = [value(a), value(b)];
    const order = typeof x === "string" ? x.localeCompare(y) : x - y;
    return descending ? -order : order;
  });
  return [...present, ...absent];
}

// The local artwork and chart accents belong to individual coins, not share groups.
const assets = {
  bitcoin: { icon: "btc", color: "#ed8611" },
  ethereum: { icon: "eth", color: "#7956d7" },
  tether: { icon: "usdt", color: "#13987c" },
  "binance-coin": { icon: "bnb", color: "#d49b00" },
  xrp: { icon: "xrp", color: "#232932" },
  "usd-coin": { icon: "usdc", color: "#2775ca" },
  solana: { icon: "sol", color: "#9353ef" },
  tron: { icon: "trx", color: "#e32836" },
  dogecoin: { icon: "doge", color: "#b38b32" },
  hyperliquid: { icon: "hype", color: "#008d89" },
  cardano: { icon: "ada", color: "#2359ac" },
  "bitcoin-cash": { icon: "bch", color: "#40a766" },
  "unus-sed-leo": { icon: "leo", color: "#a46d0e" },
  chainlink: { icon: "link", color: "#3452e6" },
  monero: { icon: "xmr", color: "#ec5b12" },
  zcash: { icon: "zec", color: "#ce861e" },
  "wrapped-bitcoin": { icon: "wbtc", color: "#625d74" },
  "lido-finance-wsteth": { icon: "wsteth", color: "#0084b8" },
  steth: { icon: "steth", color: "#149fda" },
  weth: { icon: "weth", color: "#d93d83" },
  "wrapped-eeth": { icon: "weeth", color: "#6344bd" },
  "ethena-usde": { icon: "usde", color: "#464e5d" },
  usds: { icon: "usds", color: "#da572b" },
  "multi-collateral-dai": { icon: "dai", color: "#eea02f" },
  stellar: { icon: "xlm", color: "#374255" },
  "canton-network": { icon: "cc", color: "#4c5166" },
  sui: { icon: "sui", color: "#248bd4" },
  avalanche: { icon: "avax", color: "#d14242" },
};

export function assetIcon({ coin_id }) {
  return Object.hasOwn(assets, coin_id) ? assets[coin_id].icon : null;
}

export function assetColor({ coin_id }) {
  if (Object.hasOwn(assets, coin_id)) return assets[coin_id].color;
  // New arrivals keep their hue across ranking changes and time windows.
  let hue = 0;
  for (const char of coin_id) hue = (31 * hue + char.charCodeAt(0)) % 360;
  return `hsl(${hue} 60% 42%)`;
}

function assetGroup(coin) {
  if (isStable(coin)) return "stable";
  if (coin.coin_id === "bitcoin" || coin.coin_id === "ethereum") return coin.coin_id;
  return "other";
}

export function volumeChange(coin) {
  const current = coin.volume_usd_24hr;
  const average = coin.wkly_roll_avg_volume;
  if (!Number.isFinite(current) || !Number.isFinite(average) || average <= 0) return null;
  return (current / average - 1) * 100;
}

// How far prices moved the whole set in a day. Each coin's cap the day before is worked back
// from its price change, so this is about prices: coins issued that day don't count.
export function dayMove(latest) {
  const coins = latest.filter((c) => c.market_cap_usd > 0
    && Number.isFinite(c.price_change_pct) && c.price_change_pct > -100);
  if (!coins.length) return null;
  const now = coins.reduce((sum, c) => sum + c.market_cap_usd, 0);
  const before = coins.reduce((sum, c) => sum + c.market_cap_usd / (1 + c.price_change_pct / 100), 0);
  const up = coins.filter((c) => c.price_change_pct > 0).length;
  const down = coins.filter((c) => c.price_change_pct < 0).length;
  return { delta: (now / before - 1) * 100, up, down, flat: coins.length - up - down, count: coins.length };
}

// Total volume against the total of the rolling averages, over coins that have both.
export function totalVolumeChange(latest) {
  const coins = latest.filter((c) => volumeChange(c) !== null);
  if (!coins.length) return null;
  const current = coins.reduce((sum, c) => sum + c.volume_usd_24hr, 0);
  const average = coins.reduce((sum, c) => sum + c.wkly_roll_avg_volume, 0);
  return { current, average, delta: (current / average - 1) * 100, count: coins.length };
}

// Which stablecoins make up the stablecoin cap, largest first.
export function stableParts(latest) {
  const coins = latest.filter((c) => isStable(c) && c.market_cap_usd > 0)
    .sort((a, b) => b.market_cap_usd - a.market_cap_usd);
  const total = coins.reduce((sum, c) => sum + c.market_cap_usd, 0);
  return coins.map((c) => ({
    label: c.symbol, color: assetColor(c), share: 100 * c.market_cap_usd / total,
  }));
}

// The breadth counts use unrounded moves. Keep their direction visible too.
export function changeLabel(value) {
  if (value && Math.abs(value) < 0.005) {
    const magnitude = Math.abs(value);
    if (magnitude < 0.0001) return value > 0 ? "↑ <0.0001%" : "↓ <0.0001%";
    return `${value > 0 ? "+" : "−"}${Number(magnitude.toFixed(4))}%`;
  }
  return pct(value);
}

export function changes(market, latest) {
  const rows = market.change ? records(market.change) : latest;
  return rows
    .map((coin) => ({
      ...coin,
      change: market.change ? coin.change_pct : coin.price_change_pct,
    }))
    // A single observation is not evidence of a flat price.
    .filter((c) => Number.isFinite(c.change) && (!market.change || c.first_date !== c.last_date))
    .sort((a, b) => b.change - a.change);
}

export function breakdown(latest, field) {
  const groups = {
    bitcoin: { label: "Bitcoin", color: assets.bitcoin.color },
    ethereum: { label: "Ethereum", color: assets.ethereum.color },
    stable: { label: "Stablecoins", color: "#07857a" },
    other: { label: "Other coins", color: "#8397b6" },
  };
  let total = 0;
  let count = 0;
  for (const coin of latest) {
    const value = coin[field];
    if (!Number.isFinite(value) || value < 0) continue;
    const group = groups[assetGroup(coin)];
    group.value = (group.value ?? 0) + value;
    count++;
    total += value;
  }
  const parts = Object.values(groups).filter((g) => g.value !== undefined);
  return { parts, total: count ? total : null, count, stableValue: groups.stable.value };
}

// Market cap change from the first day with data in the window. A coin missing that day is
// left out of both ends, so the comparison starts where the window does (D068, I45).
export function capChange(trend, anchor) {
  const first = trend.find((r) => r.market_cap_usd > 0);
  if (!first || first.snapshot_date === anchor || !Number.isFinite(first.same_coins_latest_cap_usd)) return null;
  return {
    date: first.snapshot_date, coins: first.coins,
    delta: (first.same_coins_latest_cap_usd / first.market_cap_usd - 1) * 100,
  };
}

// The first day of a period that ends on, and includes, the anchor date.
export function periodStart(anchor, days) {
  const start = new Date(`${anchor}T00:00:00Z`);
  start.setUTCDate(start.getUTCDate() - (days - 1));
  return start.toISOString().slice(0, 10);
}

// points: [{date, value}] in date order, at least one. The change runs from the first
// price in the period, like the page's own; a single price is not evidence of a flat one.
export function priceSummary(points) {
  const values = points.map((p) => p.value);
  const [first] = points;
  return {
    since: first.date,
    change: points.length > 1 && first.value > 0 ? (values.at(-1) / first.value - 1) * 100 : null,
    low: Math.min(...values),
    high: Math.max(...values),
  };
}
